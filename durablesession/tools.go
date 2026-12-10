package durablesession

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/transcript"
)

// ToolReplayPolicy is the durable replay policy declaration.
type ToolReplayPolicy = durable.ToolReplayPolicy

// ToolVersion identifies tool behavior across reopen, including backend changes.
type ToolVersion interface {
	DurableToolVersion() string
}

type containedTool interface {
	ToolRecovery() *durable.ToolRecovery
}

// ToolIntentFromContext returns the committed intent for an executing tool.
func ToolIntentFromContext(ctx context.Context) (durable.ToolIntent, bool) {
	return durable.ToolIntentFromContext(ctx)
}

// ErrToolFingerprintMismatch indicates that the live tool catalog does not
// match the persisted tool fingerprints pinned in a recovered durable task.
var ErrToolFingerprintMismatch = errors.New("durablesession: recovered tool fingerprint mismatch")

// VerifyRecoveredToolFingerprints verifies that liveTools exactly match the
// persisted tool fingerprints of all live generation tasks in tasks (or, when
// checkLatestWhenIdle is true and no live generation tasks exist, the most
// recent generation task).
func VerifyRecoveredToolFingerprints(tasks []durable.Task, liveTools []agent.Tool, checkLatestWhenIdle bool) error {
	bindings, _, err := bindCatalog(liveTools)
	if err != nil {
		return err
	}
	var targets []durable.Task
	var latestGen *durable.Task
	for i := range tasks {
		t := tasks[i]
		if t.Kind != generationKind {
			continue
		}
		if latestGen == nil || t.ID > latestGen.ID {
			tc := t
			latestGen = &tc
		}
		if !t.Status.Terminal() {
			targets = append(targets, t)
		}
	}
	if len(targets) == 0 && checkLatestWhenIdle && latestGen != nil {
		targets = append(targets, *latestGen)
	}
	for _, task := range targets {
		if err := verifyTaskToolFingerprintsWithBindings(task, bindings); err != nil {
			return err
		}
	}
	return nil
}

// VerifyTaskToolFingerprints verifies that liveTools match the persisted tool
// fingerprints recorded on a single generation task.
func VerifyTaskToolFingerprints(task durable.Task, liveTools []agent.Tool) error {
	bindings, _, err := bindCatalog(liveTools)
	if err != nil {
		return err
	}
	return verifyTaskToolFingerprintsWithBindings(task, bindings)
}

func verifyTaskToolFingerprintsWithBindings(task durable.Task, bindings map[string]toolBinding) error {
	declared, err := extractTaskDeclaredTools(task)
	if err != nil {
		return err
	}
	if len(declared) == 0 {
		return nil
	}
	for _, decl := range declared {
		binding, ok := bindings[decl.Spec.Name]
		if !ok {
			return fmt.Errorf("%w: tool %q missing from live catalog", ErrToolFingerprintMismatch, decl.Spec.Name)
		}
		if binding.declaration.Fingerprint != decl.Fingerprint {
			return fmt.Errorf("%w: tool %q fingerprint changed", ErrToolFingerprintMismatch, decl.Spec.Name)
		}
	}
	return nil
}

func extractTaskDeclaredTools(task durable.Task) ([]declaredTool, error) {
	if task.Kind != generationKind {
		return nil, nil
	}
	if task.Phase != phasePrepare && len(task.Checkpoint) > 0 && string(task.Checkpoint) != "null" {
		var cp struct {
			Tools   []declaredTool `json:"tools"`
			Request requestState   `json:"request"`
		}
		if err := json.Unmarshal(task.Checkpoint, &cp); err != nil {
			return nil, fmt.Errorf("decode generation checkpoint tools: %w", err)
		}
		if len(cp.Request.Tools) > 0 {
			return cp.Request.Tools, nil
		}
		if len(cp.Tools) > 0 {
			return cp.Tools, nil
		}
	}
	start, err := readGenerationStart(task)
	if err != nil {
		return nil, err
	}
	return start.Request.Tools, nil
}

type declaredTool struct {
	Spec        agent.ToolSpec       `json:"spec"`
	Replay      durable.ReplayPolicy `json:"replay"`
	Fingerprint [sha256.Size]byte    `json:"fingerprint"`
	Resumable   bool                 `json:"resumable,omitempty"`
}

type toolBinding struct {
	declaration       declaredTool
	tool              agent.Tool
	arguments, output *jsonschema.Resolved
}

type pinnedTools struct {
	requestID string
	provider  agent.Provider
	bindings  map[string]toolBinding
	done      chan struct{}
}

// SetTools replaces the tool catalog. The channel closes when the pinned
// request has finished or the session closes.
func (s *Session) SetTools(tools []agent.Tool) (<-chan struct{}, error) {
	bindings, specs, err := bindCatalog(tools)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, durable.ErrClosed
	}
	return s.replaceCatalog(bindings, specs), nil
}

// SetExecution atomically installs a provider, system prompt and tool catalog.
func (s *Session) SetExecution(provider agent.Provider, system string, tools []agent.Tool) (<-chan struct{}, error) {
	if provider == nil {
		return nil, errors.New("durable session requires a provider")
	}
	bindings, specs, err := bindCatalog(tools)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, durable.ErrClosed
	}
	s.provider, s.system = provider, system
	return s.replaceCatalog(bindings, specs), nil
}

func bindCatalog(tools []agent.Tool) (map[string]toolBinding, []declaredTool, error) {
	bindings := make(map[string]toolBinding, len(tools))
	specs := make([]declaredTool, 0, len(tools))
	for _, tool := range tools {
		binding, err := bindTool(tool)
		if err != nil {
			return nil, nil, err
		}
		name := binding.declaration.Spec.Name
		if _, exists := bindings[name]; exists {
			return nil, nil, fmt.Errorf("duplicate tool %q", name)
		}
		bindings[name] = binding
		specs = append(specs, binding.declaration)
	}
	return bindings, specs, nil
}

func (s *Session) replaceCatalog(bindings map[string]toolBinding, specs []declaredTool) <-chan struct{} {
	s.catalog, s.specs = bindings, specs
	var running []<-chan struct{}
	if s.pin != nil {
		running = append(running, s.pin.done)
	}
	if s.providerDone != nil {
		running = append(running, s.providerDone)
	}
	for done := range s.backgroundProviders {
		running = append(running, done)
	}
	return s.inputCalls.Drained(running...)
}

func (s *Session) acquireProvider() (agent.Provider, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.providerDone = make(chan struct{})
	return s.provider, s.model
}

func (s *Session) releaseProvider() {
	s.mu.Lock()
	defer s.mu.Unlock()
	close(s.providerDone)
	s.providerDone = nil
}

func bindTool(tool agent.Tool) (toolBinding, error) {
	if tool == nil {
		return toolBinding{}, errors.New("tool is nil")
	}
	spec := tool.Spec()
	if err := transcript.ValidateToolName(spec.Name); err != nil {
		return toolBinding{}, err
	}
	spec, err := transcript.NormalizeToolSpec(spec)
	if err != nil {
		return toolBinding{}, err
	}
	var encoded bytes.Buffer
	if err := json.Compact(&encoded, spec.Parameters); err != nil {
		return toolBinding{}, fmt.Errorf("tool %q has invalid parameters JSON: %w", spec.Name, err)
	}
	spec.Parameters = encoded.Bytes()
	policy := durable.ReplayUnsafe
	if replay, ok := tool.(durable.ToolReplayPolicy); ok {
		policy = replay.ReplayPolicy()
	} else if replay, ok := tool.(agent.ReplaySafeTool); ok && replay.ReplaySafe() {
		policy = durable.ReplaySafe
	}
	if policy != durable.ReplaySafe && policy != durable.ReplayUnsafe && policy != durable.ReplayContained {
		return toolBinding{}, fmt.Errorf("tool %q has invalid replay policy %q", spec.Name, policy)
	}
	if policy == durable.ReplayContained {
		ct, ok := tool.(containedTool)
		if !ok || ct.ToolRecovery() == nil {
			return toolBinding{}, fmt.Errorf("tool %q declares contained replay without recovery hooks", spec.Name)
		}
		spec.ExecutionMode = agent.ToolExecutionSequential
	}
	version := ""
	if versioned, ok := tool.(ToolVersion); ok {
		version = versioned.DurableToolVersion()
	}
	description, err := json.Marshal(struct {
		Spec    agent.ToolSpec
		Type    string
		Version string
		Replay  durable.ReplayPolicy
	}{spec, fmt.Sprintf("%T", tool), version, policy})
	if err != nil {
		return toolBinding{}, err
	}
	declaration := declaredTool{Spec: spec, Replay: policy, Fingerprint: sha256.Sum256(description)}
	binding := toolBinding{declaration: declaration, tool: tool}
	if resumable, ok := tool.(durabletool.DurableTool); ok {
		binding.declaration.Resumable = true
		binding.arguments, err = resolveToolSchema(spec.Parameters)
		if err != nil {
			return toolBinding{}, fmt.Errorf("tool %q argument schema: %w", spec.Name, err)
		}
		output := resumable.StructuredOutputSchema()
		if len(output) != 0 {
			binding.output, err = resolveToolSchema(output)
			if err != nil {
				return toolBinding{}, fmt.Errorf("tool %q structured output schema: %w", spec.Name, err)
			}
		}
		// Preserve ordinary-tool fingerprints for checkpoints already on disk.
		identity, err := json.Marshal(struct {
			Spec    agent.ToolSpec
			Type    string
			Version string
			Output  json.RawMessage
		}{spec, fmt.Sprintf("%T", tool), version, output})
		if err != nil {
			return toolBinding{}, err
		}
		binding.declaration.Fingerprint = sha256.Sum256(identity)
	}
	return binding, nil
}

func (s *Session) pinRecoveredTools(request requestState) *pinnedTools {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pin != nil && s.pin.requestID == request.ID {
		return s.pin
	}
	bindings := make(map[string]toolBinding, len(request.Tools))
	for _, declared := range request.Tools {
		name := declared.Spec.Name
		if binding, ok := s.catalog[name]; ok && binding.declaration.Fingerprint == declared.Fingerprint {
			bindings[name] = binding
		}
	}
	if s.pin != nil {
		close(s.pin.done)
	}
	s.pin = &pinnedTools{requestID: request.ID, provider: s.provider, bindings: bindings, done: make(chan struct{})}
	return s.pin
}

func (s *Session) releasePin() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pin != nil {
		close(s.pin.done)
		s.pin = nil
	}
}

func (request requestState) toolMode(name string) agent.ToolExecutionMode {
	declared, _ := request.toolDeclaration(name)
	return declared.Spec.ExecutionMode
}

type toolExecMeta struct {
	EffectiveArgs json.RawMessage
	Skipped       bool
	PreToolDenied bool
}

func (s *Session) executeTool(
	ctx context.Context, taskID durable.TaskID, group *durable.ToolGroup, pin *pinnedTools, turn turnState, index, progressIndex int,
) (agent.Message, toolExecMeta, error) {
	call := turn.Calls[index]
	block := call.Block
	rawArgs := toolArguments(call)
	meta := toolExecMeta{EffectiveArgs: rawArgs}
	if call.Error != "" {
		meta.Skipped = true
		return toolError(block.ID, call.Error), meta, nil
	}
	declared, offered := turn.Request.toolDeclaration(block.Name)
	if !offered {
		meta.Skipped = true
		return toolError(block.ID, fmt.Sprintf("tool %q was not declared for this request", block.Name)), meta, nil
	}
	binding := pin.bindings[block.Name]
	effectiveArgs := rawArgs
	if ctx.Err() == nil {
		rec, err := s.evalPreToolUse(ctx, toolEntryID(turn.Request, progressIndex), block.ID, block.Name, binding.tool, rawArgs, declared.Spec.Parameters, binding.arguments)
		if err != nil {
			return agent.Message{}, meta, err
		}
		if rec.Decision == PreToolDeny {
			meta.PreToolDenied = true
			return toolError(block.ID, rec.Reason), meta, nil
		}
		if len(rec.EffectiveArguments) > 0 {
			effectiveArgs = rec.EffectiveArguments
			meta.EffectiveArgs = effectiveArgs
		}
	}
	var recovery *durable.ToolRecovery
	if ct, ok := binding.tool.(containedTool); ok {
		recovery = ct.ToolRecovery()
	}
	toolCtx := ctx
	if s.hasSubagentDriver {
		toolCtx = withSubagentHost(toolCtx, s.SubagentHost())
	}
	result, err := group.RunWithSettlement(toolCtx, durable.ToolCall{
		Key:  fmt.Sprintf("%s/%d", turn.Request.ID, index),
		Name: block.Name, Arguments: effectiveArgs, Replay: declared.Replay, Recovery: recovery,
	}, func(ctx context.Context, intent durable.ToolIntent) (any, error) {
		if binding.tool == nil {
			return nil, fmt.Errorf("declared implementation of tool %q is unavailable", block.Name)
		}
		if err := s.startToolProgress(ctx, taskID, turn.Request.ID, progressIndex); err != nil {
			return nil, err
		}
		execCtx := agent.WithToolIdentity(s.identityContext(ctx), block.ID, intent.ID)
		if s.hasSubagentDriver {
			execCtx = withSubagentHost(execCtx, s.SubagentHost())
		}
		content, err := binding.tool.Execute(execCtx, bytes.Clone(intent.Arguments), func(update string) {
			s.reportToolProgress(ctx, turn.Request.ID, progressIndex, block, update)
		})
		var resultErr *agent.ToolResultError
		if errors.As(err, &resultErr) {
			return agent.ToolResultMessage(block.ID, content, err), nil
		}
		return content, err
	}, func(tx *durable.Tx) error {
		return s.setToolProgressStatus(tx, turn.Request.ID, progressIndex, ToolDone)
	})
	if err != nil {
		return agent.Message{}, meta, err
	}
	if result.Status == durable.ToolSkipped {
		meta.Skipped = true
		return toolError(block.ID, agent.SkippedToolCall), meta, nil
	}
	if result.Status != durable.ToolCompleted {
		return toolError(block.ID, result.Error), meta, nil
	}
	message := agent.Message{Role: "tool", ToolCallID: block.ID}
	// Tool-reported failures store a message so recovery also preserves their
	// blocks and error flag. Ordinary receipts are still arrays of blocks.
	if bytes.HasPrefix(result.Result, []byte("{")) {
		if err := json.Unmarshal(result.Result, &message); err != nil {
			return agent.Message{}, meta, fmt.Errorf("decode tool error receipt %s: %w", result.Intent.ID, err)
		}
		return message, meta, nil
	}
	if err := json.Unmarshal(result.Result, &message.Content); err != nil {
		return agent.Message{}, meta, fmt.Errorf("decode tool receipt %s: %w", result.Intent.ID, err)
	}
	return message, meta, nil
}

func toolError(id, reason string) agent.Message {
	return agent.ToolResultMessage(id, nil, errors.New(reason))
}

func toolArguments(call agent.ModelToolCall) json.RawMessage {
	if call.PreparedArguments != nil {
		return call.PreparedArguments
	}
	return call.Block.Arguments
}
