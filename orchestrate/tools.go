package orchestrate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/trace"
)

// ReservedSubagentToolNames lists the 5 built-in durable tree subagent tool names.
func ReservedSubagentToolNames() []string {
	return []string{
		"spawn_subagent",
		"send_subagent",
		"wait_subagents",
		"inspect_subagent",
		"cancel_subagent",
	}
}

func (m *TreeManager) toolsForCaller(scope callerScope) []agent.Tool {
	return []agent.Tool{
		m.spawnTool(scope),
		m.sendTool(scope),
		m.waitTool(scope),
		m.inspectTool(scope),
		m.cancelTool(scope),
	}
}

type waitParkCheckpoint struct {
	Policy  string       `json:"policy"`
	Targets []WaitTarget `json:"targets"`
}

type subagentOutcomeItem struct {
	SubagentID string         `json:"subagent_id"`
	TaskID     durable.TaskID `json:"task_id,omitempty"`
	Turn       int            `json:"turn"`
	Status     string         `json:"status"`
	Summary    string         `json:"summary,omitempty"`
	Error      string         `json:"error,omitempty"`
	PendingIDs []string       `json:"pending_ids,omitempty"`
}

func jsonToolResult(v any) (durabletool.ToolExecution, error) {
	encoded, err := json.Marshal(v)
	if err != nil {
		return durabletool.ToolExecution{}, err
	}
	return durabletool.ToolExecution{
		Result: &durabletool.ToolResult{
			Output:           []agent.Block{{Type: "text", Text: string(encoded)}},
			StructuredOutput: encoded,
		},
	}, nil
}

const (
	readOnly         = "read-only"
	workspaceWrite   = "workspace-write"
	dangerFullAccess = "danger-full-access"
)

type subagentPolicy struct {
	sandbox string
	network bool
}

func sandboxRank(level string) int {
	switch level {
	case readOnly:
		return 0
	case workspaceWrite:
		return 1
	case dangerFullAccess:
		return 2
	default:
		return -1
	}
}

// narrow returns the requested effective policy under the parent's current
// ceiling. Persisted policies are validated separately so inherit cannot grow
// with a later parent policy change.
func narrow(parent subagentPolicy, req subagentPolicy) (subagentPolicy, error) {
	switch req.sandbox {
	case "":
		req.sandbox = readOnly
	case "inherit":
		req.sandbox = parent.sandbox
	case readOnly, workspaceWrite:
	default:
		return subagentPolicy{}, fmt.Errorf("orchestrate: invalid requested sandbox %q", req.sandbox)
	}
	if err := checkChildPolicy(parent, req); err != nil {
		return subagentPolicy{}, err
	}
	return req, nil
}

func checkChildPolicy(parent, child subagentPolicy) error {
	rank := sandboxRank(child.sandbox)
	if rank < 0 || rank > sandboxRank(parent.sandbox) {
		return fmt.Errorf("orchestrate: child sandbox %q exceeds or violates parent sandbox %q", child.sandbox, parent.sandbox)
	}
	if child.network && (!parent.network || child.sandbox == readOnly) {
		return errors.New("orchestrate: child network requires a writable sandbox and parent network access")
	}
	return nil
}

func rootChildCeiling(cfg TreeConfig) subagentPolicy {
	level := cfg.ParentSandboxMode
	if sandboxRank(level) > 0 && cfg.Pool.allowedMode == codingtools.ModeReadOnly {
		level = readOnly
	}
	return subagentPolicy{sandbox: level, network: cfg.ParentNetworkAccess && level != readOnly}
}

func writeLeasePathForSubagent(cfg TreeConfig, sandbox, childWorkDir string) (string, error) {
	if sandbox == dangerFullAccess {
		return CanonicalLeasePath(cfg.WorkDir)
	}
	return childWorkDir, nil
}

func subagentSignalKey(taskID durable.TaskID, agentID, turnKey string) string {
	return fmt.Sprintf("sub:%d:%s:%s", taskID, agentID, turnKey)
}

func (m *TreeManager) spawnTool(scope callerScope) durabletool.DurableTool {
	params := json.RawMessage(`{
		"type": "object",
		"additionalProperties": false,
		"properties": {
			"prompt": {"type": "string", "description": "Initial task instruction for the subagent"},
			"id": {"type": "string", "description": "Optional unique subagent identifier"},
			"work_dir": {"type": "string", "description": "Directory within the parent's work_dir (defaults to that directory)"},
			"sandbox": {"type": "string", "enum": ["read-only", "workspace-write", "inherit"], "default": "read-only"},
			"network": {"type": "boolean", "default": false, "description": "Enable shell networking only if the parent allows it and the child is writable"},
			"wait": {"type": "boolean", "default": false, "description": "Wait for the first turn to settle"}
		},
		"required": ["prompt"]
	}`)
	return durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:        "spawn_subagent",
			Description: "Launch a persistent subagent. Defaults to read-only with shell networking disabled. Set sandbox to workspace-write or inherit within the parent ceiling.",
			Parameters:  params,
		},
		OutputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"subagent_id": {"type": "string"},
				"task_id": {"type": "integer"},
				"turn": {"type": "integer"},
				"status": {"type": "string"},
				"summary": {"type": "string"},
				"error": {"type": "string"}
			},
			"required": ["subagent_id", "turn", "status"]
		}`),
		Replay:  durable.ReplaySafe,
		Version: "4/tree/spawn_subagent",
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return m.execSpawn(ctx, scope, inv)
		},
	}
}

func (m *TreeManager) execSpawn(ctx context.Context, scope callerScope, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
	root := m.sessionForScope(scope)
	if root == nil {
		return durabletool.ToolExecution{}, errors.New("orchestrate: tree manager not attached to a root session")
	}
	if len(inv.Checkpoint) > 0 && inv.Wake != nil {
		return m.resumeSingleTargetWake(ctx, root, inv, "spawn")
	}

	var args struct {
		ID      string `json:"id"`
		Prompt  string `json:"prompt"`
		Sandbox string `json:"sandbox"`
		Network bool   `json:"network"`
		WorkDir string `json:"work_dir"`
		Wait    bool   `json:"wait"`
	}
	dec := json.NewDecoder(bytes.NewReader(inv.Arguments))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&args); err != nil {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode spawn_subagent args: %w", err)
	}
	if err := dec.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return durabletool.ToolExecution{}, errors.New("orchestrate: spawn_subagent expects one JSON object")
	}
	if strings.TrimSpace(args.Prompt) == "" {
		return durabletool.ToolExecution{}, errors.New("orchestrate: spawn_subagent prompt must not be empty")
	}
	cfg := m.config()
	callerID, callerDepth := scope.agentID, scope.depth
	if callerDepth+1 > cfg.MaxDepth {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: subagent depth %d exceeds maxDepth %d", callerDepth+1, cfg.MaxDepth)
	}

	if args.ID != "" {
		if err := validateSubagentID(args.ID); err != nil {
			return durabletool.ToolExecution{}, err
		}
	}

	opKey := subagentOpKey(callerID, inv.TaskID)
	traceID := agent.IdentityFromContext(ctx).TraceID
	if traceID == "" {
		traceID = root.TraceID()
	}

	var (
		assign   TurnAssignment
		admitted bool
		child    subagentPolicy
		workDir  string
	)
	txErr := childWriteTransaction(ctx, root, cfg.Processes, func(tx *durable.Tx, check func(string, string) error) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		parent, parentDir, err := childCeiling(state, cfg, callerID)
		if err != nil {
			return err
		}
		child, err = narrow(parent, subagentPolicy{sandbox: args.Sandbox, network: args.Network})
		if err != nil {
			return err
		}
		workDir, err = validateChildWorkDir(ctx, parentDir, args.WorkDir)
		if err != nil {
			return err
		}
		if existing, ok := state.OpDedup[opKey]; ok {
			if _, _, err := childCeiling(state, cfg, existing.AgentID); err != nil {
				return err
			}
			assign = existing
			if args.Wait {
				sigKey := subagentSignalKey(inv.TaskID, existing.AgentID, existing.TurnKey)
				if _, err := tx.SubscribeSubmission(existing.AgentID, existing.TurnKey, inv.TaskID, sigKey); err != nil {
					return err
				}
			}
			return nil
		}
		id := args.ID
		if id == "" {
			for {
				state.NextSeq++
				candidate := fmt.Sprintf("sub-%d", state.NextSeq)
				if _, exists := state.Agents[candidate]; !exists {
					id = candidate
					break
				}
			}
		} else if _, exists := state.Agents[id]; exists {
			return fmt.Errorf("orchestrate: subagent %q already exists", id)
		}

		now := root.Now()
		turnKey := subagentTurnKey(id, 1)
		var notifyTaskID durable.TaskID
		var notifyKey string
		if args.Wait {
			notifyTaskID = inv.TaskID
			notifyKey = subagentSignalKey(inv.TaskID, id, turnKey)
		}
		receipt, err := root.SubmitChildTurnTx(tx, durablesession.ChildTurnRequest{
			ConversationID: id,
			ParentID:       callerID,
			OwnerTaskID:    inv.TaskID,
			TurnKey:        turnKey,
			Prompt:         args.Prompt,
			NotifyTaskID:   notifyTaskID,
			NotifyKey:      notifyKey,
		})
		if err != nil {
			return err
		}
		if child.sandbox != readOnly {
			leasePath, err := writeLeasePathForSubagent(cfg, child.sandbox, workDir)
			if err != nil {
				return err
			}
			if err := check("", leasePath); err != nil {
				return err
			}
			if err := acquireWriteLeaseTx(tx, durable.WriteLease{
				LeaseKey:       id,
				ConversationID: id,
				TaskID:         receipt.Submission.GenerationID,
				Scope:          "subagent",
				Path:           leasePath,
				CreatedAt:      now.UnixNano(),
			}); err != nil {
				return err
			}
		}

		state.Agents[id] = SubagentRecord{
			ID:        id,
			ParentID:  callerID,
			Depth:     callerDepth + 1,
			Sandbox:   child.sandbox,
			Network:   child.network,
			WorkDir:   workDir,
			CreatedAt: now,
			UpdatedAt: now,
		}
		assign = TurnAssignment{
			AgentID:      id,
			Turn:         1,
			TurnKey:      turnKey,
			GenerationID: receipt.Submission.GenerationID,
		}
		state.MaxOutputBytes = cfg.MaxOutputBytes
		state.OpDedup[opKey] = assign
		admitted = true
		if err := writeTreeStateTx(tx, state); err != nil {
			return err
		}
		m.stageSubagentLifecycle(assign.GenerationID, assign.AgentID, subagentTitle(assign.AgentID, child.sandbox, args.Prompt), workDir)
		return nil
	})
	if txErr != nil {
		if admitted {
			m.discardSubagentLifecycle(assign.GenerationID)
		}
		return durabletool.ToolExecution{}, txErr
	}

	if admitted {
		m.recordTrace(root, trace.Event{
			Kind:          "subagent_spawn",
			TraceID:       traceID,
			AgentID:       assign.AgentID,
			ParentAgentID: parentLabelFor(callerID),
			Phase:         "turn:1",
			Status:        "running",
			Engine:        string(EngineDurable),
		})
		// Post-commit and before waking the background scheduler: the child
		// generation is durable now and Start must precede any fast End.
		m.emitSubagentStart(root, assign.GenerationID, assign.AgentID, subagentTitle(assign.AgentID, child.sandbox, args.Prompt), workDir)
	}

	root.EnsureBackgroundScheduler()

	if !args.Wait {
		return jsonToolResult(subagentOutcomeItem{
			SubagentID: assign.AgentID,
			TaskID:     assign.GenerationID,
			Turn:       assign.Turn,
			Status:     "running",
		})
	}

	return m.parkOrReturnSingleTarget(ctx, root, inv.TaskID, WaitTarget(assign))
}

func (m *TreeManager) sendTool(scope callerScope) durabletool.DurableTool {
	return durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:        "send_subagent",
			Description: "Send a follow-up turn prompt to an existing idle, non-canceled subagent.",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"id": {"type": "string", "description": "Target subagent identifier"},
					"prompt": {"type": "string", "description": "Next turn instruction"},
					"wait": {"type": "boolean", "description": "Wait for this turn to complete before returning (default false)"}
				},
				"required": ["id", "prompt"]
			}`),
		},
		OutputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"subagent_id": {"type": "string"},
				"task_id": {"type": "integer"},
				"turn": {"type": "integer"},
				"status": {"type": "string"},
				"summary": {"type": "string"},
				"error": {"type": "string"}
			},
			"required": ["subagent_id", "turn", "status"]
		}`),
		Replay:  durable.ReplaySafe,
		Version: "1/tree/send_subagent",
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return m.execSend(ctx, scope, inv)
		},
	}
}

func (m *TreeManager) execSend(ctx context.Context, scope callerScope, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
	root := m.sessionForScope(scope)
	if root == nil {
		return durabletool.ToolExecution{}, errors.New("orchestrate: tree manager not attached to a root session")
	}
	callerID := scope.agentID
	cfg := m.config()

	if len(inv.Checkpoint) > 0 && inv.Wake != nil {
		return m.resumeSingleTargetWake(ctx, root, inv, "send")
	}

	var args struct {
		ID     string `json:"id"`
		Prompt string `json:"prompt"`
		Wait   bool   `json:"wait"`
	}
	if err := json.Unmarshal(inv.Arguments, &args); err != nil {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode send_subagent args: %w", err)
	}
	if strings.TrimSpace(args.ID) == "" || strings.TrimSpace(args.Prompt) == "" {
		return durabletool.ToolExecution{}, errors.New("orchestrate: send_subagent requires id and prompt")
	}

	opKey := subagentOpKey(callerID, inv.TaskID)
	traceID := agent.IdentityFromContext(ctx).TraceID
	if traceID == "" {
		traceID = root.TraceID()
	}

	var (
		assign       TurnAssignment
		admitted     bool
		childMode    string
		childWorkDir string
	)
	txErr := childWriteTransaction(ctx, root, cfg.Processes, func(tx *durable.Tx, check func(string, string) error) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		if existing, ok := state.OpDedup[opKey]; ok {
			if _, _, err := childCeiling(state, cfg, existing.AgentID); err != nil {
				return err
			}
			assign = existing
			if args.Wait {
				sigKey := subagentSignalKey(inv.TaskID, existing.AgentID, existing.TurnKey)
				if _, err := tx.SubscribeSubmission(existing.AgentID, existing.TurnKey, inv.TaskID, sigKey); err != nil {
					return err
				}
			}
			return nil
		}
		rec, ok := state.Agents[args.ID]
		if !ok {
			return fmt.Errorf("orchestrate: subagent %q not found", args.ID)
		}
		if rec.ParentID != callerID {
			return fmt.Errorf("orchestrate: subagent %q is not a direct child of caller", args.ID)
		}
		if rec.Cancelled {
			return fmt.Errorf("orchestrate: subagent %q is canceled", args.ID)
		}
		view, err := readTurnViewTx(tx, rec)
		if err != nil {
			return err
		}
		if view.running() {
			return fmt.Errorf("orchestrate: subagent %q is already running turn %d", args.ID, view.Turn)
		}
		if _, _, err := childCeiling(state, cfg, rec.ID); err != nil {
			return err
		}

		now := root.Now()
		nextTurn := view.Turn + 1
		turnKey := subagentTurnKey(rec.ID, nextTurn)
		var notifyTaskID durable.TaskID
		var notifyKey string
		if args.Wait {
			notifyTaskID = inv.TaskID
			notifyKey = subagentSignalKey(inv.TaskID, rec.ID, turnKey)
		}
		receipt, err := root.SubmitChildTurnTx(tx, durablesession.ChildTurnRequest{
			ConversationID: rec.ID,
			ParentID:       callerID,
			OwnerTaskID:    inv.TaskID,
			TurnKey:        turnKey,
			Prompt:         args.Prompt,
			NotifyTaskID:   notifyTaskID,
			NotifyKey:      notifyKey,
		})
		if err != nil {
			return err
		}
		if rec.Sandbox != readOnly {
			leasePath, err := writeLeasePathForSubagent(cfg, rec.Sandbox, rec.WorkDir)
			if err != nil {
				return err
			}
			if err := check("", leasePath); err != nil {
				return err
			}
			if err := acquireWriteLeaseTx(tx, durable.WriteLease{
				LeaseKey:       rec.ID,
				ConversationID: rec.ID,
				TaskID:         receipt.Submission.GenerationID,
				Scope:          "subagent",
				Path:           leasePath,
				CreatedAt:      now.UnixNano(),
			}); err != nil {
				return err
			}
		}

		rec.UpdatedAt = now
		state.Agents[rec.ID] = rec
		childMode, childWorkDir = rec.Sandbox, rec.WorkDir

		assign = TurnAssignment{
			AgentID:      rec.ID,
			Turn:         nextTurn,
			TurnKey:      turnKey,
			GenerationID: receipt.Submission.GenerationID,
		}
		state.MaxOutputBytes = cfg.MaxOutputBytes
		state.OpDedup[opKey] = assign
		admitted = true
		if err := writeTreeStateTx(tx, state); err != nil {
			return err
		}
		m.stageSubagentLifecycle(assign.GenerationID, assign.AgentID, subagentTitle(assign.AgentID, childMode, args.Prompt), childWorkDir)
		return nil
	})
	if txErr != nil {
		if admitted {
			m.discardSubagentLifecycle(assign.GenerationID)
		}
		return durabletool.ToolExecution{}, txErr
	}

	if admitted {
		m.recordTrace(root, trace.Event{
			Kind:          "subagent_send",
			TraceID:       traceID,
			AgentID:       assign.AgentID,
			ParentAgentID: parentLabelFor(callerID),
			Phase:         fmt.Sprintf("turn:%d", assign.Turn),
			Status:        "running",
			Engine:        string(EngineDurable),
		})
		// Post-commit and before waking the background scheduler: the follow-up
		// generation is durable now and Start must precede any fast End.
		m.emitSubagentStart(root, assign.GenerationID, assign.AgentID, subagentTitle(assign.AgentID, childMode, args.Prompt), childWorkDir)
	}

	root.EnsureBackgroundScheduler()

	if !args.Wait {
		return jsonToolResult(subagentOutcomeItem{
			SubagentID: assign.AgentID,
			TaskID:     assign.GenerationID,
			Turn:       assign.Turn,
			Status:     "running",
		})
	}

	return m.parkOrReturnSingleTarget(ctx, root, inv.TaskID, WaitTarget(assign))
}

func (m *TreeManager) waitTool(scope callerScope) durabletool.DurableTool {
	return durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:        "wait_subagents",
			Description: "Wait for one or more subagents to settle using all_settled (default) or any policy.",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"ids": {
						"type": "array",
						"items": {"type": "string"},
						"minItems": 1,
						"description": "Subagent IDs to wait for"
					},
					"policy": {
						"type": "string",
						"enum": ["all_settled", "any"],
						"description": "Wait policy: all_settled (default) or any"
					}
				},
				"required": ["ids"]
			}`),
		},
		OutputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"policy": {"type": "string"},
				"results": {
					"type": "array",
					"items": {
						"type": "object",
						"properties": {
							"subagent_id": {"type": "string"},
							"task_id": {"type": "integer"},
							"turn": {"type": "integer"},
							"status": {"type": "string"},
							"summary": {"type": "string"},
							"error": {"type": "string"}
						},
						"required": ["subagent_id", "turn", "status"]
					}
				},
				"pending_ids": {
					"type": "array",
					"items": {"type": "string"}
				}
			},
			"required": ["policy", "results"]
		}`),
		Replay:  durable.ReplaySafe,
		Version: "1/tree/wait_subagents",
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return m.execWait(ctx, scope, inv)
		},
	}
}

func (m *TreeManager) execWait(ctx context.Context, scope callerScope, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
	root := m.sessionForScope(scope)
	if root == nil {
		return durabletool.ToolExecution{}, errors.New("orchestrate: tree manager not attached to a root session")
	}
	callerID := scope.agentID

	// Waking from prior park: evaluate pinned targets; return if satisfied, else re-park on remaining signals.
	if len(inv.Checkpoint) > 0 && inv.Wake != nil {
		var cp waitParkCheckpoint
		if err := json.Unmarshal(inv.Checkpoint, &cp); err != nil {
			return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode wait checkpoint: %w", err)
		}
		return m.evaluateOrParkWait(ctx, root, inv.TaskID, cp)
	}

	var args struct {
		IDs    []string `json:"ids"`
		Policy string   `json:"policy"`
	}
	if err := json.Unmarshal(inv.Arguments, &args); err != nil {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode wait_subagents args: %w", err)
	}
	if len(args.IDs) == 0 {
		return durabletool.ToolExecution{}, errors.New("orchestrate: wait_subagents requires at least one id")
	}
	policy := strings.ToLower(strings.TrimSpace(args.Policy))
	if policy == "" {
		policy = "all_settled"
	}
	if policy != "all_settled" && policy != "any" {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: unsupported wait policy %q", args.Policy)
	}

	seen := make(map[string]bool, len(args.IDs))
	ids := make([]string, 0, len(args.IDs))
	for _, id := range args.IDs {
		id = strings.TrimSpace(id)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return durabletool.ToolExecution{}, errors.New("orchestrate: wait_subagents ids must not be empty")
	}

	var targets []WaitTarget
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		targets = make([]WaitTarget, 0, len(ids))
		for _, id := range ids {
			rec, ok := state.Agents[id]
			if !ok {
				return fmt.Errorf("orchestrate: subagent %q not found", id)
			}
			if rec.ParentID != callerID {
				return fmt.Errorf("orchestrate: subagent %q is not a direct child of caller", id)
			}
			view, err := readTurnViewTx(tx, rec)
			if err != nil {
				return err
			}
			targets = append(targets, view.WaitTarget)
		}
		return nil
	}); err != nil {
		return durabletool.ToolExecution{}, err
	}

	m.recordTrace(root, trace.Event{
		Kind:           "subagent_wait",
		ConversationID: callerID,
		TaskID:         int64(inv.TaskID),
		TraceID:        m.traceIDForSession(root, agent.IdentityFromContext(ctx).TraceID),
		AgentID:        strings.Join(ids, ","),
		ParentAgentID:  parentLabelFor(callerID),
		Phase:          policy,
		Status:         "waiting",
		Engine:         string(EngineDurable),
	})

	return m.evaluateOrParkWait(ctx, root, inv.TaskID, waitParkCheckpoint{
		Policy:  policy,
		Targets: targets,
	})
}

func isWaitSatisfied(policy string, settled, total int) bool {
	if policy == "any" {
		return settled > 0
	}
	return settled == total
}

func (m *TreeManager) evaluateOrParkWait(ctx context.Context, root *durablesession.Session, toolTaskID durable.TaskID, cp waitParkCheckpoint) (durabletool.ToolExecution, error) {
	var (
		settled        int
		items          []subagentOutcomeItem
		pendingSignals []string
	)
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		settled = 0
		items = make([]subagentOutcomeItem, 0, len(cp.Targets))
		pendingSignals = nil
		for _, target := range cp.Targets {
			item, isTerminal, err := resolveWaitTargetTx(tx, state, target, m.config().MaxOutputBytes)
			if err != nil {
				return err
			}
			items = append(items, item)
			if isTerminal {
				settled++
				continue
			}
			key := subagentSignalKey(toolTaskID, target.AgentID, target.TurnKey)
			if _, err := tx.SubscribeSubmission(target.AgentID, target.TurnKey, toolTaskID, key); err != nil {
				return err
			}
			pendingSignals = append(pendingSignals, key)
		}
		return nil
	}); err != nil {
		return durabletool.ToolExecution{}, err
	}

	if isWaitSatisfied(cp.Policy, settled, len(cp.Targets)) || len(pendingSignals) == 0 {
		var (
			results    []subagentOutcomeItem
			pendingIDs []string
		)
		if cp.Policy == "any" {
			for _, it := range items {
				if isTerminalOutcomeStatus(it.Status) {
					results = append(results, it)
				} else {
					pendingIDs = append(pendingIDs, it.SubagentID)
				}
			}
		} else {
			results = items
		}
		if results == nil {
			results = []subagentOutcomeItem{}
		}
		return jsonToolResult(struct {
			Policy     string                `json:"policy"`
			Results    []subagentOutcomeItem `json:"results"`
			PendingIDs []string              `json:"pending_ids,omitempty"`
		}{
			Policy:     cp.Policy,
			Results:    results,
			PendingIDs: pendingIDs,
		})
	}

	rawCP, err := json.Marshal(cp)
	if err != nil {
		return durabletool.ToolExecution{}, err
	}
	return durabletool.ToolExecution{
		Park: &durabletool.ToolPark{
			Checkpoint: rawCP,
			Signals:    pendingSignals,
		},
	}, nil
}

func (m *TreeManager) parkOrReturnSingleTarget(ctx context.Context, root *durablesession.Session, toolTaskID durable.TaskID, target WaitTarget) (durabletool.ToolExecution, error) {
	var (
		item       subagentOutcomeItem
		isTerminal bool
		sigKey     = subagentSignalKey(toolTaskID, target.AgentID, target.TurnKey)
	)
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		item, isTerminal, err = resolveWaitTargetTx(tx, state, target, m.config().MaxOutputBytes)
		if err != nil {
			return err
		}
		if !isTerminal {
			_, err := tx.SubscribeSubmission(target.AgentID, target.TurnKey, toolTaskID, sigKey)
			return err
		}
		return nil
	}); err != nil {
		return durabletool.ToolExecution{}, err
	}

	if isTerminal {
		return jsonToolResult(item)
	}
	rawCP, err := json.Marshal(waitParkCheckpoint{
		Policy:  "all_settled",
		Targets: []WaitTarget{target},
	})
	if err != nil {
		return durabletool.ToolExecution{}, err
	}
	return durabletool.ToolExecution{
		Park: &durabletool.ToolPark{
			Checkpoint: rawCP,
			Signals:    []string{sigKey},
		},
	}, nil
}

func (m *TreeManager) resumeSingleTargetWake(ctx context.Context, root *durablesession.Session, inv durabletool.ToolInvocation, label string) (durabletool.ToolExecution, error) {
	var cp waitParkCheckpoint
	if err := json.Unmarshal(inv.Checkpoint, &cp); err != nil {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode %s checkpoint: %w", label, err)
	}
	if len(cp.Targets) != 1 {
		return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: invalid %s checkpoint targets", label)
	}
	return m.parkOrReturnSingleTarget(ctx, root, inv.TaskID, cp.Targets[0])
}

func resolveWaitTargetTx(tx *durable.Tx, state SubagentTreeState, target WaitTarget, maxOutputBytes int) (subagentOutcomeItem, bool, error) {
	rec, ok := state.Agents[target.AgentID]
	if !ok {
		return subagentOutcomeItem{}, false, fmt.Errorf("orchestrate: subagent %q not found", target.AgentID)
	}
	sub, err := tx.SubmissionByKey(target.AgentID, target.TurnKey)
	if err != nil {
		return subagentOutcomeItem{}, false, err
	}
	key, err := turnTarget(sub)
	if err != nil {
		return subagentOutcomeItem{}, false, err
	}
	if key != target {
		return subagentOutcomeItem{}, false, fmt.Errorf("orchestrate: subagent wait target changed for %q", target.TurnKey)
	}
	item := subagentOutcomeItem{SubagentID: target.AgentID, TaskID: target.GenerationID, Turn: target.Turn, Status: string(sub.Status), Error: sub.Error}
	if sub.Status.Terminal() {
		summary, err := durablesession.SubmissionSummaryTx(tx, sub)
		item.Summary = truncateSummary(summary, maxOutputBytes)
		return item, true, err
	}
	if rec.Cancelled {
		task, err := tx.GetTask(sub.GenerationID)
		if err != nil {
			return item, false, err
		}
		if task.CancelRequested {
			item.Status, item.Error = "canceled", task.CancelReason
			return item, true, nil
		}
	}
	return item, false, nil
}

func (m *TreeManager) inspectTool(scope callerScope) durabletool.DurableTool {
	return durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:        "inspect_subagent",
			Description: "Inspect the subagent tree or one subagent using lock-free read-only WAL snapshots.",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"id": {"type": "string", "description": "Optional subagent ID to filter by"}
				}
			}`),
		},
		OutputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"agents": {"type": "array"}
			},
			"required": ["agents"]
		}`),
		Replay:  durable.ReplaySafe,
		Version: "1/tree/inspect_subagent",
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			var args struct {
				ID string `json:"id"`
			}
			if len(inv.Arguments) > 0 {
				if err := json.Unmarshal(inv.Arguments, &args); err != nil {
					return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode inspect_subagent args: %w", err)
				}
			}
			agents, err := m.inspectSession(ctx, m.sessionForScope(scope), strings.TrimSpace(args.ID))
			if err != nil {
				return durabletool.ToolExecution{}, err
			}
			if agents == nil {
				agents = []AgentInspection{}
			}
			return jsonToolResult(struct {
				Agents []AgentInspection `json:"agents"`
			}{Agents: agents})
		},
	}
}

func (m *TreeManager) cancelTool(scope callerScope) durabletool.DurableTool {
	return durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:        "cancel_subagent",
			Description: "Cancel a subagent and its entire descendant subtree, closing active sessions and releasing write leases.",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"id": {"type": "string", "description": "Subagent ID to cancel"}
				},
				"required": ["id"]
			}`),
		},
		OutputSchema: json.RawMessage(`{
			"type": "object",
			"properties": {
				"canceled_ids": {"type": "array", "items": {"type": "string"}},
				"status": {"type": "string"}
			},
			"required": ["canceled_ids", "status"]
		}`),
		Replay:  durable.ReplaySafe,
		Version: "1/tree/cancel_subagent",
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			var args struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(inv.Arguments, &args); err != nil {
				return durabletool.ToolExecution{}, fmt.Errorf("orchestrate: decode cancel_subagent args: %w", err)
			}
			if strings.TrimSpace(args.ID) == "" {
				return durabletool.ToolExecution{}, errors.New("orchestrate: cancel_subagent requires id")
			}
			ids, err := m.cancelSubtreeOnSession(ctx, m.sessionForScope(scope), scope.agentID, strings.TrimSpace(args.ID), "canceled by cancel_subagent")
			if err != nil {
				return durabletool.ToolExecution{}, err
			}
			return jsonToolResult(struct {
				CanceledIDs []string `json:"canceled_ids"`
				Status      string   `json:"status"`
			}{
				CanceledIDs: ids,
				Status:      "canceled",
			})
		},
	}
}
