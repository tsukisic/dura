package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/toolruntime"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/trace"
)

// Approval modes exposed as the ACP "approval" config option.
const (
	approvalModeAuto = "auto"
	approvalModeAsk  = "ask"
)

// readOnlyToolNames are the tools that never need interactive approval: they
// cannot mutate the workspace or execute commands.
var readOnlyToolNames = []string{
	"read",
	"grep",
	"find",
	"ls",
	mcpclient.DeferredToolSearchName,
	toolruntime.UpdatePlanToolName,
	toolruntime.AskUserToolName,
}

func isReadOnlyToolName(name string) bool {
	return slices.Contains(readOnlyToolNames, name)
}

// acpInteractionState holds the per-session interactive ACP state: the approval
// mode, the user's remembered per-tool decisions, and the bridge of the
// connection currently driving a turn.
type acpInteractionState struct {
	sessionID string
	store     *Store

	mu            sync.Mutex
	approvalMode  string
	approvedTools map[string]bool
	rejectedTools map[string]bool
	activeBridge  acp.ClientBridge
}

func newACPInteractionState(sessionID, mode string, store *Store) (*acpInteractionState, error) {
	if mode == "" {
		mode = approvalModeAuto
	}
	if mode != approvalModeAuto && mode != approvalModeAsk {
		return nil, fmt.Errorf("daemon: unsupported saved approval mode %q", mode)
	}
	return &acpInteractionState{
		sessionID:     sessionID,
		approvalMode:  mode,
		store:         store,
		approvedTools: make(map[string]bool),
		rejectedTools: make(map[string]bool),
	}, nil
}

func (s *acpInteractionState) mode() string {
	if s == nil {
		return approvalModeAuto
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.approvalMode
}

// setApprovalMode switches between "auto" and "ask" and forgets remembered
// decisions so a new mode never inherits an old blanket approval.
func (s *acpInteractionState) setApprovalMode(ctx context.Context, mode string) error {
	trimmed := strings.ToLower(strings.TrimSpace(mode))
	if trimmed != approvalModeAuto && trimmed != approvalModeAsk {
		return fmt.Errorf("daemon: unsupported approval mode %q", mode)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.approvalMode == trimmed {
		return nil
	}
	if s.store == nil {
		return errors.New("daemon: no approval mode store")
	}
	if err := s.store.SetApprovalMode(ctx, s.sessionID, trimmed); err != nil {
		return fmt.Errorf("persist approval mode: %w", err)
	}
	s.approvalMode = trimmed
	s.approvedTools = make(map[string]bool)
	s.rejectedTools = make(map[string]bool)
	return nil
}

func (s *acpInteractionState) isAskMode() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.approvalMode == approvalModeAsk
}

func (s *acpInteractionState) bindBridge(bridge acp.ClientBridge) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.activeBridge = bridge
}

func (s *acpInteractionState) bridge() acp.ClientBridge {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.activeBridge
}

// toolMemory reports the remembered always-allow / always-reject decision.
func (s *acpInteractionState) toolMemory(toolName string) (approved, rejected bool) {
	if s == nil {
		return false, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.approvedTools[toolName], s.rejectedTools[toolName]
}

func (s *acpInteractionState) rememberTool(toolName string, approved bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if approved {
		s.approvedTools[toolName] = true
		delete(s.rejectedTools, toolName)
		return
	}
	s.rejectedTools[toolName] = true
	delete(s.approvedTools, toolName)
}

// sessionHookMiddleware wraps the configured shell hooks with interactive tool
// approval. Shell hooks keep priority: only an explicit allow reaches the user.
type sessionHookMiddleware struct {
	base         durablesession.HookMiddleware
	state        *acpInteractionState
	readOnlyTool func(string) bool
}

var _ durablesession.HookMiddleware = (*sessionHookMiddleware)(nil)
var _ durablesession.PreToolFailPolicyProvider = (*sessionHookMiddleware)(nil)

// PreToolFailPolicy keeps a broken gate closed: an approval that cannot be
// evaluated must never let a mutating tool through.
func (m *sessionHookMiddleware) PreToolFailPolicy() durablesession.FailPolicy {
	return durablesession.FailClosed
}

func (m *sessionHookMiddleware) SessionStart(ctx context.Context, ev durablesession.SessionStartEvent) (durablesession.SessionStartResult, error) {
	if m.base == nil {
		return durablesession.SessionStartResult{}, nil
	}
	return m.base.SessionStart(ctx, ev)
}

func (m *sessionHookMiddleware) BeforePrompt(ctx context.Context, ev durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
	if m.base == nil {
		return durablesession.BeforePromptResult{}, nil
	}
	return m.base.BeforePrompt(ctx, ev)
}

func (m *sessionHookMiddleware) PostToolUse(ctx context.Context, ev durablesession.PostToolUseEvent) (durablesession.PostToolUseResult, error) {
	if m.base == nil {
		return durablesession.PostToolUseResult{}, nil
	}
	return m.base.PostToolUse(ctx, ev)
}

func (m *sessionHookMiddleware) TurnEnd(ctx context.Context, ev durablesession.TurnEndEvent) error {
	if m.base == nil {
		return nil
	}
	return m.base.TurnEnd(ctx, ev)
}

func (m *sessionHookMiddleware) SubagentStop(ctx context.Context, ev durablesession.SubagentStopEvent) error {
	if m.base == nil {
		return nil
	}
	return m.base.SubagentStop(ctx, ev)
}

// PreToolUse gates a tool call on the user's approval when the session runs in
// "ask" mode. Anything that is not a recognized approval is denied.
func (m *sessionHookMiddleware) PreToolUse(ctx context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
	allow := durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}
	effectiveArgs := ev.Arguments
	if m.base != nil {
		res, err := m.base.PreToolUse(ctx, ev)
		// A shell hook that denies, parks or errors outranks user approval.
		if err != nil || (res.Decision != "" && res.Decision != durablesession.PreToolAllow) || res.Sleep != nil {
			return res, err
		}
		allow = res
		if allow.Decision == "" {
			allow.Decision = durablesession.PreToolAllow
		}
		if updated := bytes.TrimSpace(res.UpdatedInput); len(updated) > 0 && !bytes.Equal(updated, []byte("null")) {
			effectiveArgs = updated
		}
	}
	if !m.state.isAskMode() {
		return allow, nil
	}
	deny := func(reason string) (durablesession.PreToolUseResult, error) {
		return durablesession.PreToolUseResult{Decision: durablesession.PreToolDeny, Reason: reason}, nil
	}
	if isReadOnlyToolName(ev.ToolName) {
		return allow, nil
	}
	if m.readOnlyTool != nil && m.readOnlyTool(ev.ToolName) {
		return allow, nil
	}
	if !json.Valid(effectiveArgs) {
		return deny("invalid tool arguments: expected valid JSON")
	}
	if ev.ValidateArguments != nil {
		if err := ev.ValidateArguments(effectiveArgs); err != nil {
			return deny("invalid tool arguments: " + err.Error())
		}
	}
	started := time.Now()
	approved, rejected := m.state.toolMemory(ev.ToolName)
	if approved {
		trace.Observe(ctx, "approval", "remembered_allow", started)
		return allow, nil
	}
	if rejected {
		trace.Observe(ctx, "approval", "remembered_reject", started)
		return deny("tool call rejected by user")
	}
	bridge := m.state.bridge()
	if bridge == nil {
		trace.Observe(ctx, "approval", "client_unavailable", started)
		return deny("interactive approval required but no ACP client is attached")
	}
	decision, err := bridge.RequestPermission(ctx, acp.PermissionRequest{
		SessionID:  m.state.sessionID,
		ToolCallID: ev.ToolCallID,
		ToolName:   ev.ToolName,
		RawInput:   effectiveArgs,
	})
	if err != nil {
		trace.Observe(ctx, "approval", "error", started)
		return deny("tool call approval failed: " + err.Error())
	}
	trace.Observe(ctx, "approval", string(decision), started)
	switch decision {
	case acp.PermissionAllowOnce:
		return allow, nil
	case acp.PermissionAllowAlways:
		m.state.rememberTool(ev.ToolName, true)
		return allow, nil
	case acp.PermissionRejectAlways:
		m.state.rememberTool(ev.ToolName, false)
		return deny("tool call rejected by user")
	default:
		return deny("tool call rejected by user")
	}
}

const updatePlanParameters = `{
  "type": "object",
  "properties": {
    "entries": {
      "type": "array",
      "description": "Ordered plan steps; an empty list clears the plan.",
      "items": {
        "type": "object",
        "properties": {
          "content": {"type": "string", "description": "One-line step description"},
          "priority": {"type": "string", "enum": ["high", "medium", "low"], "description": "Step priority (default: medium)"},
          "status": {"type": "string", "enum": ["pending", "in_progress", "completed"], "description": "Step status"}
        },
        "required": ["content", "status"],
        "additionalProperties": false
      }
    },
    "clear": {"type": "boolean", "description": "Remove the current plan"}
  },
  "additionalProperties": false
}`

// validPlanPriorities are the accepted plan priorities.
var validPlanPriorities = []string{"high", "medium", "low"}

// validPlanStatuses are the accepted plan step statuses.
var validPlanStatuses = []string{"pending", "in_progress", "completed"}

type planEntryArg struct {
	Content  string `json:"content"`
	Priority string `json:"priority"`
	Status   string `json:"status"`
}

type updatePlanArgs struct {
	Entries []planEntryArg `json:"entries"`
	Clear   bool           `json:"clear"`
}

// updatePlanTool reports the plan the session is following so hosts can render
// it as a plan update instead of plain chat text.
type updatePlanTool struct{}

func (updatePlanTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        toolruntime.UpdatePlanToolName,
		Description: "Report the current task plan. Call it whenever the plan changes; send an empty list or clear=true to remove it.",
		Parameters:  json.RawMessage(updatePlanParameters),
	}
}

// ReplaySafe keeps a repeated plan report harmless after an interrupted attempt.
func (updatePlanTool) ReplaySafe() bool { return true }

func (updatePlanTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var in updatePlanArgs
	decoder := json.NewDecoder(bytes.NewReader(args))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&in); err != nil {
		return nil, fmt.Errorf("update_plan: invalid arguments: %w", err)
	}
	if in.Clear || len(in.Entries) == 0 {
		return codingtools.NewPlanToolResult("Plan cleared.", codingtools.PlanPreview{Clear: true}), nil
	}
	entries := make([]codingtools.PlanEntry, 0, len(in.Entries))
	var summary strings.Builder
	summary.WriteString("Plan updated:")
	for i, raw := range in.Entries {
		content := strings.TrimSpace(raw.Content)
		if content == "" {
			return nil, fmt.Errorf("update_plan: entries[%d].content is required", i)
		}
		priority := strings.ToLower(strings.TrimSpace(raw.Priority))
		if priority == "" {
			priority = "medium"
		}
		if !slices.Contains(validPlanPriorities, priority) {
			return nil, fmt.Errorf("update_plan: entries[%d].priority %q must be one of high, medium, low", i, raw.Priority)
		}
		status := strings.ToLower(strings.TrimSpace(raw.Status))
		if !slices.Contains(validPlanStatuses, status) {
			return nil, fmt.Errorf("update_plan: entries[%d].status %q must be one of pending, in_progress, completed", i, raw.Status)
		}
		entries = append(entries, codingtools.PlanEntry{Content: content, Priority: priority, Status: status})
		fmt.Fprintf(&summary, "\n- [%s] %s (%s)", status, content, priority)
	}
	return codingtools.NewPlanToolResult(summary.String(), codingtools.PlanPreview{Entries: entries}), nil
}

const askUserParameters = `{
  "type": "object",
  "properties": {
    "message": {"type": "string", "description": "Question shown to the user"},
    "requestedSchema": {
      "type": "object",
      "description": "JSON schema of the flat form to render: object type with scalar properties."
    }
  },
  "required": ["message", "requestedSchema"],
  "additionalProperties": false
}`

type askUserArgs struct {
	Message         string         `json:"message"`
	RequestedSchema map[string]any `json:"requestedSchema"`
}

// askUserTool asks the attached ACP client to render a form and returns the
// answer to the model.
type askUserTool struct {
	state *acpInteractionState
}

func newAskUserTool(state *acpInteractionState) askUserTool {
	return askUserTool{state: state}
}

func (askUserTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        toolruntime.AskUserToolName,
		Description: "Ask the user a question with a small form. Use it when a decision or missing detail blocks progress.",
		Parameters:  json.RawMessage(askUserParameters),
	}
}

func (t askUserTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var in askUserArgs
	decoder := json.NewDecoder(bytes.NewReader(args))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&in); err != nil {
		return nil, fmt.Errorf("ask_user: invalid arguments: %w", err)
	}
	message := strings.TrimSpace(in.Message)
	if message == "" {
		return nil, errors.New("ask_user: message is required")
	}
	if err := acp.ValidateElicitationSchema(in.RequestedSchema); err != nil {
		return nil, fmt.Errorf("ask_user: %w", err)
	}
	bridge := t.state.bridge()
	if bridge == nil {
		return nil, errors.New("ask_user: no ACP client is attached")
	}
	result, err := bridge.CreateElicitation(ctx, acp.ElicitationRequest{
		SessionID:       t.state.sessionID,
		ToolCallID:      agent.IdentityFromContext(ctx).ToolCallID,
		Message:         message,
		RequestedSchema: in.RequestedSchema,
	})
	if err != nil {
		return nil, fmt.Errorf("ask_user: %w", err)
	}
	payload := map[string]any{"action": result.Action}
	if len(result.Content) > 0 {
		payload["content"] = result.Content
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("ask_user: encode answer: %w", err)
	}
	return []agent.Block{{Type: "text", Text: string(encoded)}}, nil
}
