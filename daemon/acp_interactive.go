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

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/toolruntime"
)

// Approval modes exposed as the ACP "approval" config option.
const (
	approvalModeAuto     = string(policy.ApprovalAuto)
	approvalModeExternal = string(policy.ApprovalExternal)
	approvalModeAsk      = string(policy.ApprovalAsk)
)

// acpInteractionState holds the per-session interactive ACP state: the shared
// approval state (mode + remembered decisions) and the bridge of the connection
// currently driving a turn.
type acpInteractionState struct {
	sessionID string
	store     *Store
	approval  *toolruntime.ApprovalState

	mu           sync.Mutex
	activeBridge acp.ClientBridge
}

func newACPInteractionState(sessionID, mode string, store *Store) (*acpInteractionState, error) {
	if strings.TrimSpace(mode) == "" {
		mode = approvalModeAuto
	}
	parsed, err := policy.ParseApprovalMode(mode)
	if err != nil {
		return nil, fmt.Errorf("daemon: unsupported saved approval mode %q", mode)
	}
	approval, err := toolruntime.NewApprovalState(parsed)
	if err != nil {
		return nil, err
	}
	return &acpInteractionState{
		sessionID: sessionID,
		store:     store,
		approval:  approval,
	}, nil
}

func (s *acpInteractionState) initMode(mode policy.ApprovalMode) error {
	if s == nil || s.approval == nil {
		return nil
	}
	if mode == "" {
		mode = policy.ApprovalAuto
	}
	return s.approval.SetMode(mode)
}

func (s *acpInteractionState) mode() string {
	if s == nil || s.approval == nil {
		return approvalModeAuto
	}
	return string(s.approval.Mode())
}

// setApprovalMode switches between "auto", "external", and "ask", persists the
// new mode in daemon.db, and forgets remembered decisions so a new mode never
// inherits stale approvals.
func (s *acpInteractionState) setApprovalMode(ctx context.Context, mode string) error {
	parsed, err := policy.ParseApprovalMode(mode)
	if err != nil {
		return fmt.Errorf("daemon: unsupported approval mode %q", mode)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.approval.Mode() == parsed {
		return nil
	}
	if s.store == nil {
		return errors.New("daemon: no approval mode store")
	}
	if err := s.store.SetApprovalMode(ctx, s.sessionID, string(parsed)); err != nil {
		return fmt.Errorf("persist approval mode: %w", err)
	}
	return s.approval.SetMode(parsed)
}

func (s *acpInteractionState) clearMemory() {
	if s == nil || s.approval == nil {
		return
	}
	s.approval.ClearMemory()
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

// acpApprovalPrompter adapts an attached ACP ClientBridge to the shared
// toolruntime.ApprovalPrompter interface.
type acpApprovalPrompter struct {
	state *acpInteractionState
}

func (p acpApprovalPrompter) RequestApproval(ctx context.Context, req toolruntime.ApprovalRequest) (toolruntime.ApprovalDecision, error) {
	if p.state == nil {
		return toolruntime.ApprovalCancelled, fmt.Errorf("%w: no ACP client is attached", toolruntime.ErrApprovalPrompterUnavailable)
	}
	bridge := p.state.bridge()
	if bridge == nil {
		return toolruntime.ApprovalCancelled, fmt.Errorf("%w: no ACP client is attached", toolruntime.ErrApprovalPrompterUnavailable)
	}
	decision, err := bridge.RequestPermission(ctx, acp.PermissionRequest{
		SessionID:        p.state.sessionID,
		ToolCallID:       req.ToolCallID,
		ToolName:         req.ToolName,
		RawInput:         req.RawInput,
		DisallowRemember: req.DisallowRemember,
		RememberLabel:    req.RememberLabel,
	})
	if err != nil {
		return toolruntime.ApprovalCancelled, err
	}
	switch decision {
	case acp.PermissionAllowOnce:
		return toolruntime.ApprovalAllowOnce, nil
	case acp.PermissionAllowAlways:
		return toolruntime.ApprovalAllowAlways, nil
	case acp.PermissionRejectOnce:
		return toolruntime.ApprovalRejectOnce, nil
	case acp.PermissionRejectAlways:
		return toolruntime.ApprovalRejectAlways, nil
	default:
		return toolruntime.ApprovalCancelled, nil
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
