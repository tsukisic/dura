package toolruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/tui"
)

// ErrApprovalPrompterUnavailable indicates that interactive tool approval is
// required by policy, but no interactive frontend (ACP client or TUI) is attached.
var ErrApprovalPrompterUnavailable = errors.New("interactive approval required but no interactive frontend is available")

// ApprovalDecision is the normalized fail-closed answer from an ApprovalPrompter.
type ApprovalDecision string

const (
	ApprovalAllowOnce    ApprovalDecision = "allow_once"
	ApprovalAllowAlways  ApprovalDecision = "allow_always"
	ApprovalRejectOnce   ApprovalDecision = "reject_once"
	ApprovalRejectAlways ApprovalDecision = "reject_always"
	ApprovalCancelled    ApprovalDecision = "cancelled"
)

// ApprovalRequest describes one tool call awaiting human approval.
type ApprovalRequest struct {
	SessionID        string
	ToolCallID       string
	ToolName         string
	OriginalToolName string
	RawInput         json.RawMessage
	Summary          string
	DisallowRemember bool
	RememberLabel    string
}

// ApprovalPrompter prompts an interactive user (ACP client or TUI) for tool approval.
type ApprovalPrompter interface {
	RequestApproval(ctx context.Context, req ApprovalRequest) (ApprovalDecision, error)
}

// ApprovalState holds the mutable per-session approval mode and remembered
// allow/reject decisions. Changing ApprovalMode or calling ClearMemory wipes
// all remembered entries so stale approvals never leak across modes.
type ApprovalState struct {
	mu           sync.Mutex
	mode         policy.ApprovalMode
	approvedKeys map[string]bool
	rejectedKeys map[string]bool
}

// NewApprovalState creates an ApprovalState initialized to mode (empty defaults to auto).
func NewApprovalState(mode policy.ApprovalMode) (*ApprovalState, error) {
	if mode == "" {
		mode = policy.ApprovalAuto
	}
	parsed, err := policy.ParseApprovalMode(string(mode))
	if err != nil {
		return nil, err
	}
	return &ApprovalState{
		mode:         parsed,
		approvedKeys: make(map[string]bool),
		rejectedKeys: make(map[string]bool),
	}, nil
}

// Mode returns the current ApprovalMode.
func (s *ApprovalState) Mode() policy.ApprovalMode {
	if s == nil {
		return policy.ApprovalAuto
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mode
}

// SetMode updates the approval mode and clears all remembered decisions when
// the mode changes.
func (s *ApprovalState) SetMode(mode policy.ApprovalMode) error {
	if s == nil {
		return errors.New("toolruntime: nil approval state")
	}
	parsed, err := policy.ParseApprovalMode(string(mode))
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mode == parsed {
		return nil
	}
	s.mode = parsed
	s.approvedKeys = make(map[string]bool)
	s.rejectedKeys = make(map[string]bool)
	return nil
}

// ClearMemory forgets all remembered allow/reject decisions (e.g. on sandbox
// mode switch or project switch).
func (s *ApprovalState) ClearMemory() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.approvedKeys = make(map[string]bool)
	s.rejectedKeys = make(map[string]bool)
}

// Lookup reports any remembered decision for key.
func (s *ApprovalState) Lookup(key string) (approved, rejected bool) {
	if s == nil || key == "" {
		return false, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.approvedKeys[key], s.rejectedKeys[key]
}

// Remember stores an always-allow or always-reject decision for key.
func (s *ApprovalState) Remember(key string, approved bool) {
	if s == nil || key == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if approved {
		s.approvedKeys[key] = true
		delete(s.rejectedKeys, key)
		return
	}
	s.rejectedKeys[key] = true
	delete(s.approvedKeys, key)
}

// ApprovalMiddlewareConfig configures the shared PreToolUse approval gate.
type ApprovalMiddlewareConfig struct {
	Base        durablesession.HookMiddleware
	State       *ApprovalState
	Prompter    ApprovalPrompter
	SandboxMode func() policy.SandboxMode
	LookupTool  func(name string) agent.Tool
	SessionID   string
}

// ApprovalMiddleware composes shell hooks (highest priority) with unified
// human-in-the-loop tool approval for both ACP and TUI sessions.
type ApprovalMiddleware struct {
	base              durablesession.HookMiddleware
	state             *ApprovalState
	prompter          ApprovalPrompter
	sandboxMode       func() policy.SandboxMode
	lookupTool        func(name string) agent.Tool
	sessionID         string
	invalidChildScope bool
}

var (
	_ durablesession.HookMiddleware            = (*ApprovalMiddleware)(nil)
	_ durablesession.PreToolFailPolicyProvider = (*ApprovalMiddleware)(nil)
)

// NewApprovalMiddleware builds a shared ApprovalMiddleware.
func NewApprovalMiddleware(cfg ApprovalMiddlewareConfig) *ApprovalMiddleware {
	return &ApprovalMiddleware{
		base:        cfg.Base,
		state:       cfg.State,
		prompter:    cfg.Prompter,
		sandboxMode: cfg.SandboxMode,
		lookupTool:  cfg.LookupTool,
		sessionID:   cfg.SessionID,
	}
}

// PreToolFailPolicy keeps the approval gate fail-closed on middleware error.
func (m *ApprovalMiddleware) PreToolFailPolicy() durablesession.FailPolicy {
	return durablesession.FailClosed
}

// WithChildScope shares the approval state and prompter, but binds policy
// evaluation and tool resolution to the child conversation.
func (m *ApprovalMiddleware) WithChildScope(childConversationID, childSandbox string, lookup func(string) agent.Tool) durablesession.HookMiddleware {
	if m == nil {
		return nil
	}
	mode, err := policy.ParseSandboxMode(childSandbox)
	cp := *m
	cp.sessionID = childConversationID
	cp.lookupTool = lookup
	cp.invalidChildScope = err != nil || childConversationID == ""
	cp.sandboxMode = func() policy.SandboxMode { return mode }
	return &cp
}

func (m *ApprovalMiddleware) SessionStart(ctx context.Context, ev durablesession.SessionStartEvent) (durablesession.SessionStartResult, error) {
	if m.base == nil {
		return durablesession.SessionStartResult{}, nil
	}
	return m.base.SessionStart(ctx, ev)
}

func (m *ApprovalMiddleware) BeforePrompt(ctx context.Context, ev durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
	if m.base == nil {
		return durablesession.BeforePromptResult{}, nil
	}
	return m.base.BeforePrompt(ctx, ev)
}

func (m *ApprovalMiddleware) PostToolUse(ctx context.Context, ev durablesession.PostToolUseEvent) (durablesession.PostToolUseResult, error) {
	if m.base == nil {
		return durablesession.PostToolUseResult{}, nil
	}
	return m.base.PostToolUse(ctx, ev)
}

func (m *ApprovalMiddleware) TurnEnd(ctx context.Context, ev durablesession.TurnEndEvent) error {
	if m.base == nil {
		return nil
	}
	return m.base.TurnEnd(ctx, ev)
}

func (m *ApprovalMiddleware) SubagentStop(ctx context.Context, ev durablesession.SubagentStopEvent) error {
	if m.base == nil {
		return nil
	}
	return m.base.SubagentStop(ctx, ev)
}

// PreToolUse evaluates shell hooks first, validates arguments, resolves
// deferred MCP targets, evaluates the 3-tier approval truth table, checks
// session memory, and prompts the user when required.
func (m *ApprovalMiddleware) PreToolUse(ctx context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
	if m.invalidChildScope {
		return durablesession.PreToolUseResult{Decision: durablesession.PreToolDeny, Reason: "invalid child approval scope"}, nil
	}
	allow := durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}
	effectiveArgs := ev.Arguments
	if m.base != nil {
		res, err := m.base.PreToolUse(ctx, ev)
		// A shell hook that denies, parks, or errors outranks user approval.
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

	approvalMode := policy.ApprovalAuto
	if m.state != nil {
		approvalMode = m.state.Mode()
	}
	if approvalMode == policy.ApprovalAuto {
		return allow, nil
	}

	if policy.IsReadOnlyBuiltinTool(ev.ToolName) {
		return allow, nil
	}

	deny := func(reason string) (durablesession.PreToolUseResult, error) {
		return durablesession.PreToolUseResult{Decision: durablesession.PreToolDeny, Reason: reason}, nil
	}

	// Validate JSON and tool schema before resolving targets or prompting so
	// malformed calls never surface a misleading permission dialog.
	if !json.Valid(effectiveArgs) {
		return deny("invalid tool arguments: expected valid JSON")
	}
	if ev.ValidateArguments != nil {
		if err := ev.ValidateArguments(effectiveArgs); err != nil {
			return deny("invalid tool arguments: " + err.Error())
		}
	}

	started := time.Now()
	var (
		targetToolName = ev.ToolName
		isMCPTool      = false
		isReadOnlyMCP  = false
	)
	var tool agent.Tool
	if m.lookupTool != nil {
		tool = m.lookupTool(ev.ToolName)
	}

	if ev.ToolName == mcpclient.DeferredToolCallName {
		isMCPTool = true
		resolver, ok := tool.(mcpclient.DeferredTargetResolver)
		if !ok {
			trace.Observe(ctx, "approval", "unresolved_target", started)
			return deny("mcp_tool_call: deferred target resolver is unavailable")
		}
		fullName, ro, resolved := resolver.ResolveDeferredTarget(effectiveArgs)
		if !resolved {
			trace.Observe(ctx, "approval", "unresolved_target", started)
			return deny("mcp_tool_call: cannot resolve deferred MCP target for approval")
		}
		targetToolName = fullName
		isReadOnlyMCP = ro
	} else if tool != nil {
		if mcpclient.IsReadOnlyTool(tool) {
			isReadOnlyMCP = true
		}
		if _, ok := tool.(mcpclient.RemoteToolInfo); ok {
			isMCPTool = true
		}
	}

	sandboxMode := policy.SandboxWorkspaceWrite
	if m.sandboxMode != nil {
		sandboxMode = m.sandboxMode()
	}
	if !policy.RequiresApproval(approvalMode, sandboxMode, targetToolName, isMCPTool, isReadOnlyMCP) {
		return allow, nil
	}

	memoryKey, rememberLabel, rememberable := deriveApprovalMemoryKey(targetToolName, isMCPTool, effectiveArgs, ev.CWD)
	if memoryKey != "" {
		memoryKey = string(sandboxMode) + ":" + memoryKey
	}
	if rememberable && memoryKey != "" && m.state != nil {
		approved, rejected := m.state.Lookup(memoryKey)
		if approved {
			trace.Observe(ctx, "approval", "remembered_allow", started)
			return allow, nil
		}
		if rejected {
			trace.Observe(ctx, "approval", "remembered_reject", started)
			return deny("tool call rejected by user")
		}
	}

	if m.prompter == nil {
		trace.Observe(ctx, "approval", "client_unavailable", started)
		return deny(ErrApprovalPrompterUnavailable.Error())
	}

	sessionID := m.sessionID
	if sessionID == "" {
		sessionID = ev.SessionID
	}
	decision, err := m.prompter.RequestApproval(ctx, ApprovalRequest{
		SessionID:        sessionID,
		ToolCallID:       ev.ToolCallID,
		ToolName:         targetToolName,
		OriginalToolName: ev.ToolName,
		RawInput:         effectiveArgs,
		Summary:          buildApprovalSummary(targetToolName, ev.ToolName, effectiveArgs),
		DisallowRemember: !rememberable,
		RememberLabel:    rememberLabel,
	})
	if err != nil {
		if errors.Is(err, ErrApprovalPrompterUnavailable) {
			trace.Observe(ctx, "approval", "client_unavailable", started)
			return deny(err.Error())
		}
		trace.Observe(ctx, "approval", "error", started)
		return deny("tool call approval failed: " + err.Error())
	}

	trace.Observe(ctx, "approval", string(decision), started)
	switch decision {
	case ApprovalAllowOnce:
		return allow, nil
	case ApprovalAllowAlways:
		if rememberable && memoryKey != "" && m.state != nil {
			m.state.Remember(memoryKey, true)
		}
		return allow, nil
	case ApprovalRejectAlways:
		if rememberable && memoryKey != "" && m.state != nil {
			m.state.Remember(memoryKey, false)
		}
		return deny("tool call rejected by user")
	default:
		return deny("tool call rejected by user")
	}
}

// deriveApprovalMemoryKey determines the session memory key and label for a
// gated tool call.
//   - bash: never rememberable (single-use only).
//   - MCP tools (including resolved mcp_tool_call): "mcp:<fullName>".
//   - edit: "file:<toolName>:<cleanParentDir>" when path resolves cleanly.
//   - subagent control tools: "subagent:<toolName>".
//   - unknown tools / unresolvable paths: not rememberable.
func deriveApprovalMemoryKey(targetToolName string, isMCP bool, args json.RawMessage, cwd string) (key, label string, rememberable bool) {
	if isMCP {
		if targetToolName == "" || targetToolName == mcpclient.DeferredToolCallName {
			return "", "", false
		}
		k := "mcp:" + targetToolName
		return k, k, true
	}
	if policy.IsShellTool(targetToolName) {
		return "", "", false
	}
	if policy.IsWorkspaceWriteTool(targetToolName) {
		parentDir, ok := resolveTargetParentDir(args, cwd)
		if !ok {
			return "", "", false
		}
		return fmt.Sprintf("file:%s:%s", targetToolName, parentDir), fmt.Sprintf("%s in %s", targetToolName, parentDir), true
	}
	if policy.IsSubagentControlTool(targetToolName) {
		k := "subagent:" + targetToolName
		return k, k, true
	}
	return "", "", false
}

func resolveTargetParentDir(args json.RawMessage, cwd string) (string, bool) {
	var parsed struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal(args, &parsed); err != nil {
		return "", false
	}
	rawPath := parsed.Path
	if rawPath == "" {
		return "", false
	}
	// Mirror codingtools.ResolvePath checks without trimming meaningful filename
	// whitespace so empty-after-@, unexpandable ~, or relative paths with no CWD
	// remain non-rememberable instead of resolving to an inaccurate directory.
	normalized := strings.TrimPrefix(rawPath, "@")
	if normalized == "" {
		return "", false
	}
	normalized = strings.Map(func(r rune) rune {
		if r == '\u00a0' || r >= '\u2000' && r <= '\u200a' || r == '\u202f' || r == '\u205f' || r == '\u3000' {
			return ' '
		}
		return r
	}, normalized)
	isTilde := normalized == "~" || strings.HasPrefix(normalized, "~"+string(filepath.Separator))
	if isTilde {
		if _, err := os.UserHomeDir(); err != nil {
			return "", false
		}
	}
	if !isTilde && !filepath.IsAbs(normalized) && strings.TrimSpace(cwd) == "" {
		return "", false
	}
	resolved := codingtools.ResolvePath(cwd, rawPath)
	abs, err := filepath.Abs(resolved)
	if err != nil {
		return "", false
	}
	parent := filepath.Dir(filepath.Clean(abs))
	if parent == "" || parent == "." {
		return "", false
	}
	return parent, true
}

func buildApprovalSummary(toolName, originalToolName string, args json.RawMessage) string {
	var fields map[string]any
	if err := json.Unmarshal(args, &fields); err != nil || len(fields) == 0 {
		return ""
	}
	var raw string
	switch {
	case policy.IsShellTool(toolName):
		raw, _ = fields["command"].(string)
	case policy.IsWorkspaceWriteTool(toolName):
		raw, _ = fields["path"].(string)
	case policy.IsSubagentControlTool(toolName):
		id, _ := fields["id"].(string)
		role, _ := fields["role"].(string)
		if id != "" && role != "" {
			raw = fmt.Sprintf("%s (%s)", id, role)
		} else if id != "" {
			raw = id
		} else {
			raw = role
		}
	default:
		if originalToolName == mcpclient.DeferredToolCallName {
			if inner, ok := fields["arguments"]; ok && inner != nil {
				if encoded, err := json.Marshal(inner); err == nil {
					raw = string(encoded)
				}
			}
		}
		if raw == "" {
			raw = string(bytes.TrimSpace(args))
		}
	}
	return truncateOneLine(raw, 120)
}

func truncateOneLine(s string, maxRunes int) string {
	s = strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(s, "\r", " "), "\n", " "))
	if s == "" || maxRunes <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	runes := []rune(s)
	return string(runes[:maxRunes]) + "..."
}

type tuiApprovalPrompter struct {
	ui *tui.UI
}

// NewTUIApprovalPrompter adapts a live tui.UI select dialog into an ApprovalPrompter.
func NewTUIApprovalPrompter(ui *tui.UI) ApprovalPrompter {
	if ui == nil {
		return nil
	}
	return &tuiApprovalPrompter{ui: ui}
}

func (p *tuiApprovalPrompter) RequestApproval(ctx context.Context, req ApprovalRequest) (ApprovalDecision, error) {
	if p == nil || p.ui == nil {
		return ApprovalCancelled, ErrApprovalPrompterUnavailable
	}
	if err := ctx.Err(); err != nil {
		return ApprovalCancelled, err
	}
	const (
		optAllowOnce  = "Allow once"
		optRejectOnce = "Reject once"
	)
	optAllowAlways := "Always allow"
	optRejectAlways := "Always reject"
	if label := strings.TrimSpace(req.RememberLabel); label != "" {
		optAllowAlways = "Always allow (" + label + ")"
		optRejectAlways = "Always reject (" + label + ")"
	}
	var opts []string
	if req.DisallowRemember {
		opts = []string{optAllowOnce, optRejectOnce}
	} else {
		opts = []string{optAllowOnce, optAllowAlways, optRejectOnce, optRejectAlways}
	}
	title := "Approve tool: " + req.ToolName
	if s := strings.TrimSpace(req.Summary); s != "" {
		title += " — " + s
	}
	call, err := p.ui.Submit(ctx, tui.UIRequest{
		Method:  tui.UISelect,
		Title:   title,
		Options: opts,
	})
	if err != nil {
		return ApprovalCancelled, err
	}
	resp := call.Wait()
	if resp.Cancelled || resp.Value == nil {
		if err := ctx.Err(); err != nil {
			return ApprovalCancelled, err
		}
		return ApprovalCancelled, nil
	}
	switch *resp.Value {
	case optAllowOnce:
		return ApprovalAllowOnce, nil
	case optAllowAlways:
		if req.DisallowRemember {
			return ApprovalAllowOnce, nil
		}
		return ApprovalAllowAlways, nil
	case optRejectOnce:
		return ApprovalRejectOnce, nil
	case optRejectAlways:
		if req.DisallowRemember {
			return ApprovalRejectOnce, nil
		}
		return ApprovalRejectAlways, nil
	default:
		return ApprovalCancelled, nil
	}
}
