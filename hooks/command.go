package hooks

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/trace"
)

const (
	defaultHookTimeoutMS   = 4000
	defaultNotifyTimeoutMS = 2000
	maxCommandOutputBytes  = 256 << 10
)

// CommandAdapter translates Dura's 5-facet HookMiddleware calls into standard
// JSON stdin/stdout external process executions.
type CommandAdapter struct {
	cfg   Config
	cwd   string
	trace *trace.Recorder
}

var _ durablesession.HookMiddleware = (*CommandAdapter)(nil)

// AdapterOption configures optional CommandAdapter behavior.
type AdapterOption func(*CommandAdapter)

// WithCWD sets the fallback working directory for executed hook commands.
func WithCWD(cwd string) AdapterOption {
	return func(a *CommandAdapter) { a.cwd = cwd }
}

// WithTrace attaches a whitelist-only execution trace recorder to the adapter.
func WithTrace(rec *trace.Recorder) AdapterOption {
	return func(a *CommandAdapter) { a.trace = rec }
}

// NewCommandAdapter constructs a validated CommandAdapter for the given Config.
func NewCommandAdapter(cfg Config, opts ...AdapterOption) (*CommandAdapter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	a := &CommandAdapter{cfg: cfg.Clone()}
	for _, opt := range opts {
		if opt != nil {
			opt(a)
		}
	}
	return a, nil
}

type hookSpecificOutput struct {
	HookEventName            string          `json:"hookEventName,omitempty"`
	AdditionalContext        string          `json:"additionalContext,omitempty"`
	Decision                 string          `json:"decision,omitempty"`
	PermissionDecision       string          `json:"permissionDecision,omitempty"`
	Reason                   string          `json:"reason,omitempty"`
	PermissionDecisionReason string          `json:"permissionDecisionReason,omitempty"`
	UpdatedInput             json.RawMessage `json:"updatedInput,omitempty"`
}

type commandOutputEnvelope struct {
	HookSpecificOutput *hookSpecificOutput `json:"hookSpecificOutput,omitempty"`
	AdditionalContext  string              `json:"additionalContext,omitempty"`
	AdditionalCtxSnake string              `json:"additional_context,omitempty"`
	Decision           string              `json:"decision,omitempty"`
	Reason             string              `json:"reason,omitempty"`
	UpdatedInput       json.RawMessage     `json:"updatedInput,omitempty"`
	UpdatedInputSnake  json.RawMessage     `json:"updated_input,omitempty"`
}

func (e commandOutputEnvelope) additionalContext() string {
	if e.HookSpecificOutput != nil && strings.TrimSpace(e.HookSpecificOutput.AdditionalContext) != "" {
		return strings.TrimSpace(e.HookSpecificOutput.AdditionalContext)
	}
	if strings.TrimSpace(e.AdditionalContext) != "" {
		return strings.TrimSpace(e.AdditionalContext)
	}
	return strings.TrimSpace(e.AdditionalCtxSnake)
}

func (e commandOutputEnvelope) decision() string {
	candidates := []string{e.Decision}
	if e.HookSpecificOutput != nil {
		candidates = append([]string{e.HookSpecificOutput.PermissionDecision, e.HookSpecificOutput.Decision}, candidates...)
	}
	for _, c := range candidates {
		if s := strings.ToLower(strings.TrimSpace(c)); s != "" {
			return s
		}
	}
	return ""
}

func (e commandOutputEnvelope) reason() string {
	candidates := []string{e.Reason}
	if e.HookSpecificOutput != nil {
		candidates = append([]string{e.HookSpecificOutput.PermissionDecisionReason, e.HookSpecificOutput.Reason}, candidates...)
	}
	for _, c := range candidates {
		if s := strings.TrimSpace(c); s != "" {
			return s
		}
	}
	return ""
}

func (e commandOutputEnvelope) updatedInput() json.RawMessage {
	candidates := []json.RawMessage{e.UpdatedInput, e.UpdatedInputSnake}
	if e.HookSpecificOutput != nil {
		candidates = append([]json.RawMessage{e.HookSpecificOutput.UpdatedInput}, candidates...)
	}
	for _, raw := range candidates {
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
			return bytes.Clone(trimmed)
		}
	}
	return nil
}

func (a *CommandAdapter) SessionStart(ctx context.Context, ev durablesession.SessionStartEvent) (durablesession.SessionStartResult, error) {
	payload := map[string]any{
		"hook_event_name": "SessionStart",
		"session_id":      ev.SessionID,
		"event_id":        ev.EventID,
		"cwd":             a.resolveCWD(ev.CWD),
		"trace_id":        ev.TraceID,
	}
	var contexts []string
	for _, h := range a.cfg.SessionStart {
		if h.Disabled {
			continue
		}
		env, err := a.execCommand(ctx, "SessionStart", h, ev.CWD, ev.TraceID, "", "", payload, defaultHookTimeoutMS)
		if err != nil {
			if ctx.Err() != nil {
				return durablesession.SessionStartResult{}, ctx.Err()
			}
			// SessionStart is fail-open; execCommand already logged hook_degraded.
			continue
		}
		if text := env.additionalContext(); text != "" {
			contexts = append(contexts, text)
		}
	}
	return durablesession.SessionStartResult{AdditionalContext: strings.Join(contexts, "\n\n")}, nil
}

func (a *CommandAdapter) BeforePrompt(ctx context.Context, ev durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
	payload := map[string]any{
		"hook_event_name": "UserPromptSubmit",
		"session_id":      ev.SessionID,
		"event_id":        ev.EventID,
		"entry_id":        ev.EventID,
		"cwd":             a.resolveCWD(ev.CWD),
		"prompt":          ev.Prompt,
		"trace_id":        ev.TraceID,
	}
	var contexts []string
	for _, h := range a.cfg.BeforePrompt {
		if h.Disabled {
			continue
		}
		env, err := a.execCommand(ctx, "BeforePrompt", h, ev.CWD, ev.TraceID, "", "", payload, defaultHookTimeoutMS)
		if err != nil {
			if ctx.Err() != nil {
				return durablesession.BeforePromptResult{}, ctx.Err()
			}
			continue
		}
		if text := env.additionalContext(); text != "" {
			contexts = append(contexts, text)
		}
	}
	return durablesession.BeforePromptResult{AdditionalContext: strings.Join(contexts, "\n\n")}, nil
}

func (a *CommandAdapter) PreToolUse(ctx context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
	currentArgs := bytes.Clone(ev.Arguments)
	var updated json.RawMessage
	for _, h := range a.cfg.PreToolUse {
		if h.Disabled || !matchesToolFilter(h.Tools, ev.ToolName) {
			continue
		}
		payload := map[string]any{
			"hook_event_name": "PreToolUse",
			"session_id":      ev.SessionID,
			"event_id":        ev.EventID,
			"tool_use_id":     ev.EventID,
			"tool_call_id":    ev.ToolCallID,
			"cwd":             a.resolveCWD(ev.CWD),
			"tool_name":       ev.ToolName,
			"tool_input":      rawOrNull(currentArgs),
			"args_summary":    ev.ArgsSummary,
			"files":           ev.Files,
			"trace_id":        ev.TraceID,
		}
		env, err := a.execCommand(ctx, "PreToolUse", h, ev.CWD, ev.TraceID, ev.ToolName, ev.ToolCallID, payload, defaultHookTimeoutMS)
		if err != nil {
			if ctx.Err() != nil {
				return durablesession.PreToolUseResult{}, ctx.Err()
			}
			if h.EffectiveFailPolicy() == durablesession.FailClosed {
				return durablesession.PreToolUseResult{FailPolicy: durablesession.FailClosed}, err
			}
			continue
		}
		switch env.decision() {
		case "deny", "block":
			return durablesession.PreToolUseResult{
				Decision: durablesession.PreToolDeny,
				Reason:   env.reason(),
			}, nil
		}
		if nextArgs := env.updatedInput(); len(nextArgs) > 0 {
			currentArgs = nextArgs
			updated = nextArgs
		}
	}
	return durablesession.PreToolUseResult{
		Decision:     durablesession.PreToolAllow,
		UpdatedInput: updated,
	}, nil
}

func (a *CommandAdapter) PostToolUse(ctx context.Context, ev durablesession.PostToolUseEvent) (durablesession.PostToolUseResult, error) {
	payload := map[string]any{
		"hook_event_name": "PostToolUse",
		"session_id":      ev.SessionID,
		"event_id":        ev.EventID,
		"tool_use_id":     ev.ToolUseID,
		"tool_call_id":    ev.ToolCallID,
		"cwd":             a.resolveCWD(ev.CWD),
		"tool_name":       ev.ToolName,
		"tool_input":      rawOrNull(ev.Arguments),
		"tool_response":   rawOrNull(ev.ToolResponse),
		"is_error":        ev.IsError,
		"error":           ev.Error,
		"files":           ev.Files,
		"args_summary":    ev.ArgsSummary,
		"trace_id":        ev.TraceID,
	}
	var contexts []string
	for _, h := range a.cfg.PostToolUse {
		if h.Disabled || !matchesToolFilter(h.Tools, ev.ToolName) {
			continue
		}
		env, err := a.execCommand(ctx, "PostToolUse", h, ev.CWD, ev.TraceID, ev.ToolName, ev.ToolCallID, payload, defaultHookTimeoutMS)
		if err != nil {
			if ctx.Err() != nil {
				return durablesession.PostToolUseResult{}, ctx.Err()
			}
			continue
		}
		if text := env.additionalContext(); text != "" {
			contexts = append(contexts, text)
		}
	}
	return durablesession.PostToolUseResult{AdditionalContext: strings.Join(contexts, "\n\n")}, nil
}

func (a *CommandAdapter) TurnEnd(ctx context.Context, ev durablesession.TurnEndEvent) error {
	payload := map[string]any{
		"hook_event_name": "TurnEnd",
		"session_id":      ev.SessionID,
		"event_id":        ev.EventID,
		"generation_id":   ev.GenerationID,
		"status":          ev.Status,
		"error":           ev.Error,
		"cwd":             a.resolveCWD(ev.CWD),
		"trace_id":        ev.TraceID,
	}
	for _, h := range a.cfg.TurnEnd {
		if h.Disabled {
			continue
		}
		_, _ = a.execCommand(ctx, "TurnEnd", h, ev.CWD, ev.TraceID, "", "", payload, defaultNotifyTimeoutMS)
	}
	return nil
}

func (a *CommandAdapter) SubagentStop(ctx context.Context, ev durablesession.SubagentStopEvent) error {
	payload := map[string]any{
		"hook_event_name": "SubagentStop",
		"session_id":      ev.SessionID,
		"event_id":        ev.EventID,
		"subagent_id":     ev.SubagentID,
		"parent_agent_id": ev.ParentAgentID,
		"turn":            ev.Turn,
		"status":          ev.Status,
		"summary":         ev.Summary,
		"error":           ev.Error,
		"cwd":             a.resolveCWD(ev.CWD),
		"trace_id":        ev.TraceID,
	}
	for _, h := range a.cfg.SubagentStop {
		if h.Disabled {
			continue
		}
		_, _ = a.execCommand(ctx, "SubagentStop", h, ev.CWD, ev.TraceID, "", "", payload, defaultNotifyTimeoutMS)
	}
	return nil
}

func (a *CommandAdapter) resolveCWD(eventCWD string) string {
	if strings.TrimSpace(eventCWD) != "" {
		return eventCWD
	}
	return a.cwd
}

func (a *CommandAdapter) execCommand(
	ctx context.Context,
	phase string,
	hook CommandHookConfig,
	eventCWD, traceID, toolName, toolCallID string,
	payload map[string]any,
	defaultTimeoutMS int,
) (commandOutputEnvelope, error) {
	inputBytes, err := json.Marshal(payload)
	if err != nil {
		return commandOutputEnvelope{}, fmt.Errorf("marshal hook stdin: %w", err)
	}
	timeoutMS := hook.TimeoutMS
	if timeoutMS <= 0 {
		timeoutMS = defaultTimeoutMS
	}
	cmdCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMS)*time.Millisecond)
	defer cancel()

	cmd := exec.CommandContext(cmdCtx, hook.Command, hook.Args...)
	cmd.WaitDelay = 500 * time.Millisecond
	if dir := strings.TrimSpace(hook.CWD); dir != "" {
		cmd.Dir = dir
	} else if dir := a.resolveCWD(eventCWD); dir != "" {
		cmd.Dir = dir
	}
	if len(hook.Env) > 0 {
		cmd.Env = mergeEnv(os.Environ(), hook.Env)
	}
	cmd.Stdin = bytes.NewReader(inputBytes)
	var stdout, stderr limitedBuffer
	stdout.limit = maxCommandOutputBytes
	stderr.limit = maxCommandOutputBytes
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	started := time.Now()
	runErr := cmd.Run()
	dur := time.Since(started).Milliseconds()

	if runErr != nil {
		errKind := "exec_error"
		var exitCode *int
		var ee *exec.ExitError
		if errors.Is(cmdCtx.Err(), context.DeadlineExceeded) {
			errKind = "timeout"
			runErr = fmt.Errorf("hook %q timed out after %dms: %w", hookLabel(hook), timeoutMS, context.DeadlineExceeded)
		} else if errors.As(runErr, &ee) {
			code := ee.ExitCode()
			exitCode = &code
			errKind = "exit_error"
			msg := strings.TrimSpace(stderr.String())
			if msg != "" {
				runErr = fmt.Errorf("hook %q exited %d: %s", hookLabel(hook), code, msg)
			}
		}
		if a.trace != nil && ctx.Err() == nil {
			_ = a.trace.Record(trace.Event{
				Kind:        "hook_degraded",
				Phase:       phase,
				TraceID:     traceID,
				ToolName:    toolName,
				ToolCallID:  toolCallID,
				Disposition: string(hook.EffectiveFailPolicy()),
				Status:      "error",
				ExitCode:    exitCode,
				DurationMS:  dur,
				ErrorKind:   errKind,
			})
		}
		return commandOutputEnvelope{}, runErr
	}

	rawOut := bytes.TrimSpace(stdout.Bytes())
	if len(rawOut) == 0 {
		return commandOutputEnvelope{}, nil
	}
	var env commandOutputEnvelope
	if err := json.Unmarshal(rawOut, &env); err != nil {
		if a.trace != nil {
			_ = a.trace.Record(trace.Event{
				Kind:        "hook_degraded",
				Phase:       phase,
				TraceID:     traceID,
				ToolName:    toolName,
				ToolCallID:  toolCallID,
				Disposition: string(hook.EffectiveFailPolicy()),
				Status:      "error",
				DurationMS:  dur,
				ErrorKind:   "invalid_json",
			})
		}
		return commandOutputEnvelope{}, fmt.Errorf("hook %q returned invalid JSON: %w", hookLabel(hook), err)
	}
	return env, nil
}

func hookLabel(h CommandHookConfig) string {
	if strings.TrimSpace(h.Name) != "" {
		return h.Name
	}
	return h.Command
}

func matchesToolFilter(filters []string, toolName string) bool {
	if len(filters) == 0 {
		return true
	}
	for _, f := range filters {
		f = strings.TrimSpace(f)
		if f == "*" || strings.EqualFold(f, toolName) {
			return true
		}
	}
	return false
}

func rawOrNull(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return json.RawMessage("null")
	}
	return trimmed
}

func mergeEnv(base []string, overrides map[string]string) []string {
	merged := make(map[string]string, len(base)+len(overrides))
	for _, entry := range base {
		if k, v, ok := strings.Cut(entry, "="); ok {
			merged[k] = v
		}
	}
	for k, v := range overrides {
		merged[k] = v
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+merged[k])
	}
	return out
}

type limitedBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if b.limit <= 0 {
		return len(p), nil
	}
	remain := b.limit - b.buf.Len()
	if remain > 0 {
		if len(p) > remain {
			_, _ = b.buf.Write(p[:remain])
		} else {
			_, _ = b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *limitedBuffer) Bytes() []byte  { return b.buf.Bytes() }
func (b *limitedBuffer) String() string { return b.buf.String() }
