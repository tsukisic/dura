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

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/trace"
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

type normalizedOutput struct {
	additionalContext string
	decision          string
	reason            string
	updatedInput      json.RawMessage
}

// normalizeCommandOutput collapses the three wire-alias layers
// (hookSpecificOutput > camelCase > snake_case) with strict conflict precedence.
func normalizeCommandOutput(e commandOutputEnvelope) normalizedOutput {
	firstNonEmpty := func(candidates ...string) string {
		for _, c := range candidates {
			if s := strings.TrimSpace(c); s != "" {
				return s
			}
		}
		return ""
	}
	firstRaw := func(candidates ...json.RawMessage) json.RawMessage {
		for _, raw := range candidates {
			if trimmed := bytes.TrimSpace(raw); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
				return bytes.Clone(trimmed)
			}
		}
		return nil
	}
	var spec hookSpecificOutput
	if e.HookSpecificOutput != nil {
		spec = *e.HookSpecificOutput
	}
	return normalizedOutput{
		additionalContext: firstNonEmpty(spec.AdditionalContext, e.AdditionalContext, e.AdditionalCtxSnake),
		decision:          strings.ToLower(firstNonEmpty(spec.PermissionDecision, spec.Decision, e.Decision)),
		reason:            firstNonEmpty(spec.PermissionDecisionReason, spec.Reason, e.Reason),
		updatedInput:      firstRaw(spec.UpdatedInput, e.UpdatedInput, e.UpdatedInputSnake),
	}
}

type facetSpec struct {
	phase            string
	wireEventName    string
	defaultTimeoutMS int
	filterByTool     bool
	selectHooks      func(*Config) []CommandHookConfig
}

var (
	facetSessionStart = facetSpec{
		phase: "SessionStart", wireEventName: "SessionStart", defaultTimeoutMS: defaultHookTimeoutMS,
		selectHooks: func(c *Config) []CommandHookConfig { return c.SessionStart },
	}
	facetBeforePrompt = facetSpec{
		phase: "BeforePrompt", wireEventName: "UserPromptSubmit", defaultTimeoutMS: defaultHookTimeoutMS,
		selectHooks: func(c *Config) []CommandHookConfig { return c.BeforePrompt },
	}
	facetPreToolUse = facetSpec{
		phase: "PreToolUse", wireEventName: "PreToolUse", defaultTimeoutMS: defaultHookTimeoutMS, filterByTool: true,
		selectHooks: func(c *Config) []CommandHookConfig { return c.PreToolUse },
	}
	facetPostToolUse = facetSpec{
		phase: "PostToolUse", wireEventName: "PostToolUse", defaultTimeoutMS: defaultHookTimeoutMS, filterByTool: true,
		selectHooks: func(c *Config) []CommandHookConfig { return c.PostToolUse },
	}
	facetTurnEnd = facetSpec{
		phase: "TurnEnd", wireEventName: "TurnEnd", defaultTimeoutMS: defaultNotifyTimeoutMS,
		selectHooks: func(c *Config) []CommandHookConfig { return c.TurnEnd },
	}
	facetSubagentStop = facetSpec{
		phase: "SubagentStop", wireEventName: "SubagentStop", defaultTimeoutMS: defaultNotifyTimeoutMS,
		selectHooks: func(c *Config) []CommandHookConfig { return c.SubagentStop },
	}
)

func (a *CommandAdapter) basePayload(spec facetSpec, sessionID, eventID, eventCWD, traceID string) map[string]any {
	return map[string]any{
		"hook_event_name": spec.wireEventName,
		"session_id":      sessionID,
		"event_id":        eventID,
		"cwd":             a.resolveCWD(eventCWD),
		"trace_id":        traceID,
	}
}

func (a *CommandAdapter) runFacetLoop(
	ctx context.Context,
	spec facetSpec,
	eventCWD, traceID, toolName, toolCallID string,
	filterAliasesFn func() []string,
	payloadFn func() map[string]any,
	onOutput func(CommandHookConfig, normalizedOutput, error) (stop bool, err error),
) error {
	for _, h := range spec.selectHooks(&a.cfg) {
		var filterAliases []string
		if spec.filterByTool && filterAliasesFn != nil {
			filterAliases = filterAliasesFn()
		}
		if h.Disabled || (spec.filterByTool && !matchesAnyToolFilter(h.Tools, toolName, filterAliases)) {
			continue
		}
		out, err := a.execCommand(ctx, spec.phase, h, eventCWD, traceID, toolName, toolCallID, payloadFn(), spec.defaultTimeoutMS)
		if onOutput == nil {
			continue
		}
		stop, stopErr := onOutput(h, out, err)
		if stop || stopErr != nil {
			return stopErr
		}
	}
	return nil
}

func (a *CommandAdapter) runContextFacet(
	ctx context.Context,
	spec facetSpec,
	eventCWD, traceID, toolName, toolCallID string,
	filterAliases []string,
	payload map[string]any,
) (string, error) {
	var contexts []string
	var aliasesFn func() []string
	if len(filterAliases) > 0 {
		aliasesFn = func() []string { return filterAliases }
	}
	err := a.runFacetLoop(ctx, spec, eventCWD, traceID, toolName, toolCallID, aliasesFn, func() map[string]any { return payload },
		func(_ CommandHookConfig, out normalizedOutput, err error) (bool, error) {
			if err != nil {
				if ctx.Err() != nil {
					return true, ctx.Err()
				}
				// Fail-open; execCommand already logged hook_degraded.
				return false, nil
			}
			if out.additionalContext != "" {
				contexts = append(contexts, out.additionalContext)
			}
			return false, nil
		})
	if err != nil {
		return "", err
	}
	return strings.Join(contexts, "\n\n"), nil
}

func (a *CommandAdapter) SessionStart(ctx context.Context, ev durablesession.SessionStartEvent) (durablesession.SessionStartResult, error) {
	payload := a.basePayload(facetSessionStart, ev.SessionID, ev.EventID, ev.CWD, ev.TraceID)
	text, err := a.runContextFacet(ctx, facetSessionStart, ev.CWD, ev.TraceID, "", "", nil, payload)
	return durablesession.SessionStartResult{AdditionalContext: text}, err
}

func (a *CommandAdapter) BeforePrompt(ctx context.Context, ev durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
	payload := a.basePayload(facetBeforePrompt, ev.SessionID, ev.EventID, ev.CWD, ev.TraceID)
	payload["entry_id"] = ev.EventID
	payload["prompt"] = ev.Prompt
	text, err := a.runContextFacet(ctx, facetBeforePrompt, ev.CWD, ev.TraceID, "", "", nil, payload)
	return durablesession.BeforePromptResult{AdditionalContext: text}, err
}

func (a *CommandAdapter) PreToolUse(ctx context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
	currentArgs := bytes.Clone(ev.Arguments)
	var updated json.RawMessage
	result := durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}
	aliasesFn := func() []string {
		if ev.ResolveToolAliases != nil {
			return ev.ResolveToolAliases(currentArgs)
		}
		if len(updated) == 0 && len(ev.ToolAliases) > 0 {
			return ev.ToolAliases
		}
		return deferredCallTargetAliases(ev.ToolName, currentArgs)
	}
	err := a.runFacetLoop(ctx, facetPreToolUse, ev.CWD, ev.TraceID, ev.ToolName, ev.ToolCallID, aliasesFn, func() map[string]any {
		payload := a.basePayload(facetPreToolUse, ev.SessionID, ev.EventID, ev.CWD, ev.TraceID)
		payload["tool_use_id"] = ev.EventID
		payload["tool_call_id"] = ev.ToolCallID
		payload["tool_name"] = ev.ToolName
		payload["tool_input"] = rawOrNull(currentArgs)
		payload["args_summary"] = ev.ArgsSummary
		payload["files"] = ev.Files
		return payload
	}, func(h CommandHookConfig, out normalizedOutput, err error) (bool, error) {
		if err != nil {
			if ctx.Err() != nil {
				result = durablesession.PreToolUseResult{}
				return true, ctx.Err()
			}
			if h.EffectiveFailPolicy() == durablesession.FailClosed {
				result = durablesession.PreToolUseResult{FailPolicy: durablesession.FailClosed}
				return true, err
			}
			return false, nil
		}
		if out.decision == "deny" || out.decision == "block" {
			result = durablesession.PreToolUseResult{
				Decision: durablesession.PreToolDeny,
				Reason:   out.reason,
			}
			return true, nil
		}
		if len(out.updatedInput) > 0 {
			currentArgs = out.updatedInput
			updated = out.updatedInput
		}
		return false, nil
	})
	if err != nil || result.Decision == durablesession.PreToolDeny {
		return result, err
	}
	result.UpdatedInput = updated
	return result, nil
}

func (a *CommandAdapter) PostToolUse(ctx context.Context, ev durablesession.PostToolUseEvent) (durablesession.PostToolUseResult, error) {
	payload := a.basePayload(facetPostToolUse, ev.SessionID, ev.EventID, ev.CWD, ev.TraceID)
	payload["tool_use_id"] = ev.ToolUseID
	payload["tool_call_id"] = ev.ToolCallID
	payload["tool_name"] = ev.ToolName
	payload["tool_input"] = rawOrNull(ev.Arguments)
	payload["tool_response"] = rawOrNull(ev.ToolResponse)
	payload["is_error"] = ev.IsError
	payload["error"] = ev.Error
	payload["files"] = ev.Files
	payload["args_summary"] = ev.ArgsSummary
	aliases := ev.ToolAliases
	if len(aliases) == 0 {
		aliases = deferredCallTargetAliases(ev.ToolName, ev.Arguments)
	}
	text, err := a.runContextFacet(ctx, facetPostToolUse, ev.CWD, ev.TraceID, ev.ToolName, ev.ToolCallID, aliases, payload)
	return durablesession.PostToolUseResult{AdditionalContext: text}, err
}

func (a *CommandAdapter) TurnEnd(ctx context.Context, ev durablesession.TurnEndEvent) error {
	payload := a.basePayload(facetTurnEnd, ev.SessionID, ev.EventID, ev.CWD, ev.TraceID)
	if ev.AgentID != "" {
		payload["agent_id"] = ev.AgentID
	}
	payload["generation_id"] = ev.GenerationID
	payload["status"] = ev.Status
	payload["error"] = ev.Error
	return a.runFacetLoop(ctx, facetTurnEnd, ev.CWD, ev.TraceID, "", "", nil, func() map[string]any { return payload }, nil)
}

func (a *CommandAdapter) SubagentStop(ctx context.Context, ev durablesession.SubagentStopEvent) error {
	payload := a.basePayload(facetSubagentStop, ev.SessionID, ev.EventID, ev.CWD, ev.TraceID)
	payload["subagent_id"] = ev.SubagentID
	payload["parent_agent_id"] = ev.ParentAgentID
	payload["turn"] = ev.Turn
	payload["status"] = ev.Status
	payload["summary"] = ev.Summary
	payload["error"] = ev.Error
	return a.runFacetLoop(ctx, facetSubagentStop, ev.CWD, ev.TraceID, "", "", nil, func() map[string]any { return payload }, nil)
}

func (a *CommandAdapter) resolveCWD(eventCWD string) string {
	if strings.TrimSpace(eventCWD) != "" {
		return eventCWD
	}
	return a.cwd
}

func (a *CommandAdapter) recordDegraded(ctx context.Context, phase, traceID, toolName, toolCallID string, policy durablesession.FailPolicy, durMS int64, exitCode *int, errKind string) {
	if a.trace == nil {
		return
	}
	trace.RecordEvent(ctx, a.trace, trace.Event{
		Kind:        string(durablesession.HookTraceDegraded),
		Phase:       phase,
		TraceID:     traceID,
		AgentID:     agent.IdentityFromContext(ctx).AgentID,
		ToolName:    toolName,
		ToolCallID:  toolCallID,
		Disposition: string(policy),
		Status:      "error",
		ExitCode:    exitCode,
		DurationMS:  durMS,
		ErrorKind:   errKind,
	})
}

func (a *CommandAdapter) execCommand(
	ctx context.Context,
	phase string,
	hook CommandHookConfig,
	eventCWD, traceID, toolName, toolCallID string,
	payload map[string]any,
	defaultTimeoutMS int,
) (normalizedOutput, error) {
	inputBytes, err := json.Marshal(payload)
	if err != nil {
		return normalizedOutput{}, fmt.Errorf("marshal hook stdin: %w", err)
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
			if msg := strings.TrimSpace(stderr.String()); msg != "" {
				runErr = fmt.Errorf("hook %q exited %d: %s", hookLabel(hook), code, msg)
			}
		}
		if ctx.Err() == nil {
			a.recordDegraded(ctx, phase, traceID, toolName, toolCallID, hook.EffectiveFailPolicy(), dur, exitCode, errKind)
		}
		return normalizedOutput{}, runErr
	}

	rawOut := bytes.TrimSpace(stdout.Bytes())
	if len(rawOut) == 0 {
		return normalizedOutput{}, nil
	}
	var env commandOutputEnvelope
	if err := json.Unmarshal(rawOut, &env); err != nil {
		a.recordDegraded(ctx, phase, traceID, toolName, toolCallID, hook.EffectiveFailPolicy(), dur, nil, "invalid_json")
		return normalizedOutput{}, fmt.Errorf("hook %q returned invalid JSON: %w", hookLabel(hook), err)
	}
	return normalizeCommandOutput(env), nil
}

func hookLabel(h CommandHookConfig) string {
	if strings.TrimSpace(h.Name) != "" {
		return h.Name
	}
	return h.Command
}

func matchesAnyToolFilter(filters []string, toolName string, aliases []string) bool {
	if matchesToolFilter(filters, toolName) {
		return true
	}
	for _, alias := range aliases {
		if alias != "" && matchesToolFilter(filters, alias) {
			return true
		}
	}
	return false
}

// deferredCallTargetAliases extracts candidate target tool names when a
// deferred MCP call arrives via mcp_tool_call so existing PreToolUse/PostToolUse
// hooks scoped to <server>__<tool> or <tool> still match after a server crosses
// the deferred proxy threshold.
func deferredCallTargetAliases(toolName string, args json.RawMessage) []string {
	if !strings.EqualFold(strings.TrimSpace(toolName), "mcp_tool_call") {
		return nil
	}
	var call struct {
		Server string `json:"server"`
		Tool   string `json:"tool"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(args), &call); err != nil {
		return nil
	}
	server := strings.TrimSpace(call.Server)
	tool := strings.TrimSpace(call.Tool)
	if tool == "" {
		return nil
	}
	var out []string
	out = append(out, tool)
	if server != "" && !strings.HasPrefix(tool, server+"__") {
		out = append(out, server+"__"+tool)
	}
	return out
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
