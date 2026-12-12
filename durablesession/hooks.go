package durablesession

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

// FailPolicy controls how hook execution errors or timeouts are handled.
type FailPolicy string

const (
	FailOpen   FailPolicy = "open"
	FailClosed FailPolicy = "closed"
)

// PreToolDecision is the admission decision returned by a PreToolUse hook.
type PreToolDecision string

const (
	PreToolAllow PreToolDecision = "allow"
	PreToolDeny  PreToolDecision = "deny"
)

// HookTraceKind identifies hook trace event kinds persisted to trace logs.
type HookTraceKind string

const (
	HookTraceRun           HookTraceKind = "hook_run"
	HookTraceDegraded      HookTraceKind = "hook_degraded"
	HookTraceDeny          HookTraceKind = "hook_deny"
	HookTraceNotifyDropped HookTraceKind = "hook_notify_dropped"
)

// HookDisposition identifies hook execution dispositions persisted to trace logs.
type HookDisposition string

const (
	HookDispositionNoop          HookDisposition = "noop"
	HookDispositionInjected      HookDisposition = "injected"
	HookDispositionAllow         HookDisposition = "allow"
	HookDispositionOverwrite     HookDisposition = "overwrite"
	HookDispositionDeny          HookDisposition = "deny"
	HookDispositionFailClosed    HookDisposition = "fail_closed"
	HookDispositionSchemaInvalid HookDisposition = "schema_invalid"
	HookDispositionNotified      HookDisposition = "notified"
	HookDispositionDropped       HookDisposition = "dropped"
	HookDispositionSleep         HookDisposition = "sleep"
)

const (
	defaultNotifyHookTimeout = 3 * time.Second
	notifyQueueCapacity      = 64
	notifyCloseDrainTimeout  = 500 * time.Millisecond
)

type notifyJob struct {
	phase         string
	status        string
	traceID       string
	agentID       string
	parentAgentID string
	traceRec      *trace.Recorder
	run           func(ctx context.Context) error
}

type notifyDispatcher struct {
	mu      sync.Mutex
	closed  bool
	started bool
	ch      chan notifyJob
	stopCh  chan struct{}
	done    chan struct{}
	cancel  context.CancelFunc
}

func recordNotifyTrace(rec *trace.Recorder, ev trace.Event) {
	if rec == nil {
		return
	}
	if ev.AgentID == "" {
		ev.AgentID = "root"
	}
	_ = rec.Record(ev)
}

func recordNotifyDropped(job notifyJob, errKind string) {
	recordNotifyTrace(job.traceRec, trace.Event{
		Kind:          string(HookTraceNotifyDropped),
		Phase:         job.phase,
		TraceID:       job.traceID,
		AgentID:       job.agentID,
		ParentAgentID: job.parentAgentID,
		Disposition:   string(HookDispositionDropped),
		Status:        job.status,
		ErrorKind:     errKind,
	})
}

func (d *notifyDispatcher) enqueue(job notifyJob) bool {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		recordNotifyDropped(job, "session_closed")
		return false
	}
	if !d.started {
		d.ch = make(chan notifyJob, notifyQueueCapacity)
		d.stopCh = make(chan struct{})
		d.done = make(chan struct{})
		baseCtx, cancel := context.WithCancel(context.Background())
		d.cancel = cancel
		d.started = true
		go d.loop(baseCtx)
	}
	ch := d.ch
	select {
	case ch <- job:
		d.mu.Unlock()
		return true
	default:
		d.mu.Unlock()
		recordNotifyDropped(job, "queue_full")
		return false
	}
}

func (d *notifyDispatcher) loop(baseCtx context.Context) {
	defer close(d.done)
	for {
		select {
		case job := <-d.ch:
			d.execJob(baseCtx, job)
		case <-d.stopCh:
			for {
				if baseCtx.Err() != nil {
					return
				}
				select {
				case job := <-d.ch:
					d.execJob(baseCtx, job)
				default:
					return
				}
			}
		}
	}
}

func (d *notifyDispatcher) execJob(baseCtx context.Context, job notifyJob) {
	ctx, cancel := context.WithTimeout(baseCtx, defaultNotifyHookTimeout)
	defer cancel()
	started := time.Now()
	err := job.run(ctx)
	dur := time.Since(started).Milliseconds()
	if err != nil {
		recordNotifyTrace(job.traceRec, trace.Event{
			Kind:          string(HookTraceDegraded),
			Phase:         job.phase,
			TraceID:       job.traceID,
			AgentID:       job.agentID,
			ParentAgentID: job.parentAgentID,
			Disposition:   string(FailOpen),
			Status:        job.status,
			DurationMS:    dur,
			ErrorKind:     classifyHookError(err),
		})
		return
	}
	recordNotifyTrace(job.traceRec, trace.Event{
		Kind:          string(HookTraceRun),
		Phase:         job.phase,
		TraceID:       job.traceID,
		AgentID:       job.agentID,
		ParentAgentID: job.parentAgentID,
		Disposition:   string(HookDispositionNotified),
		Status:        job.status,
		DurationMS:    dur,
	})
}

func (d *notifyDispatcher) close(drainTimeout time.Duration) {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.closed = true
	if !d.started {
		d.mu.Unlock()
		return
	}
	close(d.stopCh)
	cancel := d.cancel
	done := d.done
	d.mu.Unlock()

	if drainTimeout <= 0 {
		cancel()
		return
	}
	timer := time.NewTimer(drainTimeout)
	defer timer.Stop()
	select {
	case <-done:
		cancel()
	case <-timer.C:
		// Bounded drain elapsed: cancel remaining/in-flight notifications and
		// return promptly even if a custom hook ignores ctx.
		cancel()
	}
}

// SessionStartEvent is passed to HookMiddleware.SessionStart before the first user prompt.
type SessionStartEvent struct {
	SessionID string `json:"session_id"`
	EventID   string `json:"event_id"`
	CWD       string `json:"cwd,omitempty"`
	TraceID   string `json:"trace_id,omitempty"`
}

// SessionStartResult carries persistent session-level context injected into all subsequent system prompts.
type SessionStartResult struct {
	AdditionalContext string `json:"additionalContext,omitempty"`
}

// BeforePromptEvent is passed to HookMiddleware.BeforePrompt for each new real user entry.
type BeforePromptEvent struct {
	SessionID string `json:"session_id"`
	EventID   string `json:"event_id"`
	Prompt    string `json:"prompt"`
	CWD       string `json:"cwd,omitempty"`
	TraceID   string `json:"trace_id,omitempty"`
}

// BeforePromptResult carries per-prompt context persisted into requestState.PromptContext.
type BeforePromptResult struct {
	AdditionalContext string `json:"additionalContext,omitempty"`
}

// HookTargetAliasesProvider may be implemented by proxy tools (such as
// mcp_tool_call) to resolve canonical target tool names for a specific
// invocation's arguments so PreToolUse and PostToolUse hooks scoped by tool
// name match canonical public and remote target names.
type HookTargetAliasesProvider interface {
	HookTargetAliases(args json.RawMessage) []string
}

// PreToolMemo is the durable memo a PreToolUse hook keeps across its own
// sleeps. It is stored with the tool task checkpoint and survives a restart.
type PreToolMemo map[string]json.RawMessage

// PreToolSleep parks a tool call on the beforeTool gate before any intent or
// pre-image is recorded. Signals wake the task; Until bounds the wait.
type PreToolSleep struct {
	Signals  []string      `json:"signals,omitempty"`
	Until    time.Time     `json:"until,omitempty"`
	Duration time.Duration `json:"duration,omitempty"`
	Reason   string        `json:"reason,omitempty"`
}

// PreToolUseEvent is passed to HookMiddleware.PreToolUse before recording tool intent.
type PreToolUseEvent struct {
	SessionID          string                         `json:"session_id"`
	EventID            string                         `json:"event_id"`
	ToolCallID         string                         `json:"tool_call_id"`
	ToolName           string                         `json:"tool_name"`
	ToolAliases        []string                       `json:"tool_aliases,omitempty"`
	ResolveToolAliases func(json.RawMessage) []string `json:"-"`
	Arguments          json.RawMessage                `json:"tool_input"`
	ArgsSummary        string                         `json:"args_summary,omitempty"`
	Files              []string                       `json:"files,omitempty"`
	CWD                string                         `json:"cwd,omitempty"`
	TraceID            string                         `json:"trace_id,omitempty"`
	// TaskID identifies the durable tool task evaluating this call.
	TaskID durable.TaskID `json:"task_id,omitempty"`
	// ArgsDigest is the stable digest of the arguments under evaluation.
	ArgsDigest string `json:"args_digest,omitempty"`
	// Now is the session clock at evaluation time.
	Now time.Time `json:"now,omitempty"`
	// ReadSignal reads a delivered signal of this tool task without consuming it.
	ReadSignal func(key string) (json.RawMessage, bool, error) `json:"-"`
	// Memo is the hook's durable memo from its previous evaluation, if any.
	Memo *PreToolMemo `json:"memo,omitempty"`
	// Wake is the durable wake that re-ran this evaluation, if any.
	Wake *durable.Wake `json:"wake,omitempty"`
}

// PreToolUseResult carries the PreToolUse decision and optional schema-validated argument override.
type PreToolUseResult struct {
	Decision     PreToolDecision `json:"decision,omitempty"`
	Reason       string          `json:"reason,omitempty"`
	UpdatedInput json.RawMessage `json:"updatedInput,omitempty"`
	FailPolicy   FailPolicy      `json:"failPolicy,omitempty"`
	// Sleep parks the call on the beforeTool gate: no intent and no
	// pre-image is recorded until the gate lets the call through.
	Sleep *PreToolSleep `json:"sleep,omitempty"`
}

// PostToolUseEvent is passed to HookMiddleware.PostToolUse at parent aggregation points in index order.
type PostToolUseEvent struct {
	SessionID    string          `json:"session_id"`
	EventID      string          `json:"event_id"`
	ToolUseID    string          `json:"tool_use_id"`
	ToolCallID   string          `json:"tool_call_id"`
	ToolName     string          `json:"tool_name"`
	ToolAliases  []string        `json:"tool_aliases,omitempty"`
	Arguments    json.RawMessage `json:"tool_input,omitempty"`
	ToolResponse json.RawMessage `json:"tool_response,omitempty"`
	IsError      bool            `json:"is_error"`
	Error        string          `json:"error,omitempty"`
	Files        []string        `json:"files,omitempty"`
	ArgsSummary  string          `json:"args_summary,omitempty"`
	CWD          string          `json:"cwd,omitempty"`
	TraceID      string          `json:"trace_id,omitempty"`
}

// PostToolUseResult carries optional context injected after all tool results in the round.
type PostToolUseResult struct {
	AdditionalContext string `json:"additionalContext,omitempty"`
}

// TurnEndEvent is delivered best-effort after a generation commits a terminal state.
type TurnEndEvent struct {
	AgentID      string         `json:"agent_id,omitempty"`
	SessionID    string         `json:"session_id"`
	EventID      string         `json:"event_id"`
	GenerationID durable.TaskID `json:"generation_id"`
	Status       string         `json:"status"` // "completed" | "failed" | "canceled"
	Error        string         `json:"error,omitempty"`
	CWD          string         `json:"cwd,omitempty"`
	TraceID      string         `json:"trace_id,omitempty"`
}

// SubagentStopEvent is delivered best-effort after root DB commits a subagent turn terminal backfill.
type SubagentStopEvent struct {
	SessionID     string `json:"session_id"`
	EventID       string `json:"event_id"`
	SubagentID    string `json:"subagent_id"`
	ParentAgentID string `json:"parent_agent_id,omitempty"`
	Turn          int    `json:"turn"`
	Status        string `json:"status"` // "completed" | "failed" | "canceled"
	Summary       string `json:"summary,omitempty"`
	Error         string `json:"error,omitempty"`
	CWD           string `json:"cwd,omitempty"`
	TraceID       string `json:"trace_id,omitempty"`
}

// HookMiddleware intercepts the 5 durable session lifecycle facets.
// All methods are called outside SQLite transactions and Session mutexes.
type HookMiddleware interface {
	SessionStart(ctx context.Context, ev SessionStartEvent) (SessionStartResult, error)
	BeforePrompt(ctx context.Context, ev BeforePromptEvent) (BeforePromptResult, error)
	PreToolUse(ctx context.Context, ev PreToolUseEvent) (PreToolUseResult, error)
	PostToolUse(ctx context.Context, ev PostToolUseEvent) (PostToolUseResult, error)
	TurnEnd(ctx context.Context, ev TurnEndEvent) error
	SubagentStop(ctx context.Context, ev SubagentStopEvent) error
}

// PreToolFailPolicyProvider may be implemented by a HookMiddleware to declare its default PreToolUse fail policy.
type PreToolFailPolicyProvider interface {
	PreToolFailPolicy() FailPolicy
}

// HookFuncs is a convenience HookMiddleware implementation backed by optional callbacks.
type HookFuncs struct {
	PreToolPolicy  FailPolicy
	OnSessionStart func(context.Context, SessionStartEvent) (SessionStartResult, error)
	OnBeforePrompt func(context.Context, BeforePromptEvent) (BeforePromptResult, error)
	OnPreToolUse   func(context.Context, PreToolUseEvent) (PreToolUseResult, error)
	OnPostToolUse  func(context.Context, PostToolUseEvent) (PostToolUseResult, error)
	OnTurnEnd      func(context.Context, TurnEndEvent) error
	OnSubagentStop func(context.Context, SubagentStopEvent) error
}

func (f HookFuncs) PreToolFailPolicy() FailPolicy { return f.PreToolPolicy }

func (f HookFuncs) SessionStart(ctx context.Context, ev SessionStartEvent) (SessionStartResult, error) {
	if f.OnSessionStart == nil {
		return SessionStartResult{}, nil
	}
	return f.OnSessionStart(ctx, ev)
}

func (f HookFuncs) BeforePrompt(ctx context.Context, ev BeforePromptEvent) (BeforePromptResult, error) {
	if f.OnBeforePrompt == nil {
		return BeforePromptResult{}, nil
	}
	return f.OnBeforePrompt(ctx, ev)
}

func (f HookFuncs) PreToolUse(ctx context.Context, ev PreToolUseEvent) (PreToolUseResult, error) {
	if f.OnPreToolUse == nil {
		return PreToolUseResult{Decision: PreToolAllow}, nil
	}
	return f.OnPreToolUse(ctx, ev)
}

func (f HookFuncs) PostToolUse(ctx context.Context, ev PostToolUseEvent) (PostToolUseResult, error) {
	if f.OnPostToolUse == nil {
		return PostToolUseResult{}, nil
	}
	return f.OnPostToolUse(ctx, ev)
}

func (f HookFuncs) TurnEnd(ctx context.Context, ev TurnEndEvent) error {
	if f.OnTurnEnd == nil {
		return nil
	}
	return f.OnTurnEnd(ctx, ev)
}

func (f HookFuncs) SubagentStop(ctx context.Context, ev SubagentStopEvent) error {
	if f.OnSubagentStop == nil {
		return nil
	}
	return f.OnSubagentStop(ctx, ev)
}

// preToolEval is one beforeTool gate evaluation. The caller persists the
// decision fields into the tool task checkpoint.
type preToolEval struct {
	Decision           PreToolDecision
	Reason             string
	EffectiveArguments json.RawMessage
	Sleep              *PreToolSleep
	Memo               PreToolMemo
}

// SessionID returns the stable persisted session identifier, if initialized.
func (s *Session) SessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessionID
}

// SetHooks installs or replaces the session's hook middleware.
func (s *Session) SetHooks(hooks HookMiddleware) {
	s.mu.Lock()
	s.hooks = hooks
	s.mu.Unlock()
	s.wakeGates()
}

// SetTrace installs or replaces the session's execution trace recorder.
func (s *Session) SetTrace(rec *trace.Recorder) {
	s.mu.Lock()
	s.traceRec = rec
	s.mu.Unlock()
}

func (s *Session) currentHooks() HookMiddleware {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hooks
}

func (s *Session) currentTrace() *trace.Recorder {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.traceRec
}

func (s *Session) recordHookTrace(ev trace.Event) {
	rec := s.currentTrace()
	if rec == nil {
		return
	}
	if ev.TraceID == "" {
		ev.TraceID = s.TraceID()
	}
	if ev.AgentID == "" {
		ev.AgentID = "root"
	}
	_ = rec.Record(ev)
}

func (s *Session) recordHookOutcome(phase, toolName, toolCallID string, kind HookTraceKind, disp HookDisposition, status string, durMS int64, errKind string) {
	s.recordHookTrace(trace.Event{
		Kind:        string(kind),
		Phase:       phase,
		ToolName:    toolName,
		ToolCallID:  toolCallID,
		Disposition: string(disp),
		Status:      status,
		DurationMS:  durMS,
		ErrorKind:   errKind,
	})
}

func (s *Session) runContextHook(ctx context.Context, phase, toolName, toolCallID string, call func(context.Context) (string, error)) (string, error) {
	started := time.Now()
	text, hookErr := call(ctx)
	dur := time.Since(started).Milliseconds()
	if hookErr != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		s.recordHookOutcome(phase, toolName, toolCallID, HookTraceDegraded, HookDisposition(FailOpen), "error", dur, classifyHookError(hookErr))
		return "", nil
	}
	trimmed := strings.TrimSpace(text)
	disp := HookDispositionNoop
	if trimmed != "" {
		disp = HookDispositionInjected
	}
	s.recordHookOutcome(phase, toolName, toolCallID, HookTraceRun, disp, "ok", dur, "")
	return trimmed, nil
}

func classifyHookError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "hook_error"
}

func appendPromptSection(base, extra string) string {
	extra = strings.TrimSpace(extra)
	if extra == "" {
		return base
	}
	if strings.TrimSpace(base) == "" {
		return extra
	}
	return strings.TrimRight(base, "\n") + "\n\n" + extra
}

func (s *Session) ensureSessionID(ctx context.Context) (string, bool, error) {
	var sid string
	var applied bool
	var sessionCtx string
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := s.readStateTx(tx)
		if err != nil {
			return err
		}
		changed := false
		if state.SessionID == "" {
			state.SessionID = rand.Text()
			changed = true
		}
		sid = state.SessionID
		applied = state.SessionHookApplied
		sessionCtx = state.SessionContext
		if changed {
			return s.putStateTx(tx, state)
		}
		return nil
	})
	if err != nil {
		return "", false, err
	}
	s.mu.Lock()
	s.sessionID = sid
	if applied {
		s.sessionHookApplied = true
		s.sessionContext = sessionCtx
	}
	s.mu.Unlock()
	return sid, applied, nil
}

// ensureSessionStartHook triggers SessionStart once per session before the first user
// prompt is admitted, outside SQLite transactions, persisting SessionContext atomically.
func (s *Session) ensureSessionStartHook(ctx context.Context) error {
	hooks := s.currentHooks()
	if hooks == nil {
		return nil
	}
	s.mu.Lock()
	alreadyApplied := s.sessionHookApplied
	s.mu.Unlock()
	if alreadyApplied {
		return nil
	}
	sid, applied, err := s.ensureSessionID(ctx)
	if err != nil || applied {
		return err
	}
	ev := SessionStartEvent{
		SessionID: sid,
		EventID:   sid + ":session-start",
		CWD:       s.cwd,
		TraceID:   s.TraceID(),
	}
	injected, err := s.runContextHook(ctx, "SessionStart", "", "", func(ctx context.Context) (string, error) {
		res, hookErr := hooks.SessionStart(ctx, ev)
		return res.AdditionalContext, hookErr
	})
	if err != nil {
		return err
	}
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.SessionHookApplied {
			injected = state.SessionContext
			return nil
		}
		if state.SessionID == "" {
			state.SessionID = sid
		}
		state.SessionContext = injected
		state.SessionHookApplied = true
		return tx.PutDocument(stateDocument, state)
	}); err != nil {
		return err
	}
	s.mu.Lock()
	s.sessionID = sid
	s.sessionContext = injected
	s.sessionHookApplied = true
	s.mu.Unlock()
	return nil
}

type unroutedPrompt struct {
	EntryID string
	Text    string
}

func (s *Session) unroutedUserPrompts(ctx context.Context) (sessionID string, prompts []unroutedPrompt, err error) {
	err = s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		convID := s.conversationID()
		state, err := readStateConv(tx, convID)
		if err != nil {
			return err
		}
		// QueueAll can admit several contiguous real user entries.
		var reversed []unroutedPrompt
		err = tx.WalkEntriesReverse(convID, func(record durable.EntryRecord) (bool, error) {
			e, err := decodeEntry(record)
			if err != nil {
				return false, err
			}
			if e.Type != transcript.EntryMessage || e.Message == nil || e.Message.Role != "user" ||
				state.RoutedUserEntries[e.ID] {
				return true, nil
			}
			var texts []string
			for _, block := range e.Message.Content {
				if block.Type == "text" && strings.TrimSpace(block.Text) != "" {
					texts = append(texts, block.Text)
				}
			}
			reversed = append(reversed, unroutedPrompt{
				EntryID: e.ID,
				Text:    strings.Join(texts, "\n"),
			})
			return false, nil
		})
		if err != nil || len(reversed) == 0 {
			return err
		}
		slices.Reverse(reversed)
		prompts = reversed
		if state.SessionID == "" {
			state.SessionID = rand.Text()
			if err := putStateConv(tx, convID, state); err != nil {
				return err
			}
		}
		sessionID = state.SessionID
		return nil
	})
	if err == nil && sessionID != "" {
		s.mu.Lock()
		s.sessionID = sessionID
		s.mu.Unlock()
	}
	return sessionID, prompts, err
}

func resolveHookTargetAliases(tool agent.Tool, args json.RawMessage) ([]string, func(json.RawMessage) []string) {
	if tool == nil {
		return nil, nil
	}
	provider, ok := tool.(HookTargetAliasesProvider)
	if !ok {
		return nil, nil
	}
	resolveFn := func(raw json.RawMessage) []string {
		return slices.Clone(provider.HookTargetAliases(raw))
	}
	return resolveFn(args), resolveFn
}

// preToolGateInput carries everything one beforeTool gate evaluation needs.
type preToolGateInput struct {
	EventID  string
	CallID   string
	ToolName string
	Tool     agent.Tool
	RawArgs  json.RawMessage
	Schema   *jsonschema.Resolved
	TaskID   durable.TaskID
	Memo     PreToolMemo
	Wake     *durable.Wake
}

func (s *Session) evalPreToolUse(ctx context.Context, in preToolGateInput) (preToolEval, error) {
	rawArgs := in.RawArgs
	hooks := s.currentHooks()
	if hooks == nil {
		return preToolEval{
			Decision:           PreToolAllow,
			EffectiveArguments: bytes.Clone(rawArgs),
		}, nil
	}
	sid, _, err := s.ensureSessionID(ctx)
	if err != nil {
		return preToolEval{}, err
	}
	files, summary := extractToolFeatures(rawArgs)
	aliases, resolveAliases := resolveHookTargetAliases(in.Tool, rawArgs)
	readSignal := func(key string) (json.RawMessage, bool, error) {
		state, value, err := s.rt.ReadSignal(ctx, in.TaskID, key)
		if err != nil {
			return nil, false, err
		}
		return value, state == "delivered" || state == "consumed", nil
	}
	memo := PreToolMemo(memoSnapshot(in.Memo))
	if memo == nil {
		memo = make(PreToolMemo)
	}
	started := time.Now()
	res, hookErr := hooks.PreToolUse(ctx, PreToolUseEvent{
		SessionID:          sid,
		EventID:            in.EventID,
		ToolCallID:         in.CallID,
		ToolName:           in.ToolName,
		ToolAliases:        aliases,
		ResolveToolAliases: resolveAliases,
		Arguments:          bytes.Clone(rawArgs),
		ArgsSummary:        summary,
		Files:              files,
		CWD:                s.cwd,
		TraceID:            s.TraceID(),
		TaskID:             in.TaskID,
		ArgsDigest:         toolArgsDigest(rawArgs),
		Now:                s.rt.Now(),
		ReadSignal:         readSignal,
		Memo:               &memo,
		Wake:               in.Wake,
	})
	dur := time.Since(started).Milliseconds()

	eval := preToolEval{
		Decision:           PreToolAllow,
		EffectiveArguments: bytes.Clone(rawArgs),
		Memo:               memo,
	}

	denyPreTool := func(reason string, disp HookDisposition, errKind string) {
		eval.Decision = PreToolDeny
		eval.Reason = reason
		eval.EffectiveArguments = nil
		s.recordHookOutcome("PreToolUse", in.ToolName, in.CallID, HookTraceDeny, disp, "denied", dur, errKind)
	}

	if hookErr != nil {
		if ctx.Err() != nil {
			return preToolEval{}, ctx.Err()
		}
		policy := res.FailPolicy
		if policy == "" {
			if p, ok := hooks.(PreToolFailPolicyProvider); ok {
				policy = p.PreToolFailPolicy()
			}
		}
		if policy == "" {
			policy = FailOpen
		}
		errKind := classifyHookError(hookErr)
		s.recordHookOutcome("PreToolUse", in.ToolName, in.CallID, HookTraceDegraded, HookDisposition(policy), "error", dur, errKind)
		if policy == FailClosed {
			denyPreTool(fmt.Sprintf("PreToolUse hook failed (fail-closed): %v", hookErr), HookDispositionFailClosed, errKind)
		}
	} else if res.Decision == PreToolDeny {
		reason := strings.TrimSpace(res.Reason)
		if reason == "" {
			reason = "tool call denied by PreToolUse hook"
		}
		denyPreTool(reason, HookDispositionDeny, "")
	} else if res.Sleep != nil {
		eval.Sleep = res.Sleep
		s.recordHookOutcome("PreToolUse", in.ToolName, in.CallID, HookTraceRun, HookDispositionSleep, "sleep", dur, "")
	} else {
		disp := HookDispositionAllow
		if trimmed := bytes.TrimSpace(res.UpdatedInput); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
			var compacted bytes.Buffer
			if err := json.Compact(&compacted, trimmed); err != nil {
				denyPreTool(fmt.Sprintf("PreToolUse updatedInput is invalid JSON: %v", err), HookDispositionSchemaInvalid, "invalid_json")
			} else if err := validateToolJSON(in.Schema, compacted.Bytes()); err != nil {
				denyPreTool(fmt.Sprintf("PreToolUse updatedInput failed schema validation: %v", err), HookDispositionSchemaInvalid, "schema_invalid")
			} else {
				eval.EffectiveArguments = compacted.Bytes()
				disp = HookDispositionOverwrite
			}
		}
		if eval.Decision == PreToolAllow {
			s.recordHookOutcome("PreToolUse", in.ToolName, in.CallID, HookTraceRun, disp, "ok", dur, "")
		}
	}
	return eval, nil
}

func toolArgsDigest(raw json.RawMessage) string {
	sum := sha256.Sum256(bytes.TrimSpace(raw))
	return hex.EncodeToString(sum[:])
}

type postToolItem struct {
	EventID       string
	CallID        string
	ToolName      string
	ToolAliases   []string
	EffectiveArgs json.RawMessage
	Message       agent.Message
	Skip          bool
}

func (s *Session) runPostToolHooks(ctx context.Context, items []postToolItem) ([]string, error) {
	hooks := s.currentHooks()
	if hooks == nil || len(items) == 0 {
		return nil, nil
	}
	sid, _, err := s.ensureSessionID(ctx)
	if err != nil {
		return nil, err
	}
	var contexts []string
	for _, item := range items {
		if item.Skip {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		files, summary := extractToolFeatures(item.EffectiveArgs)
		errText := ""
		if item.Message.IsError {
			errText = extractToolErrorText(item.Message)
		}
		respJSON := marshalToolResponse(item.Message, errText)
		text, err := s.runContextHook(ctx, "PostToolUse", item.ToolName, item.CallID, func(ctx context.Context) (string, error) {
			res, hookErr := hooks.PostToolUse(ctx, PostToolUseEvent{
				SessionID:    sid,
				EventID:      item.EventID,
				ToolUseID:    item.EventID,
				ToolCallID:   item.CallID,
				ToolName:     item.ToolName,
				ToolAliases:  slices.Clone(item.ToolAliases),
				Arguments:    bytes.Clone(item.EffectiveArgs),
				ToolResponse: respJSON,
				IsError:      item.Message.IsError,
				Error:        errText,
				Files:        files,
				ArgsSummary:  summary,
				CWD:          s.cwd,
				TraceID:      s.TraceID(),
			})
			return res.AdditionalContext, hookErr
		})
		if err != nil {
			return nil, err
		}
		if text != "" {
			contexts = append(contexts, text)
		}
	}
	return contexts, nil
}

func (s *Session) notifyTurnEnd(genTaskID durable.TaskID, status, errMsg string) {
	hooks := s.currentHooks()
	if hooks == nil {
		return
	}
	sid := s.SessionID()
	if sid == "" {
		sid = fmt.Sprintf("gen-%d", genTaskID)
	}
	traceID := s.TraceID()
	ev := TurnEndEvent{
		AgentID:      s.conversationID(),
		SessionID:    sid,
		EventID:      fmt.Sprintf("%d:turn-end:%s", genTaskID, status),
		GenerationID: genTaskID,
		Status:       status,
		Error:        errMsg,
		CWD:          s.cwd,
		TraceID:      traceID,
	}
	s.Root().notify.enqueue(notifyJob{
		phase:    "TurnEnd",
		status:   status,
		traceID:  traceID,
		agentID:  ev.AgentID,
		traceRec: s.currentTrace(),
		run: func(ctx context.Context) error {
			identity := agent.RequestIdentity{AgentID: ev.AgentID, TraceID: ev.TraceID}
			return hooks.TurnEnd(agent.WithIdentity(ctx, identity), ev)
		},
	})
}

// NotifySubagentStop enqueues a bounded best-effort SubagentStop hook event on
// the session's async notification dispatcher without blocking callers.
func (s *Session) NotifySubagentStop(ctx context.Context, ev SubagentStopEvent) {
	s.NotifySubagentStopWithHooks(ctx, s.currentHooks(), ev)
}

// NotifySubagentStopWithHooks enqueues a bounded best-effort SubagentStop hook
// event targeting hooks on this session's async notification dispatcher.
func (s *Session) NotifySubagentStopWithHooks(_ context.Context, hooks HookMiddleware, ev SubagentStopEvent) {
	if hooks == nil {
		return
	}
	if ev.SessionID == "" {
		ev.SessionID = s.SessionID()
	}
	if ev.CWD == "" {
		ev.CWD = s.cwd
	}
	if ev.TraceID == "" {
		ev.TraceID = s.TraceID()
	}
	if ev.EventID == "" {
		ev.EventID = fmt.Sprintf("%s:turn:%d:%s", ev.SubagentID, ev.Turn, ev.Status)
	}
	s.Root().notify.enqueue(notifyJob{
		phase:         "SubagentStop",
		status:        ev.Status,
		traceID:       ev.TraceID,
		agentID:       ev.SubagentID,
		parentAgentID: ev.ParentAgentID,
		traceRec:      s.currentTrace(),
		run: func(ctx context.Context) error {
			return hooks.SubagentStop(ctx, ev)
		},
	})
}

func extractToolErrorText(msg agent.Message) string {
	var parts []string
	for _, b := range msg.Content {
		if b.Type == "text" && strings.TrimSpace(b.Text) != "" {
			parts = append(parts, strings.TrimSpace(b.Text))
		}
	}
	return strings.Join(parts, "\n")
}

func marshalToolResponse(msg agent.Message, errText string) json.RawMessage {
	var texts []string
	for _, b := range msg.Content {
		if b.Type == "text" && b.Text != "" {
			texts = append(texts, b.Text)
		}
	}
	payload := map[string]any{
		"is_error": msg.IsError,
		"output":   strings.Join(texts, "\n"),
	}
	if msg.IsError {
		payload["exit_code"] = 1
		if errText != "" {
			payload["stderr"] = errText
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil
	}
	return raw
}

var toolFeatureSkipKeys = map[string]bool{
	"content": true, "contents": true, "old_string": true, "new_string": true,
	"file_text": true, "patch": true, "diff": true,
}

func extractToolFeatures(raw json.RawMessage) ([]string, string) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, ""
	}
	var val any
	if err := json.Unmarshal(trimmed, &val); err != nil {
		s := strings.Join(strings.Fields(string(trimmed)), " ")
		if len(s) > 400 {
			s = s[:400]
		}
		return nil, s
	}
	var files []string
	var pairs []string
	seenFiles := map[string]bool{}
	var walk func(v any, key string, depth int)
	walk = func(v any, key string, depth int) {
		if depth > 6 || len(pairs) >= 16 {
			return
		}
		switch item := v.(type) {
		case map[string]any:
			keys := make([]string, 0, len(item))
			for k := range item {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			for _, k := range keys {
				walk(item[k], k, depth+1)
			}
		case []any:
			for _, child := range item {
				walk(child, key, depth+1)
			}
		case string:
			lower := strings.ToLower(key)
			if len(files) < 12 && looksLikeToolPath(lower, item) && !seenFiles[item] {
				seenFiles[item] = true
				files = append(files, item)
			}
			if toolFeatureSkipKeys[lower] {
				return
			}
			line := strings.Join(strings.Fields(item), " ")
			if line == "" {
				return
			}
			if len(line) > 120 {
				line = line[:120]
			}
			if key != "" {
				pairs = append(pairs, key+": "+line)
			} else {
				pairs = append(pairs, line)
			}
		}
	}
	walk(val, "", 0)
	summary := strings.Join(pairs, " · ")
	if len(summary) > 500 {
		summary = summary[:500]
	}
	return files, summary
}

func looksLikeToolPath(key, val string) bool {
	val = strings.TrimSpace(val)
	if val == "" || strings.ContainsAny(val, "\n\r") || len(val) > 260 {
		return false
	}
	if key == "path" || key == "file" || key == "file_path" || key == "filepath" || key == "target" {
		return true
	}
	return strings.Contains(val, "/") && filepath.Base(val) != "" && !strings.HasPrefix(val, "http://") && !strings.HasPrefix(val, "https://")
}
