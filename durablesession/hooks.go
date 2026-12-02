package durablesession

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/trace"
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

const defaultNotifyHookTimeout = 3 * time.Second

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

// PreToolUseEvent is passed to HookMiddleware.PreToolUse before recording tool intent.
type PreToolUseEvent struct {
	SessionID   string          `json:"session_id"`
	EventID     string          `json:"event_id"`
	ToolCallID  string          `json:"tool_call_id"`
	ToolName    string          `json:"tool_name"`
	Arguments   json.RawMessage `json:"tool_input"`
	ArgsSummary string          `json:"args_summary,omitempty"`
	Files       []string        `json:"files,omitempty"`
	CWD         string          `json:"cwd,omitempty"`
	TraceID     string          `json:"trace_id,omitempty"`
}

// PreToolUseResult carries the PreToolUse decision and optional schema-validated argument override.
type PreToolUseResult struct {
	Decision     PreToolDecision `json:"decision,omitempty"`
	Reason       string          `json:"reason,omitempty"`
	UpdatedInput json.RawMessage `json:"updatedInput,omitempty"`
	FailPolicy   FailPolicy      `json:"failPolicy,omitempty"`
}

// PostToolUseEvent is passed to HookMiddleware.PostToolUse at parent aggregation points in index order.
type PostToolUseEvent struct {
	SessionID    string          `json:"session_id"`
	EventID      string          `json:"event_id"`
	ToolUseID    string          `json:"tool_use_id"`
	ToolCallID   string          `json:"tool_call_id"`
	ToolName     string          `json:"tool_name"`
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

type preToolRecord struct {
	EventID            string          `json:"eventId"`
	Decision           PreToolDecision `json:"decision"`
	Reason             string          `json:"reason,omitempty"`
	OrigArgsSummary    string          `json:"origArgsSummary,omitempty"`
	EffectiveArguments json.RawMessage `json:"effectiveArguments,omitempty"`
}

func preToolDecisionDocument(eventID string) durable.DocumentDefinition {
	return durable.DocumentDefinition{
		Key:     "gopi.conversation.pretool/" + eventID,
		Version: schemaVersion,
	}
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
		state, err := readState(tx)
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
			return tx.PutDocument(stateDocument, state)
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
	started := time.Now()
	ev := SessionStartEvent{
		SessionID: sid,
		EventID:   sid + ":session-start",
		CWD:       s.cwd,
		TraceID:   s.TraceID(),
	}
	res, hookErr := hooks.SessionStart(ctx, ev)
	dur := time.Since(started).Milliseconds()
	if hookErr != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.recordHookTrace(trace.Event{
			Kind:        "hook_degraded",
			Phase:       "SessionStart",
			Disposition: string(FailOpen),
			Status:      "error",
			DurationMS:  dur,
			ErrorKind:   classifyHookError(hookErr),
		})
		res = SessionStartResult{}
	} else {
		disp := "noop"
		if strings.TrimSpace(res.AdditionalContext) != "" {
			disp = "injected"
		}
		s.recordHookTrace(trace.Event{
			Kind:        "hook_run",
			Phase:       "SessionStart",
			Disposition: disp,
			Status:      "ok",
			DurationMS:  dur,
		})
	}
	injected := strings.TrimSpace(res.AdditionalContext)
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

func (s *Session) unroutedUserPrompt(ctx context.Context) (sessionID, userEntryID, promptText string, ok bool, err error) {
	err = s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		entries, state, err := readTranscript(tx.Document)
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			return nil
		}
		last := entries[len(entries)-1]
		// Only real user entries (never custom/tool/assistant entries) trigger BeforePrompt.
		if last.Type != "message" || last.Message == nil || last.Message.Role != "user" {
			return nil
		}
		if state.RoutedUserEntries[last.ID] {
			return nil
		}
		if state.SessionID == "" {
			state.SessionID = rand.Text()
			if err := tx.PutDocument(stateDocument, state); err != nil {
				return err
			}
		}
		sessionID = state.SessionID
		userEntryID = last.ID
		var texts []string
		for _, block := range last.Message.Content {
			if block.Type == "text" && strings.TrimSpace(block.Text) != "" {
				texts = append(texts, block.Text)
			}
		}
		promptText = strings.Join(texts, "\n")
		ok = true
		return nil
	})
	if err == nil && sessionID != "" {
		s.mu.Lock()
		s.sessionID = sessionID
		s.mu.Unlock()
	}
	return sessionID, userEntryID, promptText, ok, err
}

func (s *Session) readPreToolRecord(ctx context.Context, eventID string) (preToolRecord, bool, error) {
	var rec preToolRecord
	var found bool
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		doc, err := tx.Document(preToolDecisionDocument(eventID))
		if errors.Is(err, durable.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := json.Unmarshal(doc.Value, &rec); err != nil {
			return err
		}
		found = true
		return nil
	})
	return rec, found, err
}

func (s *Session) savePreToolRecord(ctx context.Context, rec preToolRecord) error {
	return s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		return tx.PutDocument(preToolDecisionDocument(rec.EventID), rec)
	})
}

func (s *Session) evalPreToolUse(
	ctx context.Context,
	eventID, callID, toolName string,
	rawArgs json.RawMessage,
	schemaRaw json.RawMessage,
	resolvedSchema *jsonschema.Resolved,
) (preToolRecord, error) {
	hooks := s.currentHooks()
	if hooks == nil {
		return preToolRecord{
			EventID:            eventID,
			Decision:           PreToolAllow,
			EffectiveArguments: bytes.Clone(rawArgs),
		}, nil
	}
	if existing, found, err := s.readPreToolRecord(ctx, eventID); err != nil {
		return preToolRecord{}, err
	} else if found {
		if len(existing.EffectiveArguments) == 0 && existing.Decision == PreToolAllow {
			existing.EffectiveArguments = bytes.Clone(rawArgs)
		}
		return existing, nil
	}
	sid, _, err := s.ensureSessionID(ctx)
	if err != nil {
		return preToolRecord{}, err
	}
	files, summary := extractToolFeatures(rawArgs)
	started := time.Now()
	res, hookErr := hooks.PreToolUse(ctx, PreToolUseEvent{
		SessionID:   sid,
		EventID:     eventID,
		ToolCallID:  callID,
		ToolName:    toolName,
		Arguments:   bytes.Clone(rawArgs),
		ArgsSummary: summary,
		Files:       files,
		CWD:         s.cwd,
		TraceID:     s.TraceID(),
	})
	dur := time.Since(started).Milliseconds()

	rec := preToolRecord{
		EventID:            eventID,
		Decision:           PreToolAllow,
		OrigArgsSummary:    summary,
		EffectiveArguments: bytes.Clone(rawArgs),
	}

	if hookErr != nil {
		if ctx.Err() != nil {
			return preToolRecord{}, ctx.Err()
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
		s.recordHookTrace(trace.Event{
			Kind:        "hook_degraded",
			Phase:       "PreToolUse",
			ToolName:    toolName,
			ToolCallID:  callID,
			Disposition: string(policy),
			Status:      "error",
			DurationMS:  dur,
			ErrorKind:   classifyHookError(hookErr),
		})
		if policy == FailClosed {
			rec.Decision = PreToolDeny
			rec.Reason = fmt.Sprintf("PreToolUse hook failed (fail-closed): %v", hookErr)
			rec.EffectiveArguments = nil
			s.recordHookTrace(trace.Event{
				Kind:        "hook_deny",
				Phase:       "PreToolUse",
				ToolName:    toolName,
				ToolCallID:  callID,
				Disposition: "fail_closed",
				Status:      "denied",
				DurationMS:  dur,
				ErrorKind:   classifyHookError(hookErr),
			})
		}
	} else {
		switch res.Decision {
		case PreToolDeny:
			rec.Decision = PreToolDeny
			rec.Reason = strings.TrimSpace(res.Reason)
			if rec.Reason == "" {
				rec.Reason = "tool call denied by PreToolUse hook"
			}
			rec.EffectiveArguments = nil
			s.recordHookTrace(trace.Event{
				Kind:        "hook_deny",
				Phase:       "PreToolUse",
				ToolName:    toolName,
				ToolCallID:  callID,
				Disposition: "deny",
				Status:      "denied",
				DurationMS:  dur,
			})
		default:
			disp := "allow"
			if trimmed := bytes.TrimSpace(res.UpdatedInput); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
				var compacted bytes.Buffer
				if err := json.Compact(&compacted, trimmed); err != nil {
					rec.Decision = PreToolDeny
					rec.Reason = fmt.Sprintf("PreToolUse updatedInput is invalid JSON: %v", err)
					rec.EffectiveArguments = nil
					s.recordHookTrace(trace.Event{
						Kind:        "hook_deny",
						Phase:       "PreToolUse",
						ToolName:    toolName,
						ToolCallID:  callID,
						Disposition: "schema_invalid",
						Status:      "denied",
						DurationMS:  dur,
						ErrorKind:   "invalid_json",
					})
				} else {
					schema := resolvedSchema
					var schemaErr error
					if schema == nil && len(schemaRaw) > 0 {
						schema, schemaErr = resolveToolSchema(schemaRaw)
					}
					if schemaErr != nil {
						rec.Decision = PreToolDeny
						rec.Reason = fmt.Sprintf("PreToolUse tool schema error: %v", schemaErr)
						rec.EffectiveArguments = nil
						s.recordHookTrace(trace.Event{
							Kind:        "hook_deny",
							Phase:       "PreToolUse",
							ToolName:    toolName,
							ToolCallID:  callID,
							Disposition: "schema_invalid",
							Status:      "denied",
							DurationMS:  dur,
							ErrorKind:   "schema_invalid",
						})
					} else if schema != nil {
						if valErr := validateToolJSON(schema, compacted.Bytes()); valErr != nil {
							rec.Decision = PreToolDeny
							rec.Reason = fmt.Sprintf("PreToolUse updatedInput failed schema validation: %v", valErr)
							rec.EffectiveArguments = nil
							s.recordHookTrace(trace.Event{
								Kind:        "hook_deny",
								Phase:       "PreToolUse",
								ToolName:    toolName,
								ToolCallID:  callID,
								Disposition: "schema_invalid",
								Status:      "denied",
								DurationMS:  dur,
								ErrorKind:   "schema_invalid",
							})
						} else {
							rec.EffectiveArguments = compacted.Bytes()
							disp = "overwrite"
						}
					} else {
						rec.EffectiveArguments = compacted.Bytes()
						disp = "overwrite"
					}
				}
			}
			if rec.Decision == PreToolAllow {
				s.recordHookTrace(trace.Event{
					Kind:        "hook_run",
					Phase:       "PreToolUse",
					ToolName:    toolName,
					ToolCallID:  callID,
					Disposition: disp,
					Status:      "ok",
					DurationMS:  dur,
				})
			}
		}
	}

	if err := s.savePreToolRecord(ctx, rec); err != nil {
		return preToolRecord{}, err
	}
	return rec, nil
}

type postToolItem struct {
	EventID       string
	CallID        string
	ToolName      string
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
		started := time.Now()
		res, hookErr := hooks.PostToolUse(ctx, PostToolUseEvent{
			SessionID:    sid,
			EventID:      item.EventID,
			ToolUseID:    item.EventID,
			ToolCallID:   item.CallID,
			ToolName:     item.ToolName,
			Arguments:    bytes.Clone(item.EffectiveArgs),
			ToolResponse: respJSON,
			IsError:      item.Message.IsError,
			Error:        errText,
			Files:        files,
			ArgsSummary:  summary,
			CWD:          s.cwd,
			TraceID:      s.TraceID(),
		})
		dur := time.Since(started).Milliseconds()
		if hookErr != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			s.recordHookTrace(trace.Event{
				Kind:        "hook_degraded",
				Phase:       "PostToolUse",
				ToolName:    item.ToolName,
				ToolCallID:  item.CallID,
				Disposition: string(FailOpen),
				Status:      "error",
				DurationMS:  dur,
				ErrorKind:   classifyHookError(hookErr),
			})
			continue
		}
		disp := "noop"
		if text := strings.TrimSpace(res.AdditionalContext); text != "" {
			contexts = append(contexts, text)
			disp = "injected"
		}
		s.recordHookTrace(trace.Event{
			Kind:        "hook_run",
			Phase:       "PostToolUse",
			ToolName:    item.ToolName,
			ToolCallID:  item.CallID,
			Disposition: disp,
			Status:      "ok",
			DurationMS:  dur,
		})
	}
	return contexts, nil
}

func (s *Session) notifyTurnEnd(genTaskID durable.TaskID, status, errMsg string) {
	hooks := s.currentHooks()
	if hooks == nil || genTaskID == 0 || !isTerminalTurnStatus(status) {
		return
	}
	sid := s.SessionID()
	if sid == "" {
		sid = fmt.Sprintf("gen-%d", genTaskID)
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultNotifyHookTimeout)
	defer cancel()
	started := time.Now()
	err := hooks.TurnEnd(ctx, TurnEndEvent{
		SessionID:    sid,
		EventID:      fmt.Sprintf("%d:turn-end:%s", genTaskID, status),
		GenerationID: genTaskID,
		Status:       status,
		Error:        errMsg,
		CWD:          s.cwd,
		TraceID:      s.TraceID(),
	})
	dur := time.Since(started).Milliseconds()
	if err != nil {
		s.recordHookTrace(trace.Event{
			Kind:        "hook_degraded",
			Phase:       "TurnEnd",
			Disposition: string(FailOpen),
			Status:      status,
			DurationMS:  dur,
			ErrorKind:   classifyHookError(err),
		})
		return
	}
	s.recordHookTrace(trace.Event{
		Kind:        "hook_run",
		Phase:       "TurnEnd",
		Disposition: "notified",
		Status:      status,
		DurationMS:  dur,
	})
}

// NotifySubagentStop delivers a bounded best-effort SubagentStop hook event after
// the root database commits a subagent turn terminal backfill.
func (s *Session) NotifySubagentStop(ctx context.Context, ev SubagentStopEvent) {
	hooks := s.currentHooks()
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
	notifyCtx, cancel := context.WithTimeout(context.Background(), defaultNotifyHookTimeout)
	defer cancel()
	started := time.Now()
	err := hooks.SubagentStop(notifyCtx, ev)
	dur := time.Since(started).Milliseconds()
	if err != nil {
		s.recordHookTrace(trace.Event{
			Kind:          "hook_degraded",
			Phase:         "SubagentStop",
			TraceID:       ev.TraceID,
			AgentID:       ev.SubagentID,
			ParentAgentID: ev.ParentAgentID,
			Disposition:   string(FailOpen),
			Status:        ev.Status,
			DurationMS:    dur,
			ErrorKind:     classifyHookError(err),
		})
		return
	}
	s.recordHookTrace(trace.Event{
		Kind:          "hook_run",
		Phase:         "SubagentStop",
		TraceID:       ev.TraceID,
		AgentID:       ev.SubagentID,
		ParentAgentID: ev.ParentAgentID,
		Disposition:   "notified",
		Status:        ev.Status,
		DurationMS:    dur,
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
