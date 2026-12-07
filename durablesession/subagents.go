package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/dura/durable"
)

// SubagentDriverTaskKind is the reserved background driver task kind used by
// the durable tree subagent coordinator.
const SubagentDriverTaskKind = "dura.subagent.run"

// SubagentHooks registers lifecycle callbacks invoked on parent Abort/AbortPending and Close.
// Hooks are always called outside Session mutexes and SQLite transactions.
type SubagentHooks struct {
	OnAbort func(context.Context)
	OnClose func()
}

type subagentHookEntry struct {
	hooks SubagentHooks
}

// SubagentHost exposes a narrow, controlled coordination surface for the
// subagent tree manager without exposing the raw SQLite DB to arbitrary tools.
type SubagentHost struct {
	session *Session
}

type subagentHostContextKey struct{}

func withSubagentHost(ctx context.Context, host *SubagentHost) context.Context {
	if host == nil {
		return ctx
	}
	return context.WithValue(ctx, subagentHostContextKey{}, host)
}

// SubagentHostFromContext returns the root session SubagentHost bound to ctx, if any.
func SubagentHostFromContext(ctx context.Context) *SubagentHost {
	if ctx == nil {
		return nil
	}
	host, _ := ctx.Value(subagentHostContextKey{}).(*SubagentHost)
	return host
}

// SubagentTx is a scoped transaction handle for subagent tree coordination.
// It permits reading and writing subagent documents and managing background
// dura.subagent.run driver tasks while blocking writes to core conversation documents.
type SubagentTx interface {
	Document(def durable.DocumentDefinition) (durable.Document, error)
	PutDocument(def durable.DocumentDefinition, value any) error
	SubmitDriver(req durable.Submission) (durable.TaskID, error)
	CancelDriver(id durable.TaskID, reason string) error
	GetTask(id durable.TaskID) (durable.Task, error)
	ActiveToolSnapshots() ([]string, error)
	ActiveToolIntents() ([]durable.ToolIntent, error)
}

type subagentTx struct {
	tx              *durable.Tx
	submittedDriver bool
}

func isReservedConversationDocument(key string) bool {
	return key == stateDocument.Key ||
		strings.HasPrefix(key, stateDocument.Key+".") ||
		strings.HasPrefix(key, stateDocument.Key+"/")
}

func (t *subagentTx) Document(def durable.DocumentDefinition) (durable.Document, error) {
	if isReservedConversationDocument(def.Key) {
		return durable.Document{}, fmt.Errorf("durablesession: document %q is reserved for conversation state", def.Key)
	}
	return t.tx.Document(def)
}

func (t *subagentTx) PutDocument(def durable.DocumentDefinition, value any) error {
	if isReservedConversationDocument(def.Key) {
		return fmt.Errorf("durablesession: document %q is reserved for conversation state", def.Key)
	}
	return t.tx.PutDocument(def, value)
}

func (t *subagentTx) SubmitDriver(req durable.Submission) (durable.TaskID, error) {
	if req.Kind != SubagentDriverTaskKind {
		return 0, fmt.Errorf("durablesession: subagent driver submission must use kind %q", SubagentDriverTaskKind)
	}
	if !req.Background {
		return 0, errors.New("durablesession: subagent driver submission must be background")
	}
	id, err := t.tx.Submit(req)
	if err == nil {
		t.submittedDriver = true
	}
	return id, err
}

func (t *subagentTx) CancelDriver(id durable.TaskID, reason string) error {
	task, err := t.tx.GetTask(id)
	if errors.Is(err, durable.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if task.Kind != SubagentDriverTaskKind {
		return fmt.Errorf("durablesession: task %d is not a subagent driver task", id)
	}
	return t.tx.Cancel(id, reason)
}

func (t *subagentTx) GetTask(id durable.TaskID) (durable.Task, error) {
	return t.tx.GetTask(id)
}

func (t *subagentTx) ActiveToolSnapshots() ([]string, error) {
	return t.tx.ActiveToolSnapshots()
}

func (t *subagentTx) ActiveToolIntents() ([]durable.ToolIntent, error) {
	return t.tx.ActiveToolIntents()
}

// Path returns the backing SQLite file path, or empty for in-memory sessions.
func (s *Session) Path() string {
	return s.path
}

// Now returns the session runtime clock.
func (s *Session) Now() time.Time {
	return s.rt.Now()
}

// SubagentHost returns the controlled coordination interface bound to this session.
func (s *Session) SubagentHost() *SubagentHost {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.subagentHost == nil {
		s.subagentHost = &SubagentHost{session: s}
	}
	return s.subagentHost
}

func (h *SubagentHost) Path() string          { return h.session.Path() }
func (h *SubagentHost) CWD() string           { return h.session.cwd }
func (h *SubagentHost) Now() time.Time        { return h.session.Now() }
func (h *SubagentHost) TraceID() string       { return h.session.TraceID() }
func (h *SubagentHost) SessionID() string     { return h.session.SessionID() }
func (h *SubagentHost) Hooks() HookMiddleware { return h.session.currentHooks() }

// NotifySubagentStop forwards a SubagentStop notification to the root session's hooks.
func (h *SubagentHost) NotifySubagentStop(ctx context.Context, ev SubagentStopEvent) {
	h.session.NotifySubagentStop(ctx, ev)
}

// NotifySubagentStopWithHooks enqueues a SubagentStop notification on the root
// session's bounded async notification queue using an explicit HookMiddleware.
func (h *SubagentHost) NotifySubagentStopWithHooks(ctx context.Context, hooks HookMiddleware, ev SubagentStopEvent) {
	h.session.NotifySubagentStopWithHooks(ctx, hooks, ev)
}

// Transaction executes fn atomically on the session's SQLite runtime.
// Submitting a background subagent driver task automatically starts the
// unified background scheduler once the transaction commits.
func (h *SubagentHost) Transaction(ctx context.Context, fn func(SubagentTx) error) error {
	var submitted bool
	err := h.session.rt.Transaction(ctx, func(tx *durable.Tx) error {
		stx := &subagentTx{tx: tx}
		if err := fn(stx); err != nil {
			return err
		}
		submitted = stx.submittedDriver
		return nil
	})
	if err == nil && submitted {
		h.session.ensureBackgroundScheduler()
	}
	return err
}

// GetDriverTask reads the committed snapshot of a subagent driver task.
func (h *SubagentHost) GetDriverTask(ctx context.Context, id durable.TaskID) (durable.Task, error) {
	task, err := h.session.rt.GetTask(ctx, id)
	if err != nil {
		return durable.Task{}, err
	}
	if task.Kind != SubagentDriverTaskKind {
		return durable.Task{}, durable.ErrNotFound
	}
	return task, nil
}

// WaitDriverTask blocks until a subagent driver task reaches a terminal status.
func (h *SubagentHost) WaitDriverTask(ctx context.Context, id durable.TaskID) (durable.Task, error) {
	task, err := h.GetDriverTask(ctx, id)
	if err != nil || task.Status.Terminal() {
		return task, err
	}
	return h.session.rt.Wait(ctx, id)
}

// SignalTool delivers a persistent signal to a tool task on this session.
func (h *SubagentHost) SignalTool(ctx context.Context, id durable.TaskID, key string, value json.RawMessage) (durable.SignalResult, error) {
	return h.session.SignalTool(ctx, id, key, value)
}

// RegisterHooks registers Abort/Close lifecycle callbacks and returns an unregister function.
func (h *SubagentHost) RegisterHooks(hooks SubagentHooks) func() {
	entry := &subagentHookEntry{hooks: hooks}
	s := h.session
	s.mu.Lock()
	s.subagentHooks = append(s.subagentHooks, entry)
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if idx := slices.Index(s.subagentHooks, entry); idx >= 0 {
			s.subagentHooks = slices.Delete(s.subagentHooks, idx, idx+1)
		}
	}
}

func (s *Session) snapshotSubagentAbortHooks() []func(context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.subagentHooks) == 0 {
		return nil
	}
	out := make([]func(context.Context), 0, len(s.subagentHooks))
	for _, entry := range s.subagentHooks {
		if entry.hooks.OnAbort != nil {
			out = append(out, entry.hooks.OnAbort)
		}
	}
	return out
}

func (s *Session) snapshotSubagentCloseHooksLocked() []func() {
	if len(s.subagentHooks) == 0 {
		return nil
	}
	out := make([]func(), 0, len(s.subagentHooks))
	for _, entry := range s.subagentHooks {
		if entry.hooks.OnClose != nil {
			out = append(out, entry.hooks.OnClose)
		}
	}
	return out
}

func (s *Session) runSubagentAbortHooks(ctx context.Context) {
	for _, fn := range s.snapshotSubagentAbortHooks() {
		fn(ctx)
	}
}

// isAuthorizedSubagentWait strictly gates non-owned WaitTasks dependencies to
// the built-in subagent coordination tools waiting on root background
// dura.subagent.run tasks when that task definition is registered on this session.
func (s *Session) isAuthorizedSubagentWait(toolName string, policy durable.WaitPolicy, target durable.Task) bool {
	if !s.hasSubagentDriver || policy == durable.WaitFailFast {
		return false
	}
	switch toolName {
	case "spawn_subagent", "send_subagent", "wait_subagents":
	default:
		return false
	}
	return target.Kind == SubagentDriverTaskKind && target.Owner == 0 && target.Background
}
