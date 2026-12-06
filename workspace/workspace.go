package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

// ErrClosed indicates that the workspace has closed.
var ErrClosed = errors.New("workspace is closed")

// Options configures durable session extensions applied on open and session switches.
type Options struct {
	SessionOptions durablesession.Options
}

// Workspace owns the current durable session and the subscribers that follow it.
type Workspace struct {
	// control serializes session replacement, configuration updates and close.
	// Model callbacks and subscriber delivery use mu independently.
	control     sync.Mutex
	mu          sync.Mutex
	cfg         sdk.Config
	sessionOpts durablesession.Options
	engine      string
	path        string
	current     *durablesession.Session
	selectionID uint64
	detach      func()
	active      *operation
	closed      bool
	reopening   bool

	listeners []*listener
	closeOnce sync.Once
	closeErr  error
	retireErr error
}

type operation struct {
	cancel            context.CancelFunc
	done              chan struct{}
	sessionTransition bool
}

type listener struct{ handle func(agent.Event) }

var _ sdk.Conversation = (*Workspace)(nil)

// Open opens or creates a durable SQLite session at path (or in-memory when path is empty).
func Open(ctx context.Context, path, engine string, cfg sdk.Config) (*Workspace, error) {
	return OpenWithOptions(ctx, path, engine, cfg, Options{})
}

// OpenWithOptions opens or creates a durable SQLite session with durable task
// definitions and lifecycle hooks preserved across session switches.
func OpenWithOptions(ctx context.Context, path, engine string, cfg sdk.Config, opts Options) (*Workspace, error) {
	if engine == "" {
		engine = "durable"
	}
	if engine != "durable" {
		return nil, fmt.Errorf("unsupported workspace engine %q (only durable is supported)", engine)
	}
	if err := rejectJSONLSessionPath(path); err != nil {
		return nil, err
	}
	path, err := canonicalPath(path)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg.Controls, err = cfg.ExecutionControls()
	if err != nil {
		return nil, err
	}
	// Future sessions use the shared live controls, including updates made
	// while an earlier session was selected.
	cfg.ToolExecution = ""
	var rollback func() error
	if path != "" && cfg.CWD != "" {
		if _, statErr := os.Stat(path); errors.Is(statErr, os.ErrNotExist) {
			rollback, err = prepareTranscript(ctx, path, engine, cfg, nil)
			if err != nil && !errors.Is(err, os.ErrExist) {
				return nil, err
			}
		} else if statErr != nil {
			return nil, statErr
		}
	}
	sessionOpts := durablesession.Options{
		Tasks:    slices.Clone(opts.SessionOptions.Tasks),
		Owner:    opts.SessionOptions.Owner,
		OnOpen:   opts.SessionOptions.OnOpen,
		Hooks:    opts.SessionOptions.Hooks,
		Trace:    opts.SessionOptions.Trace,
		TestHook: opts.SessionOptions.TestHook,
	}
	current, err := openBackend(ctx, path, engine, cfg, sessionOpts)
	if err != nil {
		if rollback != nil {
			err = errors.Join(err, rollback())
		}
		return nil, err
	}
	// Never retain a one-shot OwnerHandle across subsequent Switch() calls.
	sessionOpts.Owner = nil
	cfg.Tools = slices.Clone(cfg.Tools)
	w := &Workspace{engine: engine, cfg: cfg, sessionOpts: sessionOpts, path: path, current: current, selectionID: 1}
	w.detach = current.Subscribe(w.publish)
	return w, nil
}

func canonicalPath(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	return filepath.Abs(path)
}

func openBackend(ctx context.Context, path, engine string, cfg sdk.Config, opts durablesession.Options) (*durablesession.Session, error) {
	if engine != "" && engine != "durable" {
		return nil, fmt.Errorf("unsupported workspace engine %q (only durable is supported)", engine)
	}
	if path == "" {
		return durablesession.OpenMemoryWithOptions(ctx, cfg, opts)
	}
	return durablesession.OpenWithOptions(ctx, path, cfg, opts)
}

// DurableSession returns the underlying *durablesession.Session for the currently selected session.
func (w *Workspace) DurableSession() *durablesession.Session {
	return w.selected()
}

// SetHooks installs or replaces hook middleware on the active session and future switches.
func (w *Workspace) SetHooks(hooks durablesession.HookMiddleware) {
	w.control.Lock()
	defer w.control.Unlock()
	if w.closed {
		return
	}
	w.sessionOpts.Hooks = hooks
	w.selected().SetHooks(hooks)
}

// SetTrace installs or replaces the trace recorder on the active session and future switches.
func (w *Workspace) SetTrace(rec *trace.Recorder) {
	w.control.Lock()
	defer w.control.Unlock()
	if w.closed {
		return
	}
	w.sessionOpts.Trace = rec
	w.selected().SetTrace(rec)
}

// Path returns the current absolute path or an empty string for memory sessions.
func (w *Workspace) Path() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.path
}

// Engine returns the storage engine for the selected session.
func (w *Workspace) Engine() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.engine
}

// Switch selects another session using the current workspace configuration.
func (w *Workspace) Switch(ctx context.Context, path string) error {
	return w.replaceSession(ctx, path, sessionChange{})
}

// Close cancels and waits for the active operation, then closes the session.
func (w *Workspace) Close() error {
	_, err := w.closeWorkspace(false)
	return err
}

// CloseRetainingOwnership cancels and waits for the active operation, then
// closes SQLite while retaining the session's .dura-owner.lock FD.
func (w *Workspace) CloseRetainingOwnership() (*durable.OwnerHandle, error) {
	return w.closeWorkspace(true)
}

func (w *Workspace) closeWorkspace(retainOwner bool) (*durable.OwnerHandle, error) {
	var (
		retained *durable.OwnerHandle
		didRun   bool
	)
	w.closeOnce.Do(func() {
		didRun = true
		w.control.Lock()
		w.mu.Lock()
		w.closed = true
		active, current, detach := w.active, w.current, w.detach
		if active != nil {
			active.cancel()
		}
		w.mu.Unlock()
		// Keep configuration callbacks free to return while
		// waiting for the last forwarded event.
		w.control.Unlock()
		if active != nil {
			<-active.done
		}
		detach()
		if retainOwner {
			var closeErr error
			retained, closeErr = current.CloseRetainingOwnership()
			w.closeErr = errors.Join(w.retireErr, closeErr)
		} else {
			w.closeErr = errors.Join(w.retireErr, current.Close())
		}
	})
	if !didRun {
		if retainOwner {
			return nil, ErrClosed
		}
		return nil, w.closeErr
	}
	return retained, w.closeErr
}

func (w *Workspace) selected() *durablesession.Session {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.current
}

func (w *Workspace) perform(ctx context.Context, run func(context.Context, *durablesession.Session) error) error {
	return w.performSelected(ctx, nil, run)
}

func (w *Workspace) performSelected(ctx context.Context, selectionID *uint64, run func(context.Context, *durablesession.Session) error) error {
	w.mu.Lock()
	switch {
	case w.closed:
		w.mu.Unlock()
		return ErrClosed
	case selectionID != nil && w.selectionID != *selectionID:
		w.mu.Unlock()
		return sdk.ErrSelectionChanged
	case w.active != nil:
		w.mu.Unlock()
		return sdk.ErrBusy
	case ctx.Err() != nil:
		w.mu.Unlock()
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(ctx)
	op := &operation{cancel: cancel, done: make(chan struct{})}
	current := w.current
	w.active = op
	w.mu.Unlock()
	defer w.release(op)
	return run(ctx, current)
}

func (w *Workspace) release(op *operation) {
	w.mu.Lock()
	defer w.mu.Unlock()
	op.cancel()
	close(op.done)
	w.active = nil
}

// Prompt runs one text prompt on the selected session.
func (w *Workspace) Prompt(ctx context.Context, text string) error {
	return w.PromptMessage(ctx, agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: text}}})
}

// PromptMessageWithKey runs a keyed user message turn on the selected session,
// preserving all message content blocks and recording a durable TurnOutcome.
func (w *Workspace) PromptMessageWithKey(ctx context.Context, turnKey string, message agent.Message) error {
	return w.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
		return current.PromptMessageWithKey(ctx, turnKey, message)
	})
}

// RetryFailedTurn submits a durable retry attempt for a previously failed keyed turn.
func (w *Workspace) RetryFailedTurn(ctx context.Context, baseTurnKey, nextAttemptKey string) error {
	return w.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
		return current.RetryFailedTurn(ctx, baseTurnKey, nextAttemptKey)
	})
}

func (w *Workspace) PromptMessage(ctx context.Context, message agent.Message) error {
	return w.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
		return current.PromptMessage(ctx, message)
	})
}

func (w *Workspace) Compact(ctx context.Context, keepLast int) error {
	return w.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
		return current.Compact(ctx, keepLast)
	})
}

func (w *Workspace) Fork(ctx context.Context, id string) error {
	return w.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
		return current.Fork(ctx, id)
	})
}

func (w *Workspace) Resume(ctx context.Context) error {
	return w.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
		return current.Resume(ctx)
	})
}

func (w *Workspace) Busy() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.active != nil
}

// HasActiveOrParkedGeneration reports whether the workspace or its selected
// durable session has an active or parked turn generation.
func (w *Workspace) HasActiveOrParkedGeneration() bool {
	w.mu.Lock()
	active := w.active != nil || w.reopening
	cur := w.current
	w.mu.Unlock()
	if active {
		return true
	}
	return cur != nil && cur.HasActiveOrParkedGeneration()
}

// WithTurnAdmissionLock serializes execution-mode switches against turn
// admission on the selected durable session.
func (w *Workspace) WithTurnAdmissionLock(fn func(activeOrParked bool) error) error {
	cur := w.selected()
	if cur == nil {
		return ErrClosed
	}
	return cur.WithTurnAdmissionLock(func(sessionActiveOrParked bool) error {
		w.mu.Lock()
		wsBusy := w.active != nil || w.reopening || w.current != cur
		w.mu.Unlock()
		return fn(sessionActiveOrParked || wsBusy)
	})
}

func (w *Workspace) Steer(text string) error    { return w.selected().Steer(text) }
func (w *Workspace) FollowUp(text string) error { return w.selected().FollowUp(text) }

// Abort cancels workspace preparation or delegates to the active engine.
func (w *Workspace) Abort() {
	w.mu.Lock()
	op, current := w.active, w.current
	if op == nil {
		w.mu.Unlock()
		return
	}
	if op.sessionTransition || !current.Busy() {
		op.cancel()
		w.mu.Unlock()
		return
	}
	w.mu.Unlock()
	current.Abort()
}
func (w *Workspace) Messages() []agent.Message   { return w.selected().Messages() }
func (w *Workspace) Model() string               { return w.selected().Model() }
func (w *Workspace) Entries() []transcript.Entry { return w.selected().Entries() }
func (w *Workspace) Head() string                { return w.selected().Head() }
func (w *Workspace) HasPending() bool            { return w.selected().HasPending() }

// TraceID returns the persisted trace identifier of the active session.
func (w *Workspace) TraceID() string {
	return w.selected().TraceID()
}

func (w *Workspace) SetModel(model string) error {
	w.control.Lock()
	defer w.control.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.reopening {
		return sdk.ErrBusy
	}
	if err := w.current.SetModel(model); err != nil {
		return err
	}
	w.cfg.Model = model
	return nil
}

func (w *Workspace) SetSystemPrompt(system string) {
	w.control.Lock()
	defer w.control.Unlock()
	if !w.closed {
		if !w.reopening {
			w.current.SetSystemPrompt(system)
		}
		w.cfg.System = system
	}
}

func (w *Workspace) SetTools(tools []agent.Tool) (<-chan struct{}, error) {
	w.control.Lock()
	defer w.control.Unlock()
	if w.closed {
		return nil, ErrClosed
	}
	if w.reopening {
		return nil, sdk.ErrBusy
	}
	tools = slices.Clone(tools)
	drained, err := w.current.SetTools(tools)
	if err != nil {
		return nil, err
	}
	w.cfg.Tools = tools
	return drained, nil
}

// SetExecution atomically replaces the model provider, system prompt and tools
// for new requests. The returned channel signals when the previous generation
// has drained.
func (w *Workspace) SetExecution(provider agent.Provider, system string, tools []agent.Tool) (<-chan struct{}, error) {
	w.control.Lock()
	defer w.control.Unlock()
	if w.closed {
		return nil, ErrClosed
	}
	if w.reopening {
		return nil, sdk.ErrBusy
	}
	tools = slices.Clone(tools)
	drained, err := w.current.SetExecution(provider, system, tools)
	if err != nil {
		return nil, err
	}
	w.cfg.Provider, w.cfg.System, w.cfg.Tools = provider, system, tools
	w.mu.Lock()
	active := w.active
	w.mu.Unlock()
	if active == nil || !active.sessionTransition {
		return drained, nil
	}
	if drained == nil {
		return active.done, nil
	}
	done := make(chan struct{})
	go func() {
		<-drained
		<-active.done
		close(done)
	}()
	return done, nil
}
