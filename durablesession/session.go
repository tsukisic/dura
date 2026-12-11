package durablesession

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

type Session struct {
	rt              *durable.Runtime
	path            string
	cwd             string
	convID          string
	root            *Session
	maxTurns        int
	childCloser     func() error
	childResolver   ChildResolver
	slotAcquire     func(context.Context) (func(), error)
	onChildSettleTx func(*durable.Tx, durable.TurnSubmission, string) error
	onChildSettled  func(durable.TurnSubmission, string)
	autoCompaction  sdk.AutoCompactionConfig
	controls        *sdk.Controls
	testHook        func(event string) error

	childrenMu  sync.Mutex
	children    map[string]*Session
	childInitMu map[string]*sync.Mutex

	mu                  sync.Mutex
	hooks               HookMiddleware
	traceRec            *trace.Recorder
	sessionID           string
	sessionContext      string
	sessionHookApplied  bool
	provider            agent.Provider
	providerDone        chan struct{}
	inputCalls          admissionCalls
	backgroundProviders map[chan struct{}]struct{}
	bg                  *backgroundRunner
	runBackground       func(context.Context) error
	detachSummaryRetry  func()
	subagentHooks       []*subagentHookEntry
	model               string
	baseModel           string
	system              string
	catalog             map[string]toolBinding
	specs               []declaredTool
	pin                 *pinnedTools
	toolCleanup         map[durable.TaskID]error
	entries             []transcript.Entry
	messages            []agent.Message
	pending             durable.TaskID
	traceID             string
	active              *operation
	closed              bool

	listeners       []*listener
	emitMu          sync.Mutex
	transcriptMu    sync.Mutex
	turnAdmissionMu sync.Mutex
	live            liveProgressState
	notify          notifyDispatcher
	closeOnce       sync.Once
	closeErr        error
}

type operation struct {
	life              context.Context
	cancelLife        context.CancelFunc
	ctx               context.Context
	cancel            context.CancelFunc
	done              chan struct{}
	aborted           bool
	compactionStarted durable.TaskID
	deferredTurnOpen  bool
	modelAttemptEnded bool
}

type listener struct{ fn func(agent.Event) }

var _ sdk.Conversation = (*Session)(nil)

// Open opens a SQLite session and loads its committed transcript.
func Open(ctx context.Context, path string, config sdk.Config) (*Session, error) {
	return openSession(ctx, path, config, Options{}, func() (*durable.Runtime, error) {
		return durable.Open(path)
	})
}

// OpenMemory creates an isolated SQLite session for the lifetime of the session.
func OpenMemory(ctx context.Context, config sdk.Config) (*Session, error) {
	return openSession(ctx, "", config, Options{}, durable.OpenMemory)
}

func executionControls(config sdk.Config) (*sdk.Controls, error) {
	if config.Provider == nil || strings.TrimSpace(config.Model) == "" {
		return nil, errors.New("durable session requires a provider and model")
	}
	if err := config.AutoCompaction.Validate(); err != nil {
		return nil, err
	}
	return config.ExecutionControls()
}

func openSession(ctx context.Context, path string, config sdk.Config, opts Options, openRuntime func() (*durable.Runtime, error)) (*Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	controls, err := executionControls(config)
	if err != nil {
		return nil, err
	}
	s := &Session{
		path: path, cwd: config.CWD, provider: config.Provider, model: config.Model, baseModel: config.Model,
		system: config.System, autoCompaction: config.AutoCompaction, controls: controls,
		hooks: opts.Hooks, traceRec: opts.Trace, testHook: opts.TestHook,
		childResolver:   opts.ChildResolver,
		slotAcquire:     opts.SlotAcquire,
		onChildSettleTx: opts.OnChildSettleTx,
		onChildSettled:  opts.OnChildSettled,
	}
	s.live.init(ctx, opts.ProgressFlushInterval)
	if _, err := s.SetTools(config.Tools); err != nil {
		return nil, err
	}
	rt, err := openRuntime()
	if err != nil {
		return nil, err
	}
	s.rt = rt
	err = rt.Register(durable.TaskDefinition{
		Kind: generationKind, Version: schemaVersion, InitialPhase: phasePrepare,
		Phases: map[string]durable.PhaseFunc{
			phasePrepare:    s.routePhase((*Session).prepare),
			phaseModel:      s.routePhase((*Session).generate),
			phaseAdvance:    s.routePhase((*Session).advance),
			phaseCompaction: s.routePhase((*Session).afterModelCompaction),
			phaseToolTasks:  s.routePhase((*Session).finishToolTasks),
			phaseDeferred:   s.routePhase((*Session).pollDeferred),
			phaseRetry:      s.routePhase((*Session).retryModelPhase),
		},
		Abort:   s.routePhase((*Session).abortGeneration),
		OnFault: s.onGenerationFault,
	})
	if err == nil {
		err = s.registerCompaction()
	}
	if err == nil {
		err = rt.Register(s.toolDefinition())
	}
	for _, def := range opts.Tasks {
		if err != nil {
			break
		}
		if def.Kind == generationKind || def.Kind == toolTaskKind || def.Kind == compactionKind {
			err = fmt.Errorf("task kind %q is reserved for the session", def.Kind)
			break
		}
		err = rt.Register(def)
	}
	var state persistedState
	if err == nil {
		s.entries, state, err = restore(ctx, rt)
		s.pending = state.Active
		s.traceID = state.TraceID
		s.sessionID = state.SessionID
		s.sessionContext = state.SessionContext
		s.sessionHookApplied = state.SessionHookApplied
	}
	if err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	if err := s.restoreProgress(ctx); err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	projection, err := transcript.NewTree(ctx, s.entries)
	if err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	s.messages = projection.Messages()
	s.model = s.branchModel()
	if state.NextModel != "" {
		s.model = state.NextModel
	}
	if _, err := s.flushIdleCompactionWrites(ctx); err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	if err := s.flushModelSelection(ctx); err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		return tx.DeleteStaleWriteLeases()
	}); err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	if opts.OnOpen != nil {
		if err := opts.OnOpen(s); err != nil {
			return nil, errors.Join(err, rt.Close())
		}
	}
	if err := rt.WakeGatedTasks(ctx, toolTaskKind, toolCallPhase); err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	if err := s.startBackgroundScheduler(ctx); err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	s.detachSummaryRetry = s.controls.OnRetryInterrupted(s.interruptSummaryRetries)
	return s, nil
}

// Close suspends an active generation, waits for it, and closes SQLite.
func (s *Session) Close() error {
	_, err := s.closeSession(false)
	return err
}

// CloseRetainingOwnership suspends an active generation, waits for it, and
// closes SQLite while retaining the exact .dura-owner.lock FD as a fresh
// unconsumed *durable.OwnerHandle (zero cross-process unlock gap).
func (s *Session) CloseRetainingOwnership() (*durable.OwnerHandle, error) {
	return s.closeSession(true)
}

func (s *Session) closeSession(retainOwner bool) (*durable.OwnerHandle, error) {
	var (
		retained *durable.OwnerHandle
		didRun   bool
	)
	s.closeOnce.Do(func() {
		didRun = true
		s.detachSummaryRetry()
		s.mu.Lock()
		s.closed = true
		s.inputCalls.Cancel()
		inputDone := s.inputCalls.Drained()
		active := s.active
		bg := s.bg
		closeHooks := s.snapshotSubagentCloseHooksLocked()
		if active != nil {
			active.cancelLife()
		}
		s.mu.Unlock()
		if active != nil {
			<-active.done
		}
		<-inputDone
		liveCloseErr := s.stopLiveProgress()
		s.releasePin()
		var rtCloseErr error
		if retainOwner {
			retained, rtCloseErr = s.rt.CloseRetainingOwnership()
		} else {
			rtCloseErr = s.rt.Close()
		}
		s.closeErr = errors.Join(liveCloseErr, rtCloseErr)
		if bg != nil {
			<-bg.done
			if bg.err != nil && !errors.Is(bg.err, context.Canceled) && !errors.Is(bg.err, durable.ErrClosed) {
				s.closeErr = errors.Join(s.closeErr, bg.err)
			}
		}
		if childErr := s.CloseAllChildren(); childErr != nil {
			s.closeErr = errors.Join(s.closeErr, childErr)
		}
		for _, fn := range closeHooks {
			fn()
		}
		s.notify.close(notifyCloseDrainTimeout)
	})
	if !didRun {
		if retainOwner {
			return nil, durable.ErrClosed
		}
		return nil, s.closeErr
	}
	return retained, s.closeErr
}

// Model returns the model selected for subsequent requests.
func (s *Session) Model() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.model
}

// SetModel selects the model for future requests on the configured provider.
func (s *Session) SetModel(model string) error {
	if strings.TrimSpace(model) == "" {
		return errors.New("durable session requires a model")
	}
	s.transcriptMu.Lock()
	defer s.transcriptMu.Unlock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return durable.ErrClosed
	}
	head := s.head()
	recorded := transcript.BranchModel(s.entries, head)
	deferSelection := s.active != nil || s.pending != 0
	if s.model == model && recorded == model {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	entry := transcript.Entry{Type: transcript.EntryBranch, Model: model}
	err := s.rt.Transaction(context.Background(), func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		// Keep the transcript head and stored requests stable while work is
		// pending. Record the selection on the branch when the work settles.
		if deferSelection {
			state.NextModel = model
			if model == recorded {
				state.NextModel = ""
			}
			return tx.PutDocument(stateDocument, state)
		}
		if state.Active != 0 || state.head() != head {
			return transcript.ErrStoreConflict
		}
		state.NextModel = ""
		return appendEntry(tx, &state, &entry)
	})
	if err != nil {
		return err
	}
	s.mu.Lock()
	if entry.ID != "" {
		s.entries = append(s.entries, entry)
	}
	s.model = model
	s.mu.Unlock()
	return nil
}

// Called before the scheduler starts or with transcriptMu held. A generation
// can settle without appending a message after a model change.
func (s *Session) flushModelSelection(ctx context.Context) error {
	s.mu.Lock()
	current := s.model == s.branchModel()
	s.mu.Unlock()
	if current {
		return nil
	}
	entry := transcript.Entry{Type: transcript.EntryBranch}
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil || state.Active != 0 || state.NextModel == "" {
			return err
		}
		entry.Model = state.NextModel
		state.NextModel = ""
		return appendEntry(tx, &state, &entry)
	})
	if err != nil {
		return err
	}
	if entry.ID != "" {
		s.mu.Lock()
		s.entries = append(s.entries, entry)
		s.mu.Unlock()
	}
	return nil
}

// SetSystemPrompt replaces the instructions for future requests. A checkpointed
// model request keeps the instructions it was prepared with.
func (s *Session) SetSystemPrompt(system string) {
	s.mu.Lock()
	s.system = system
	s.mu.Unlock()
}

// HasPending reports whether the transcript points to unfinished work.
func (s *Session) HasPending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pending != 0
}

func (s *Session) Busy() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active != nil
}

// HasActiveOrParkedGeneration reports whether a turn is currently running or
// parked waiting on a durable checkpoint/tool signal.
func (s *Session) HasActiveOrParkedGeneration() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active != nil || s.pending != 0 || s.pin != nil
}

// WithTurnAdmissionLock serializes execution-mode switches against turn
// admission (Prompt, PromptMessage, PromptWithKey, Resume). While fn runs, no
// new turn can pass admission; activeOrParked reports whether a turn is already
// active or parked.
func (s *Session) WithTurnAdmissionLock(fn func(activeOrParked bool) error) error {
	s.turnAdmissionMu.Lock()
	defer s.turnAdmissionMu.Unlock()
	return fn(s.HasActiveOrParkedGeneration())
}

func (s *Session) Messages() []agent.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	messages := make([]agent.Message, len(s.messages))
	for i, message := range s.messages {
		messages[i] = transcript.CloneMessage(message)
	}
	return messages
}

// Abort requests cancellation. The active Prompt or Resume returns after settlement.
// When the session is parked (no active operation, but a pending durable generation),
// Abort marks the persisted state aborted, prunes non-keep queued messages, and
// cancels the pending generation task in SQLite.
func (s *Session) Abort() {
	s.mu.Lock()
	closed := s.closed
	op, id := s.active, s.pending
	if op == nil {
		s.mu.Unlock()
		if !closed {
			if id != 0 {
				s.abortParked(id)
			}
			s.runSubagentAbortHooks(context.Background())
		}
		return
	}
	op.aborted = true
	s.inputCalls.Cancel()
	s.mu.Unlock()

	// A round with independent tool tasks can cancel those tasks while the
	// scheduler is running, so their cleanup can use the live scheduler.
	task, err := s.rt.GetTask(op.life, id)
	if err == nil && (task.Phase == phaseDeferred || task.Phase == phaseRetry) {
		// Persist the abort before interrupting the timed wait.
		if abortErr := s.markAborted(op.life, id); abortErr != nil &&
			!errors.Is(abortErr, context.Canceled) && !errors.Is(abortErr, durable.ErrClosed) {
			slog.Warn("durablesession: markAborted failed for sleeping generation", "task_id", id, "error", abortErr)
		}
	}
	if err == nil && task.Phase == phaseToolTasks && s.markAborted(op.life, id) == nil {
		s.runSubagentAbortHooks(context.Background())
		return
	}
	op.cancel()
	s.runSubagentAbortHooks(context.Background())
}

func (s *Session) abortParked(id durable.TaskID) {
	ctx := context.Background()
	s.mu.Lock()
	if s.pending == id {
		s.inputCalls.Cancel()
	}
	s.mu.Unlock()
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil || state.Active != id {
			return err
		}
		task, err := tx.GetTask(id)
		if err != nil {
			return err
		}
		state.Aborted = true
		state.Steer = pruneAbortedQueue(state.Steer)
		state.FollowUp = pruneAbortedQueue(state.FollowUp)
		if err := tx.PutDocument(stateDocument, state); err != nil {
			return err
		}
		if err := cancelModelCompaction(tx, task); err != nil {
			return err
		}
		if err := cancelRound(tx, task); err != nil {
			return err
		}
		if _, err := tx.CancelForegroundSubtree(s.conversationID(), context.Canceled.Error()); err != nil {
			return err
		}
		return tx.Cancel(id, context.Canceled.Error())
	})
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, durable.ErrClosed) {
		slog.Warn("durablesession: parked abort failed", "task_id", id, "error", err)
		s.recordHookTrace(trace.Event{
			Kind:      "parked_abort_error",
			Phase:     "abort",
			Status:    "error",
			ErrorKind: err.Error(),
		})
	}
}

func (s *Session) Prompt(ctx context.Context, text string) error {
	return s.PromptMessage(ctx, textMessage("user", text))
}

func (s *Session) PromptMessage(ctx context.Context, message agent.Message) error {
	if err := validatePrompt(message); err != nil {
		return err
	}
	message = transcript.CloneMessage(message)
	return s.run(ctx, &message)
}

// Resume drives the saved task to completion. It succeeds immediately when idle.
func (s *Session) Resume(ctx context.Context) error { return s.run(ctx, nil) }

func (s *Session) begin(ctx context.Context, requiresIdle bool) (*operation, durable.TaskID, error) {
	s.turnAdmissionMu.Lock()
	defer s.turnAdmissionMu.Unlock()
	s.transcriptMu.Lock()
	defer s.transcriptMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return nil, 0, durable.ErrClosed
	case s.active != nil || (requiresIdle && s.pending != 0):
		return nil, 0, sdk.ErrBusy
	case ctx.Err() != nil:
		return nil, 0, ctx.Err()
	}
	life, cancelLife := context.WithCancel(ctx)
	runCtx, cancel := context.WithCancel(life)
	op := &operation{life: life, cancelLife: cancelLife, ctx: runCtx, cancel: cancel, done: make(chan struct{})}
	s.active = op
	return op, s.pending, nil
}

func isSessionAbortCancel(state persistedState, task durable.Task) bool {
	if !state.Aborted {
		return false
	}
	if task.CancelReason != "" && task.CancelReason != context.Canceled.Error() {
		return false
	}
	return task.Error == "" || task.Error == context.Canceled.Error()
}

func isPlainCanceledErr(err error) bool {
	return errors.Is(err, context.Canceled) && err.Error() == context.Canceled.Error()
}

func (s *Session) run(ctx context.Context, input *agent.Message) (err error) {
	op, pending, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	var end agent.Event
	defer func() { err = s.endOperation(op, end, err) }()

	if pending != 0 {
		task, err := s.rt.GetTask(op.ctx, pending)
		if err != nil {
			return err
		}
		if task.Kind == compactionKind {
			end, err = s.resumeManualCompaction(op, task)
			if err != nil || input == nil {
				return err
			}
			s.emit(end)
			end = agent.Event{}
			pending = 0
		} else {
			preState, stateErr := s.readTaskState(op.ctx)
			if stateErr != nil {
				return stateErr
			}
			preAborted := isSessionAbortCancel(preState, task)
			end.Type = agent.EventAgentEnd
			s.emit(agent.Event{Type: agent.EventAgentStart})
			driveErr := s.drive(op, pending)
			if driveErr != nil {
				s.mu.Lock()
				abortedDuringRun := op.aborted
				s.mu.Unlock()
				if !preAborted || abortedDuringRun || op.life.Err() != nil || !isPlainCanceledErr(driveErr) {
					return driveErr
				}
				// A parked generation that was already canceled before this call is now
				// retired. Continue directly when this call supplies new input or when
				// surviving queued input (e.g. onAbort="keep") is ready to run.
				if input == nil {
					hasQueued, qErr := s.hasQueuedInput(op.ctx)
					if qErr != nil {
						return qErr
					}
					if !hasQueued {
						return driveErr
					}
				}
				settledEnd := end
				settledEnd.Error = driveErr.Error()
				s.emit(settledEnd)
				end = agent.Event{}
				pending = 0
			}
		}
	}
	if input == nil {
		if pending != 0 {
			return nil
		}
		hasQueued, qErr := s.hasQueuedInput(op.ctx)
		if qErr != nil || !hasQueued {
			return qErr
		}
		return s.runQueued(op, &end)
	}
	if err := s.ensureSessionStartHook(op.ctx); err != nil {
		return err
	}
	s.mu.Lock()
	request := s.newRequest()
	s.mu.Unlock()
	id, entries, err := s.submit(op.ctx, *input, generationStart{Request: request})
	if err != nil {
		s.releasePin()
		return err
	}
	s.mu.Lock()
	s.pending = id
	s.mu.Unlock()
	if pending == 0 {
		end.Type = agent.EventAgentEnd
		s.emit(agent.Event{Type: agent.EventAgentStart})
	}
	for _, entry := range entries {
		s.publishMessage(entry, entry.Message.Role == "user")
	}
	return s.drive(op, id)
}

func (s *Session) runQueued(op *operation, end *agent.Event) error {
	if err := s.ensureSessionStartHook(op.ctx); err != nil {
		return err
	}
	s.mu.Lock()
	request := s.newRequest()
	s.mu.Unlock()
	id, entries, err := s.submitQueued(op.ctx, generationStart{Request: request})
	if err != nil {
		s.releasePin()
		return err
	}
	if id == 0 {
		s.releasePin()
		return nil
	}
	s.mu.Lock()
	s.pending = id
	s.mu.Unlock()
	end.Type = agent.EventAgentEnd
	s.emit(agent.Event{Type: agent.EventAgentStart})
	for _, entry := range entries {
		s.publishMessage(entry, entry.Message != nil && entry.Message.Role == "user")
	}
	return s.drive(op, id)
}

// TraceID returns the persisted trace identifier for this session, if set.
func (s *Session) TraceID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.traceID
}

func (s *Session) identityContext(ctx context.Context) context.Context {
	id := agent.IdentityFromContext(ctx)
	if id.TraceID == "" {
		id.TraceID = s.TraceID()
	}
	if id.AgentID == "" {
		id.AgentID = s.conversationID()
	}
	id.ToolCallID = ""
	id.IntentID = ""
	return agent.WithIdentity(ctx, id)
}

func (s *Session) submit(ctx context.Context, message agent.Message, start generationStart) (durable.TaskID, []transcript.Entry, error) {
	var id durable.TaskID
	var traceID string
	var sessionID string
	var placements []compactionPlacement
	turnKey := rand.Text()
	entries := incompleteToolResults(s.Messages())
	s.mu.Lock()
	lastSelection := transcript.BranchModel(s.entries, s.head())
	s.mu.Unlock()
	entry := transcript.MessageEntry(message)
	if lastSelection != start.Request.Model {
		entry.Model = start.Request.Model
	}
	entries = append(entries, entry)
	inputHash, err := hashTurnMessage(message)
	if err != nil {
		return 0, nil, err
	}
	err = s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Active != 0 {
			return sdk.ErrBusy
		}
		placements, err = s.placeCompactionWrites(ctx, tx, &state, nil)
		if err != nil {
			return err
		}
		id, err = tx.Submit(durable.Submission{
			Key: turnKey, Kind: generationKind, Version: schemaVersion, Input: start,
		})
		if err != nil {
			return err
		}
		state.Active = id
		if err := s.clearProgress(tx); err != nil {
			return err
		}
		if reqTrace := agent.IdentityFromContext(ctx).TraceID; reqTrace != "" {
			state.TraceID = reqTrace
		} else if state.TraceID == "" {
			state.TraceID = rand.Text()
		}
		if state.SessionID == "" {
			state.SessionID = rand.Text()
		}
		traceID = state.TraceID
		sessionID = state.SessionID
		for i := range entries {
			if err := appendEntry(tx, &state, &entries[i]); err != nil {
				return err
			}
		}
		if _, err := tx.PutSubmission(durable.TurnSubmission{
			ConversationID: durable.RootConversationID,
			TurnKey:        turnKey,
			InputHash:      inputHash,
			GenerationID:   id,
			UserEntryID:    entries[len(entries)-1].ID,
			Status:         durable.SubmissionRunning,
		}); err != nil {
			return err
		}
		return nil
	})
	if err == nil {
		s.mu.Lock()
		s.traceID = traceID
		if sessionID != "" {
			s.sessionID = sessionID
		}
		s.mu.Unlock()
		s.publishCompactionPlacements(placements)
	}
	return id, entries, err
}

func (s *Session) hasQueuedInput(ctx context.Context) (bool, error) {
	state, err := s.readTaskState(ctx)
	if err != nil {
		return false, err
	}
	return len(state.Steer) > 0 || len(state.FollowUp) > 0, nil
}

func (s *Session) submitQueued(ctx context.Context, start generationStart) (durable.TaskID, []transcript.Entry, error) {
	var id durable.TaskID
	var traceID string
	var sessionID string
	var placements []compactionPlacement
	var entries []transcript.Entry
	incomplete := incompleteToolResults(s.Messages())
	s.mu.Lock()
	lastSelection := transcript.BranchModel(s.entries, s.head())
	s.mu.Unlock()
	steering, followUp := s.controls.QueueModes()
	turnKey := rand.Text()
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Active != 0 {
			return sdk.ErrBusy
		}
		var inputs []agent.Message
		switch {
		case len(state.Steer) > 0:
			inputs = takeQueuedMessages(&state.Steer, steering)
		case len(state.FollowUp) > 0:
			inputs = takeQueuedMessages(&state.FollowUp, followUp)
		default:
			return nil
		}
		placements, err = s.placeCompactionWrites(ctx, tx, &state, nil)
		if err != nil {
			return err
		}
		id, err = tx.Submit(durable.Submission{
			Key: turnKey, Kind: generationKind, Version: schemaVersion, Input: start,
		})
		if err != nil {
			return err
		}
		state.Active = id
		if err := s.clearProgress(tx); err != nil {
			return err
		}
		if reqTrace := agent.IdentityFromContext(ctx).TraceID; reqTrace != "" {
			state.TraceID = reqTrace
		} else if state.TraceID == "" {
			state.TraceID = rand.Text()
		}
		if state.SessionID == "" {
			state.SessionID = rand.Text()
		}
		traceID = state.TraceID
		sessionID = state.SessionID
		entries = make([]transcript.Entry, 0, len(incomplete)+len(inputs))
		entries = append(entries, incomplete...)
		for i, input := range inputs {
			entry := transcript.MessageEntry(input)
			if i == 0 && lastSelection != start.Request.Model {
				entry.Model = start.Request.Model
			}
			entries = append(entries, entry)
		}
		for i := range entries {
			if err := appendEntry(tx, &state, &entries[i]); err != nil {
				return err
			}
		}
		userEntryID := ""
		if len(entries) > 0 {
			userEntryID = entries[len(entries)-1].ID
		}
		if _, err := tx.PutSubmission(durable.TurnSubmission{
			ConversationID: durable.RootConversationID,
			TurnKey:        turnKey,
			GenerationID:   id,
			UserEntryID:    userEntryID,
			Status:         durable.SubmissionRunning,
		}); err != nil {
			return err
		}
		return nil
	})
	if err == nil && id != 0 {
		s.mu.Lock()
		s.traceID = traceID
		if sessionID != "" {
			s.sessionID = sessionID
		}
		s.mu.Unlock()
		s.publishCompactionPlacements(placements)
	}
	return id, entries, err
}

func (s *Session) drive(op *operation, id durable.TaskID) error {
	runErr := s.runUntilParkedOrIdle(op.ctx, id)
	s.mu.Lock()
	aborted := op.aborted
	s.mu.Unlock()
	if aborted && op.life.Err() == nil {
		if err := s.markAborted(op.life, id); err != nil {
			return err
		}
		runErr = s.rt.RunForegroundUntilIdle(op.life, compactionKind)
	}
	// An operation can be canceled just after the terminal transaction.
	// Read its receipt with the session's lifetime context while it remains open.
	if op.life.Err() != nil {
		return op.life.Err()
	}
	task, err := s.rt.GetTask(op.life, id)
	if err != nil {
		return errors.Join(runErr, err)
	}
	if !task.Status.Terminal() {
		if runErr != nil {
			return runErr
		}
		return fmt.Errorf("%w: generation %d in %s", durabletool.ErrSessionParked, id, task.Phase)
	}
	if err := s.retire(op.life, task); err != nil {
		return err
	}
	if task.Kind == generationKind && (task.Status == durable.Failed || task.Status == durable.Faulted) && !aborted {
		progress, err := s.Progress(op.life)
		if err != nil && !errors.Is(err, durable.ErrClosed) {
			return errors.Join(runErr, err)
		}
		if progress.RunFailure != nil {
			return progress.RunFailure
		}
	}
	if task.Kind == compactionKind {
		if aborted {
			return context.Canceled
		}
		result, err := readCompactionResult(task)
		if err != nil {
			return err
		}
		if result.EntryID == "" {
			return transcript.ErrNothingToCompact
		}
		return runErr
	}
	switch task.Status {
	case durable.Completed:
		if aborted {
			return context.Canceled
		}
		return runErr
	case durable.Canceled:
		if task.Error == "" || task.Error == context.Canceled.Error() {
			return context.Canceled
		}
		return fmt.Errorf("durable generation %d: %s: %w", id, task.Error, context.Canceled)
	case durable.Failed:
		if aborted || task.Error == context.Canceled.Error() {
			return context.Canceled
		}
		return fmt.Errorf("durable generation %d: %s", id, task.Error)
	default:
		return fmt.Errorf("durable generation %d %s: %s", id, task.Status, task.Error)
	}
}

func (s *Session) retire(ctx context.Context, task durable.Task) error {
	var missing []transcript.Entry
	if task.Kind == generationKind && task.Status != durable.Completed {
		missing = incompleteToolResults(s.Messages())
	}
	var entries []transcript.Entry
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Active == 0 {
			if task.Kind == generationKind {
				if err := settleTurnSubmission(tx, task.ID, turnStatusFromTask(task), task.Error); err != nil {
					return err
				}
				return tx.PutDocument(stateDocument, state)
			}
			return nil
		}
		if state.Active != task.ID {
			return transcript.ErrStoreConflict
		}
		// The scheduler can settle a task between the assistant's tool calls
		// and their results. Close the tool exchange as we clear the generation.
		entries = missing
		for i := range entries {
			if err := appendEntry(tx, &state, &entries[i]); err != nil {
				return err
			}
		}
		if task.Kind == generationKind {
			if err := s.clearLiveProgressTx(tx); err != nil {
				return err
			}
			if err := settleTurnSubmission(tx, task.ID, turnStatusFromTask(task), task.Error); err != nil {
				return err
			}
		}
		if task.Status == durable.Canceled || state.Aborted {
			state.Steer = pruneAbortedQueue(state.Steer)
			state.FollowUp = pruneAbortedQueue(state.FollowUp)
		}
		return tx.PutDocument(stateDocument, state.idle())
	}); err != nil {
		return err
	}
	s.mu.Lock()
	s.pending = 0
	s.inputCalls.Cancel()
	s.mu.Unlock()
	s.releasePin()
	for _, entry := range entries {
		s.publishMessage(entry, false)
	}
	return nil
}

func (s *Session) markAborted(ctx context.Context, id durable.TaskID) error {
	s.mu.Lock()
	if s.pending == id && ctx.Err() == nil {
		s.inputCalls.Cancel()
	}
	s.mu.Unlock()
	return s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil || state.Active != id || state.Aborted {
			return err
		}
		task, err := tx.GetTask(id)
		if err != nil {
			return err
		}
		state.Aborted = true
		state.Steer = pruneAbortedQueue(state.Steer)
		state.FollowUp = pruneAbortedQueue(state.FollowUp)
		if err := tx.PutDocument(stateDocument, state); err != nil {
			return err
		}
		if _, err := tx.CancelForegroundSubtree(s.conversationID(), context.Canceled.Error()); err != nil {
			return err
		}
		if task.Kind == compactionKind || task.Phase == phaseDeferred || task.Phase == phaseRetry {
			return tx.Cancel(id, context.Canceled.Error())
		}
		if err := cancelModelCompaction(tx, task); err != nil {
			return err
		}
		return cancelRound(tx, task)
	})
}

func (s *Session) endOperation(op *operation, event agent.Event, err error) error {
	s.emitMu.Lock()
	defer s.emitMu.Unlock()
	s.transcriptMu.Lock()
	var placements []compactionPlacement
	if err == nil && op.life.Err() == nil {
		placements, err = s.flushIdleCompactionWrites(op.life)
		if err == nil {
			err = s.flushModelSelection(op.life)
		}
	}
	defer close(op.done)
	s.mu.Lock()
	op.cancelLife()
	s.active = nil
	s.mu.Unlock()
	s.transcriptMu.Unlock()
	for _, placement := range placements {
		s.deliver(placement.event())
	}
	if event.Type == "" {
		return err
	}
	if err != nil {
		event.Error = err.Error()
	}
	s.deliver(event)
	return err
}

func (s *Session) Steer(text string) error { return s.enqueue(text, true) }

func (s *Session) FollowUp(text string) error { return s.enqueue(text, false) }

func (s *Session) enqueue(text string, steer bool) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("queued input is empty")
	}
	return s.enqueueMessage(textMessage("user", text), steer, "")
}

func (s *Session) enqueueMessage(message agent.Message, steer bool, onAbort string) error {
	if err := validatePrompt(message); err != nil {
		return err
	}
	message = transcript.CloneMessage(message)
	keep := onAbort == QueueOnAbortKeep

	s.mu.Lock()
	op, id := s.active, s.pending
	if s.closed {
		s.mu.Unlock()
		return durable.ErrClosed
	}
	if !keep && (id == 0 || (op != nil && (op.aborted || op.ctx.Err() != nil))) {
		s.mu.Unlock()
		return sdk.ErrIdle
	}
	parent := context.Background()
	if !keep && op != nil {
		parent = op.ctx
	}
	ctx, done := s.inputCalls.Start(parent)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.inputCalls.Finish(done)
	}()

	if keep {
		return s.rt.Transaction(ctx, func(tx *durable.Tx) error {
			state, err := readState(tx)
			if err != nil {
				return err
			}
			item := QueuedMessage{Message: message, OnAbort: QueueOnAbortKeep}
			if steer {
				state.Steer = append(state.Steer, item)
			} else {
				state.FollowUp = append(state.FollowUp, item)
			}
			return tx.PutDocument(stateDocument, state)
		})
	}

	acceptsInput := func(task durable.Task) bool {
		return task.Kind == generationKind && !task.Status.Terminal() && !task.CancelRequested &&
			(op != nil || task.Phase == phaseToolTasks)
	}
	task, err := s.rt.GetTask(ctx, id)
	if ctx.Err() != nil {
		return sdk.ErrIdle
	}
	if err != nil {
		return err
	}
	if !acceptsInput(task) {
		return sdk.ErrIdle
	}
	err = s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Active != id || state.Aborted {
			return sdk.ErrIdle
		}
		task, err := tx.GetTask(id)
		if err != nil {
			return err
		}
		if !acceptsInput(task) {
			return sdk.ErrIdle
		}
		item := QueuedMessage{Message: message, OnAbort: onAbort}
		if steer {
			state.Steer = append(state.Steer, item)
		} else {
			state.FollowUp = append(state.FollowUp, item)
		}
		return tx.PutDocument(stateDocument, state)
	})
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return sdk.ErrIdle
	}
	return err
}

func (s *Session) publishMessage(entry transcript.Entry, start bool) {
	s.publishTypedMessage(entry, start, "")
}

func (s *Session) publishTypedMessage(entry transcript.Entry, start bool, toolName string) {
	s.mu.Lock()
	s.entries = append(s.entries, entry)
	if visible, included := transcript.ProjectMessage(*entry.Message); included {
		s.messages = append(s.messages, visible)
	}
	s.mu.Unlock()
	event := agent.Event{
		EntryID: entry.ID, Message: entry.Message, ToolName: toolName,
		StopReason: entry.StopReason, Usage: entry.Usage,
	}
	if start {
		event.Type = agent.EventMessageStart
		s.emit(event)
	}
	event.Type = agent.EventMessageEnd
	s.emit(event)
}

func (s *Session) Subscribe(fn func(agent.Event)) func() {
	if fn == nil {
		return func() {}
	}
	l := &listener{fn: fn}
	s.mu.Lock()
	s.listeners = append(s.listeners, l)
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if i := slices.Index(s.listeners, l); i >= 0 {
			s.listeners = slices.Delete(s.listeners, i, i+1)
		}
	}
}

func (s *Session) emit(event agent.Event) {
	s.emitMu.Lock()
	defer s.emitMu.Unlock()
	s.deliver(event)
}

func (s *Session) deliver(event agent.Event) {
	s.mu.Lock()
	listeners := slices.Clone(s.listeners)
	s.mu.Unlock()
	for _, l := range listeners {
		l.fn(transcript.CloneEvent(event))
	}
}

func textMessage(role, text string) agent.Message {
	return agent.Message{Role: role, Content: []agent.Block{{Type: "text", Text: text}}}
}

func validatePrompt(message agent.Message) error {
	if message.Role != "user" || message.ToolCallID != "" || message.IsError {
		return errors.New("prompt must be a user message")
	}
	hasInput := false
	for _, block := range message.Content {
		switch block.Type {
		case "text":
			hasInput = hasInput || strings.TrimSpace(block.Text) != ""
		case "image":
			hasInput = hasInput || (block.MIMEType != "" && block.Data != "")
		default:
			return fmt.Errorf("unsupported prompt block %q", block.Type)
		}
		if len(block.Arguments) > 0 {
			return errors.New("prompt blocks cannot contain tool arguments")
		}
	}
	if !hasInput {
		return errors.New("prompt is empty")
	}
	return nil
}

// admissionCalls tracks SQLite queue admissions through abort and shutdown.
// The session mutex protects registration and snapshots.
type admissionCalls map[chan struct{}]context.CancelFunc

func (calls *admissionCalls) Start(parent context.Context) (context.Context, chan struct{}) {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	if *calls == nil {
		*calls = make(admissionCalls)
	}
	(*calls)[done] = cancel
	return ctx, done
}

func (calls admissionCalls) Finish(done chan struct{}) {
	calls[done]()
	delete(calls, done)
	close(done)
}

func (calls admissionCalls) Cancel() {
	for _, cancel := range calls {
		cancel()
	}
}

// Drained waits for the calls and requests present at the time of the snapshot.
func (calls admissionCalls) Drained(running ...<-chan struct{}) <-chan struct{} {
	for done := range calls {
		running = append(running, done)
	}
	if len(running) == 1 {
		return running[0]
	}
	done := make(chan struct{})
	if len(running) == 0 {
		close(done)
	} else {
		go func() {
			for _, operation := range running {
				<-operation
			}
			close(done)
		}()
	}
	return done
}
