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
	"github.com/tsukisic/dura/internal/procmanager"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

type conversationExecution struct {
	convID             string
	autoCompaction     sdk.AutoCompactionConfig
	controls           *sdk.Controls
	pin                *pinnedTools
	entries            []transcript.Entry
	messages           []agent.Message
	detachSummaryRetry func()
	transcriptMu       sync.Mutex
}

// Session projects one conversation. Only the root owns the runtime, child
// registry, notification dispatcher, and background scheduler.
type Session struct {
	conversationExecution
	rt              *durable.Runtime
	path            string
	cwd             string
	root            *Session
	maxTurns        int
	childCloser     func() error
	childResolver   ChildResolver
	slotAcquire     func(context.Context) (func(), error)
	onChildSettleTx func(*durable.Tx, durable.TurnSubmission, string) error
	onChildSettled  func(durable.TurnSubmission, string)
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
	subagentHooks       []*subagentHookEntry
	model               string
	baseModel           string
	system              string
	catalog             map[string]toolBinding
	specs               []declaredTool
	toolCleanup         map[durable.TaskID]error
	pending             durable.TaskID
	retiredMessages     []transcript.Entry // committed tool results awaiting foreground event delivery
	traceID             string
	active              *operation
	closed              bool

	listeners       []*listener
	emitMu          sync.Mutex
	turnAdmissionMu sync.Mutex
	live            liveProgressState
	lifeCtx         context.Context
	cancelLife      context.CancelFunc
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
	skipIdleFlush     bool
	compactionStarted durable.TaskID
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
	if config.Provider == nil {
		return nil, errors.New("durable session requires a provider")
	}
	if err := config.AutoCompaction.Validate(); err != nil {
		return nil, err
	}
	return config.ExecutionControls()
}

func openSession(ctx context.Context, path string, config sdk.Config, opts Options, openRuntime func() (*durable.Runtime, error)) (opened *Session, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	controls, err := executionControls(config)
	if err != nil {
		return nil, err
	}
	s := &Session{
		path: path, cwd: config.CWD, provider: config.Provider, model: config.Model, baseModel: config.Model,
		system:                config.System,
		conversationExecution: conversationExecution{autoCompaction: config.AutoCompaction, controls: controls},
		hooks:                 opts.Hooks, traceRec: opts.Trace, testHook: opts.TestHook,
		childResolver:   opts.ChildResolver,
		slotAcquire:     opts.SlotAcquire,
		onChildSettleTx: opts.OnChildSettleTx,
		onChildSettled:  opts.OnChildSettled,
		children:        make(map[string]*Session),
		childInitMu:     make(map[string]*sync.Mutex),
	}
	if _, err := s.SetTools(config.Tools); err != nil {
		return nil, err
	}
	rt, err := openRuntime()
	if err != nil {
		return nil, err
	}
	s.rt = rt
	// The Open deadline governs startup only. Gates also wake after Open returns.
	s.lifeCtx, s.cancelLife = context.WithCancel(context.WithoutCancel(ctx))
	defer func() {
		if opened == nil {
			s.cancelLife()
		}
	}()
	err = rt.Register(durable.TaskDefinition{
		Kind: generationKind, Version: schemaVersion, InitialPhase: phasePrepare,
		Phases: map[string]durable.PhaseFunc{
			phasePrepare:    s.routePhase((*Session).prepare),
			phaseModel:      s.routePhase((*Session).generate),
			phaseAdvance:    s.routePhase((*Session).advance),
			phaseCompaction: s.routePhase((*Session).afterModelCompaction),
			phaseToolTasks:  s.routePhase((*Session).finishToolTasks),
			phaseRetry:      s.routePhase((*Session).retryModelPhase),
		},
		Abort:      abortGeneration,
		OnTerminal: s.settleGenerationTx,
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
	if err == nil {
		err = s.restoreConversation(ctx)
	}
	if err != nil {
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
	if s.isChild() {
		return s.evictChild(s.conversationID(), s)
	}
	_, err := s.closeSession(false)
	return err
}

// CloseRetainingOwnership suspends an active generation, waits for it, and
// closes SQLite while retaining the exact .dura-owner.lock FD as a fresh
// unconsumed *durable.OwnerHandle (zero cross-process unlock gap).
func (s *Session) CloseRetainingOwnership() (*durable.OwnerHandle, error) {
	if s.isChild() {
		return nil, errors.New("durablesession: only the root session owns the runtime")
	}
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
		processTool := s.catalog["bash_io"].tool
		if active != nil {
			active.cancelLife()
		}
		s.mu.Unlock()
		if active != nil {
			<-active.done
		}
		<-inputDone
		s.cancelLife()
		s.releasePin()
		if closer, ok := processTool.(interface {
			CloseSessionProcesses(context.Context, string) error
		}); ok {
			if bg != nil {
				<-bg.done
			}
			s.closeErr = closer.CloseSessionProcesses(context.WithoutCancel(s.lifeCtx), s.SessionID())
		}
		var rtCloseErr error
		if retainOwner {
			retained, rtCloseErr = s.rt.CloseRetainingOwnership()
		} else {
			rtCloseErr = s.rt.Close()
		}
		s.closeErr = errors.Join(s.closeErr, rtCloseErr)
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
		state, err := s.readStateTx(tx)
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
			return s.putStateTx(tx, state)
		}
		if state.Active != 0 || state.head() != head {
			return transcript.ErrStoreConflict
		}
		state.NextModel = ""
		return s.appendEntryTx(tx, &state, &entry)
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
		state, err := s.readStateTx(tx)
		if err != nil || state.Active != 0 || state.NextModel == "" {
			return err
		}
		entry.Model = state.NextModel
		state.NextModel = ""
		return s.appendEntryTx(tx, &state, &entry)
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
	if err == nil && task.Phase == phaseRetry {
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
		state, err := s.readStateTx(tx)
		if err != nil || state.Active != id {
			return err
		}
		task, err := tx.GetTask(id)
		if err != nil {
			return err
		}
		state.Aborted = true
		if err := withdrawQueuedInputs(tx, s.conversationID(), &state, "aborted"); err != nil {
			return err
		}
		if err := s.putStateTx(tx, state); err != nil {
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
		trace.RecordEvent(s.observeStep(ctx, id, trace.Event{}), nil, trace.Event{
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
	return s.run(ctx, &message, nil)
}

// Resume drives the saved task to completion. It succeeds immediately when idle.
func (s *Session) Resume(ctx context.Context) error { return s.run(ctx, nil, nil) }

// ResumeWithQueuedTurn resumes the active generation and drains queued input.
// Before driving each newly admitted generation it gives the host the primary
// turn key. A callback failure leaves the admitted generation recoverable.
func (s *Session) ResumeWithQueuedTurn(ctx context.Context, beforeDrive func(context.Context, string) error) error {
	return s.run(ctx, nil, beforeDrive)
}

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

func (s *Session) run(ctx context.Context, input *agent.Message, beforeDrive func(context.Context, string) error) (err error) {
	op, pending, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	var end agent.Event
	defer func() { err = s.endOperation(op, end, err) }()

	// started tracks whether this operation already emitted EventAgentStart for
	// the generation it is driving; the whole operation shares one start/end pair.
	var started bool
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
		} else {
			preState, stateErr := s.readTaskState(op.ctx)
			if stateErr != nil {
				return stateErr
			}
			preAborted := isSessionAbortCancel(preState, task)
			end.Type = agent.EventAgentEnd
			started = true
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
				started = false
			}
		}
	}
	// Each admitted generation decides its own receipt: a root follow-up left in
	// the inbox by a completed generation is never settled together with it.
	// Drain the queue into a fresh generation per admitted batch so one failure
	// cannot retroactively fail an answer that already completed.
	for {
		if input == nil {
			hasQueued, qErr := s.hasQueuedInput(op.ctx)
			if qErr != nil {
				return qErr
			}
			if !hasQueued {
				return nil
			}
		}
		if err := s.ensureSessionStartHook(op.ctx); err != nil {
			return err
		}
		s.mu.Lock()
		request := s.newRequest()
		s.mu.Unlock()
		sub, entries, submitErr := s.submitRoot(op.ctx, input, generationStart{Request: request})
		id := sub.GenerationID
		if submitErr != nil || id == 0 {
			s.releasePin()
			return submitErr
		}
		input = nil
		s.mu.Lock()
		s.pending = id
		s.mu.Unlock()
		if !started {
			started = true
			end.Type = agent.EventAgentEnd
			s.emit(agent.Event{Type: agent.EventAgentStart})
		}
		for _, entry := range entries {
			s.emitMessage(entry, entry.Message != nil && entry.Message.Role == "user", "")
		}
		if beforeDrive != nil {
			if err := beforeDrive(op.ctx, sub.TurnKey); err != nil {
				return err
			}
		}
		if err := s.drive(op, id); err != nil {
			return err
		}
	}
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
	return agent.WithIdentity(procmanager.WithRootID(ctx, s.Root().SessionID()), id)
}

func (s *Session) hasQueuedInput(ctx context.Context) (bool, error) {
	state, err := s.readTaskState(ctx)
	if err != nil {
		return false, err
	}
	return state.hasQueuedInput(), nil
}

func (s *Session) submitRoot(ctx context.Context, message *agent.Message, start generationStart) (durable.TurnSubmission, []transcript.Entry, error) {
	var (
		admitted  durable.TurnSubmission
		res       inboxResult
		entries   []transcript.Entry
		inputHash string
		err       error
	)
	if message != nil {
		if inputHash, err = hashTurnMessage(*message); err != nil {
			return durable.TurnSubmission{}, nil, err
		}
	}
	incomplete := incompleteToolResults(s.Messages())
	s.mu.Lock()
	lastSelection := transcript.BranchModel(s.entries, s.head())
	s.mu.Unlock()
	opts := inboxOptions{Boundary: boundaryAdmitInput}
	if message == nil {
		steering, followUp := s.controls.QueueModes()
		opts = inboxOptions{Boundary: boundaryAdmitQueued, SteeringMode: steering, FollowUpMode: followUp}
	}
	err = s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := s.readStateTx(tx)
		if err != nil {
			return err
		}
		if state.Active != 0 {
			return sdk.ErrBusy
		}
		if res, err = placeInbox(ctx, tx, s.conversationID(), &state, opts); err != nil {
			return err
		}
		var inputs []agent.Message
		if message != nil {
			inputs = []agent.Message{*message}
		} else {
			if len(res.Selected) == 0 {
				return nil
			}
			for _, item := range res.Selected {
				inputs = append(inputs, item.Input.Message)
			}
		}
		entries = append(make([]transcript.Entry, 0, len(incomplete)+len(inputs)), incomplete...)
		for i, input := range inputs {
			entry := transcript.MessageEntry(input)
			if i == 0 && lastSelection != start.Request.Model {
				entry.Model = start.Request.Model
			}
			entries = append(entries, entry)
		}
		submission := durable.TurnSubmission{ConversationID: s.conversationID(), TurnKey: rand.Text(), InputHash: inputHash}
		if len(res.Selected) > 0 {
			submission, err = queuedReceipt(tx, s.conversationID(), res.Selected[len(res.Selected)-1])
			if err != nil {
				return err
			}
		}
		sub, err := s.admitSubmission(tx, &state, admission{
			submission: submission, queued: res.Selected, start: start, entries: entries,
			traceID: agent.IdentityFromContext(ctx).TraceID,
		})
		if err != nil {
			return err
		}
		admitted = sub
		s.cacheAdmittedTx(tx, state, res.Placements, entries)
		return nil
	})
	if err == nil && admitted.GenerationID != 0 {
		s.emitCompactionPlacements(res.Placements)
	}
	return admitted, entries, err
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
	if task.Kind == compactionKind {
		if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
			state, err := s.readStateTx(tx)
			if err != nil || state.Active == 0 {
				return err
			}
			if state.Active != task.ID {
				return transcript.ErrStoreConflict
			}
			if task.Status == durable.Canceled || state.Aborted {
				if err := withdrawQueuedInputs(tx, s.conversationID(), &state, "aborted"); err != nil {
					return err
				}
			}
			return s.putStateTx(tx, state.idle())
		}); err != nil {
			return err
		}
	}
	s.retireProjection(task.ID)
	return nil
}

func (s *Session) retireProjection(id durable.TaskID) {
	s.mu.Lock()
	if s.pending != id {
		s.mu.Unlock()
		return
	}
	s.pending = 0
	s.inputCalls.Cancel()
	entries := s.retiredMessages
	s.retiredMessages = nil
	s.mu.Unlock()
	s.releasePin()
	for _, entry := range entries {
		s.emit(agent.Event{Type: agent.EventMessageEnd, EntryID: entry.ID, Message: entry.Message})
	}
}

func (s *Session) markAborted(ctx context.Context, id durable.TaskID) error {
	s.mu.Lock()
	if s.pending == id && ctx.Err() == nil {
		s.inputCalls.Cancel()
	}
	s.mu.Unlock()
	return s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := s.readStateTx(tx)
		if err != nil || state.Active != id || state.Aborted {
			return err
		}
		task, err := tx.GetTask(id)
		if err != nil {
			return err
		}
		state.Aborted = true
		if err := withdrawQueuedInputs(tx, s.conversationID(), &state, "aborted"); err != nil {
			return err
		}
		if err := s.putStateTx(tx, state); err != nil {
			return err
		}
		if _, err := tx.CancelForegroundSubtree(s.conversationID(), context.Canceled.Error()); err != nil {
			return err
		}
		if task.Kind == compactionKind || task.Phase == phaseRetry {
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
	if err == nil && op.life.Err() == nil && !op.skipIdleFlush {
		placements, err = s.flushIdleWrites(op.life)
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
	mode := inboxFollowUp
	if steer {
		mode = inboxSteer
	}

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
			state, err := s.readStateTx(tx)
			if err != nil {
				return err
			}
			return enqueueInput(tx, s.conversationID(), &state, mode, QueuedMessage{Message: message, OnAbort: onAbort})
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
		state, err := s.readStateTx(tx)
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
		return enqueueInput(tx, s.conversationID(), &state, mode, QueuedMessage{Message: message, OnAbort: onAbort})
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
	s.emitMessage(entry, start, toolName)
}

func (s *Session) emitMessage(entry transcript.Entry, start bool, toolName string) {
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

// EmitEvent publishes an event to the root session's subscribers. Callers use
// it for events that are not produced by a turn (such as subagent lifecycle
// transitions) and must only call it after the transaction that produced the
// event committed: emitting while a SQLite transaction is open would let
// observers observe state the write has not committed yet.
func (s *Session) EmitEvent(event agent.Event) {
	s.Root().emit(event)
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
