package durablesession

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/internal/userinput"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/sdk/durabletool"
	"github.com/tsukisic/gopi/session"
)

type Session struct {
	rt             *durable.Runtime
	autoCompaction session.AutoCompactionConfig
	controls       *session.Controls

	mu                  sync.Mutex
	provider            agent.Provider
	providerDone        chan struct{}
	inputCalls          userinput.Calls
	backgroundProviders map[chan struct{}]struct{}
	backgroundDone      chan error
	detachSummaryRetry  func()
	model               string
	baseModel           string
	system              string
	catalog             map[string]toolBinding
	specs               []declaredTool
	pin                 *pinnedTools
	toolCleanup         map[durable.TaskID]error
	entries             []session.Entry
	messages            []agent.Message
	pending             durable.TaskID
	active              *operation
	closed              bool

	listeners    []*listener
	emitMu       sync.Mutex
	transcriptMu sync.Mutex
	closeOnce    sync.Once
	closeErr     error
}

type operation struct {
	life              context.Context
	cancelLife        context.CancelFunc
	ctx               context.Context
	cancel            context.CancelFunc
	cancelTools       context.CancelFunc
	done              chan struct{}
	aborted           bool
	compactionStarted durable.TaskID
	deferredTurnOpen  bool
	modelAttemptEnded bool
}

type listener struct{ fn func(agent.Event) }

var _ sdk.Conversation = (*Session)(nil)

// Open opens a SQLite session and loads its committed transcript.
func Open(ctx context.Context, path string, config session.Config) (*Session, error) {
	return openSession(ctx, config, Options{}, func() (*durable.Runtime, error) {
		return durable.Open(path)
	})
}

// OpenMemory creates an isolated SQLite session for the lifetime of the session.
func OpenMemory(ctx context.Context, config session.Config) (*Session, error) {
	return openSession(ctx, config, Options{}, durable.OpenMemory)
}

func openSession(ctx context.Context, config session.Config, opts Options, openRuntime func() (*durable.Runtime, error)) (*Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if config.Provider == nil || strings.TrimSpace(config.Model) == "" {
		return nil, errors.New("durable session requires a provider and model")
	}
	if err := config.AutoCompaction.Validate(); err != nil {
		return nil, err
	}
	controls, err := config.ExecutionControls()
	if err != nil {
		return nil, err
	}
	s := &Session{provider: config.Provider, model: config.Model, baseModel: config.Model, system: config.System, autoCompaction: config.AutoCompaction, controls: controls}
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
			phasePrepare: s.prepare, phaseModel: s.generate, phaseTools: s.runTool, phaseAdvance: s.advance,
			phaseCompaction: s.afterModelCompaction,
			phaseToolTasks:  s.finishToolTasks,
			phaseDeferred:   s.pollDeferred,
		},
		Abort: s.abortGeneration,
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
	}
	if err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	if err := s.restoreProgress(ctx); err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	projection, err := s.openHistory(ctx)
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
	if err := s.startBackgroundScheduler(ctx); err != nil {
		return nil, errors.Join(err, rt.Close())
	}
	s.detachSummaryRetry = s.controls.OnRetryInterrupted(s.interruptSummaryRetries)
	return s, nil
}

// Close suspends an active generation, waits for it, and closes SQLite.
func (s *Session) Close() error {
	s.closeOnce.Do(func() {
		s.detachSummaryRetry()
		s.mu.Lock()
		s.closed = true
		s.inputCalls.Cancel()
		inputDone := s.inputCalls.Drained()
		active := s.active
		if active != nil {
			active.cancelLife()
		}
		s.mu.Unlock()
		if active != nil {
			<-active.done
		}
		<-inputDone
		s.releasePin()
		s.closeErr = s.rt.Close()
		if s.backgroundDone != nil {
			if err := <-s.backgroundDone; !errors.Is(err, context.Canceled) && !errors.Is(err, durable.ErrClosed) {
				s.closeErr = errors.Join(s.closeErr, err)
			}
		}
	})
	return s.closeErr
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
	recorded := session.BranchModel(s.entries, head)
	deferSelection := s.active != nil || s.pending != 0
	if s.model == model && recorded == model {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	entry := session.Entry{Type: session.EntryBranch, Model: model}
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
			return session.ErrStoreConflict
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
	entry := session.Entry{Type: session.EntryBranch}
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

func (s *Session) Messages() []agent.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	messages := make([]agent.Message, len(s.messages))
	for i, message := range s.messages {
		messages[i] = cloneMessage(message)
	}
	return messages
}

// Abort requests cancellation. The active Prompt or Resume returns after settlement.
func (s *Session) Abort() {
	s.mu.Lock()
	op, id := s.active, s.pending
	if op == nil {
		s.mu.Unlock()
		return
	}
	op.aborted = true
	s.inputCalls.Cancel()
	if op.cancelTools != nil {
		op.cancelTools()
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	// A round with independent tool tasks can cancel those tasks while the
	// scheduler is running, so their cleanup can use the live scheduler.
	task, err := s.rt.GetTask(op.life, id)
	if err == nil && task.Phase == phaseDeferred {
		// Persist the abort before interrupting the timed wait.
		_ = s.markAborted(op.life, id)
	}
	if err == nil && task.Phase == phaseToolTasks && s.markAborted(op.life, id) == nil {
		return
	}
	op.cancel()
}

// toolContext lets Abort stop tool bodies while the phase records receipts.
func (s *Session) toolContext(ctx context.Context, aborted bool) (context.Context, func()) {
	toolCtx, cancel := context.WithCancel(ctx)
	s.mu.Lock()
	op := s.active
	op.cancelTools = cancel
	if aborted || op.aborted {
		cancel()
	}
	s.mu.Unlock()
	return toolCtx, func() {
		s.mu.Lock()
		op.cancelTools = nil
		if op.aborted {
			// Fall back to the normal abort settlement if it raced the commit.
			op.cancel()
		}
		s.mu.Unlock()
		cancel()
	}
}

func (s *Session) Prompt(ctx context.Context, text string) error {
	return s.PromptMessage(ctx, textMessage("user", text))
}

func (s *Session) PromptMessage(ctx context.Context, message agent.Message) error {
	if err := validatePrompt(message); err != nil {
		return err
	}
	message = cloneMessage(message)
	return s.run(ctx, &message)
}

// Resume drives the saved task to completion. It succeeds immediately when idle.
func (s *Session) Resume(ctx context.Context) error { return s.run(ctx, nil) }

func (s *Session) begin(ctx context.Context, editHistory bool) (*operation, durable.TaskID, error) {
	s.transcriptMu.Lock()
	defer s.transcriptMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed:
		return nil, 0, durable.ErrClosed
	case s.active != nil || (editHistory && s.pending != 0):
		return nil, 0, session.ErrBusy
	case ctx.Err() != nil:
		return nil, 0, ctx.Err()
	}
	life, cancelLife := context.WithCancel(ctx)
	runCtx, cancel := context.WithCancel(life)
	op := &operation{life: life, cancelLife: cancelLife, ctx: runCtx, cancel: cancel, done: make(chan struct{})}
	s.active = op
	return op, s.pending, nil
}

func (s *Session) run(ctx context.Context, input *agent.Message) (err error) {
	op, pending, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	if input == nil && pending == 0 {
		return s.endOperation(op, agent.Event{}, nil)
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
			end.Type = agent.EventAgentEnd
			s.emit(agent.Event{Type: agent.EventAgentStart})
			if err := s.drive(op, pending); err != nil {
				return err
			}
		}
	}
	if input == nil {
		return nil
	}
	s.mu.Lock()
	pin, request := s.newRequest()
	s.mu.Unlock()
	selectedModel := request.Model
	modelRequest := request.modelRequest(nil)
	message, patch, err := session.PrepareUserRequest(op.ctx, pin.provider, *input, modelRequest)
	if err == nil {
		request.Model, err = agent.SelectModel(pin.provider, request.Model, patch.Model, patch.Thinking)
	}
	if err == nil && (patch.Model != nil || patch.Thinking != nil) {
		request.ModelRouteVersion = agent.ModelRouteVersion(pin.provider, request.Model)
	}
	if err == nil {
		request.Tools, err = agent.SelectTools(request.Tools, patch.ActiveTools, func(tool declaredTool) string { return tool.Spec.Name })
	}
	if err != nil {
		s.releasePin()
		return err
	}
	start := generationStart{Request: request, SystemPrompt: patch.SystemPrompt}
	id, entries, err := s.submit(op.ctx, append([]agent.Message{message}, patch.Messages...), start, selectedModel)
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

func (s *Session) submit(ctx context.Context, messages []agent.Message, start generationStart, selectedModel string) (durable.TaskID, []session.Entry, error) {
	var id durable.TaskID
	var placements []compactionPlacement
	entries := incompleteToolResults(s.Messages())
	s.mu.Lock()
	lastSelection := session.BranchModel(s.entries, s.head())
	s.mu.Unlock()
	for i, message := range messages {
		entry := messageEntry(message)
		if i == 0 && lastSelection != selectedModel {
			entry.Model = selectedModel
		}
		entries = append(entries, entry)
	}
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Active != 0 {
			return session.ErrBusy
		}
		placements, err = s.placeCompactionWrites(ctx, tx, &state, nil)
		if err != nil {
			return err
		}
		id, err = tx.Submit(durable.Submission{
			Key: rand.Text(), Kind: generationKind, Version: schemaVersion, Input: start,
		})
		if err != nil {
			return err
		}
		state.Active = id
		for i := range entries {
			if err := appendEntry(tx, &state, &entries[i]); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		s.publishCompactionPlacements(placements)
	}
	return id, entries, err
}

func (s *Session) drive(op *operation, id durable.TaskID) error {
	runErr := s.runDeferredUntilIdle(op.ctx, id)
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
	if task.Kind == compactionKind {
		if aborted {
			return context.Canceled
		}
		result, err := readCompactionResult(task)
		if err != nil {
			return err
		}
		if result.EntryID == "" {
			return session.ErrNothingToCompact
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
	var missing []session.Entry
	if task.Kind == generationKind && task.Status != durable.Completed {
		missing = incompleteToolResults(s.Messages())
	}
	var entries []session.Entry
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil || state.Active == 0 {
			return err
		}
		if state.Active != task.ID {
			return session.ErrStoreConflict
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
			if err := clearProgress(tx); err != nil {
				return err
			}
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
		if task.Kind == compactionKind || task.Phase == phaseDeferred {
			return tx.Cancel(id, context.Canceled.Error())
		}
		if err := cancelModelCompaction(tx, task); err != nil {
			return err
		}
		if err := cancelRound(tx, task); err != nil {
			return err
		}
		state.Aborted = true
		return tx.PutDocument(stateDocument, state)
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
	return s.enqueueMessage(textMessage("user", text), steer)
}

func (s *Session) enqueueMessage(message agent.Message, steer bool) error {
	if err := validatePrompt(message); err != nil {
		return err
	}
	s.mu.Lock()
	op, id := s.active, s.pending
	if s.closed {
		s.mu.Unlock()
		return durable.ErrClosed
	}
	if id == 0 || (op != nil && (op.aborted || op.ctx.Err() != nil)) {
		s.mu.Unlock()
		return session.ErrIdle
	}
	parent := context.Background()
	if op != nil {
		parent = op.ctx
	}
	provider := s.provider
	ctx, done := s.inputCalls.Start(parent)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.inputCalls.Finish(done)
	}()

	acceptsInput := func(task durable.Task) bool {
		return task.Kind == generationKind && !task.Status.Terminal() && !task.CancelRequested &&
			(op != nil || task.Phase == phaseToolTasks)
	}
	task, err := s.rt.GetTask(ctx, id)
	if ctx.Err() != nil {
		return session.ErrIdle
	}
	if err != nil {
		return err
	}
	if !acceptsInput(task) {
		return session.ErrIdle
	}
	message, err = userinput.Transform(ctx, provider, message, validatePrompt)
	if ctx.Err() != nil {
		return session.ErrIdle
	}
	if err != nil {
		return err
	}
	err = s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Active != id || state.Aborted {
			return session.ErrIdle
		}
		task, err := tx.GetTask(id)
		if err != nil {
			return err
		}
		if !acceptsInput(task) {
			return session.ErrIdle
		}
		if steer {
			state.Steer = append(state.Steer, message)
		} else {
			state.FollowUp = append(state.FollowUp, message)
		}
		return tx.PutDocument(stateDocument, state)
	})
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return session.ErrIdle
	}
	return err
}

func (s *Session) publishMessage(entry session.Entry, start bool) {
	s.publishTypedMessage(entry, start, "")
}

func (s *Session) publishTypedMessage(entry session.Entry, start bool, toolName string) {
	s.mu.Lock()
	s.entries = append(s.entries, entry)
	if visible, included := session.ProjectMessage(*entry.Message); included {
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
		l.fn(cloneEvent(event))
	}
}

func cloneMessage(message agent.Message) agent.Message {
	message.Content = slices.Clone(message.Content)
	for i := range message.Content {
		message.Content[i] = cloneBlock(message.Content[i])
	}
	return message
}

func cloneBlock(block agent.Block) agent.Block {
	block.Arguments = slices.Clone(block.Arguments)
	block.ToolPreview = slices.Clone(block.ToolPreview)
	return block
}

func cloneEvent(event agent.Event) agent.Event {
	event.ToolPreview = slices.Clone(event.ToolPreview)
	if event.Block != nil {
		block := cloneBlock(*event.Block)
		event.Block = &block
	}
	if event.Message != nil {
		message := cloneMessage(*event.Message)
		event.Message = &message
	}
	if event.Usage != nil {
		usage := *event.Usage
		event.Usage = &usage
	}
	return event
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
