package durablesession

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/procmanager"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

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
