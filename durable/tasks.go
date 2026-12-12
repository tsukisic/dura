package durable

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

const baseTaskColumns = "id, coalesce(owner, 0), conversation_id, kind, version, input, status, phase, checkpoint, park, wake, result, error, held_status"
const taskColumns = baseTaskColumns + ", cancel_requested, cancel_reason, background, restarts"

type storedTask struct {
	Task
	park       park
	heldStatus TaskStatus
}

func scanTask(row interface{ Scan(...any) error }) (storedTask, error) {
	var task storedTask
	var input, checkpoint, parked, wake, result []byte
	err := row.Scan(&task.ID, &task.Owner, &task.ConversationID, &task.Kind, &task.Version, &input,
		&task.Status, &task.Phase, &checkpoint, &parked, &wake, &result, &task.Error, &task.heldStatus,
		&task.CancelRequested, &task.CancelReason, &task.Background, &task.Restarts)
	if errors.Is(err, sql.ErrNoRows) {
		return task, ErrNotFound
	}
	if err != nil {
		return task, err
	}
	task.Input = input
	task.Checkpoint = checkpoint
	task.Result = result
	if parked != nil {
		if err := json.Unmarshal(parked, &task.park); err != nil {
			return task, err
		}
	}
	if wake != nil {
		if err := json.Unmarshal(wake, &task.Wake); err != nil {
			return task, err
		}
	}
	return task, nil
}

// Submit durably admits a task or returns its original ID on a matching retry.
func (r *Runtime) Submit(ctx context.Context, request Submission) (TaskID, error) {
	var id TaskID
	err := r.Transaction(ctx, func(tx *Tx) error {
		var err error
		id, err = tx.Submit(request)
		return err
	})
	if err != nil {
		return 0, err
	}
	return id, nil
}

// Submit stages a root task in this transaction.
func (tx *Tx) Submit(request Submission) (TaskID, error) {
	return tx.submit(0, request)
}

func (tx *Tx) submit(owner TaskID, request Submission) (TaskID, error) {
	if err := tx.check(); err != nil {
		return 0, err
	}
	if owner != 0 && request.Background {
		return 0, errors.New("durable: only root tasks can be submitted in the background")
	}
	conversationID, err := tx.resolveConversation(owner, request.ConversationID)
	if err != nil {
		return 0, err
	}
	input, err := json.Marshal(request.Input)
	if err != nil {
		return 0, err
	}
	if request.Key != "" {
		var id TaskID
		var kind string
		var version int
		var original []byte
		var background bool
		err := tx.row(`SELECT id, kind, version, input, background FROM tasks
			WHERE conversation_id = ? AND coalesce(owner, 0) = ? AND request_key = ? AND request_key <> ''`,
			conversationID, owner, request.Key).
			Scan(&id, &kind, &version, &original, &background)
		switch {
		case err == nil:
			if kind != request.Kind || version != request.Version || background != request.Background || !sameSubmissionInput(input, original) {
				return 0, fmt.Errorf("%w: submission %q", ErrConflict, request.Key)
			}
			return id, nil
		case !errors.Is(err, sql.ErrNoRows):
			return 0, err
		}
	}
	def, ok := tx.runtime.definition(request.Kind, request.Version)
	if !ok {
		return 0, fmt.Errorf("%w: %s v%d", ErrTaskDefinition, request.Kind, request.Version)
	}
	var ownerValue any
	if owner != 0 {
		ownerValue = owner
	}
	result, err := tx.exec(`INSERT INTO tasks (owner, conversation_id, request_key, kind, version, input, status, phase, background)
		VALUES (?, ?, ?, ?, ?, ?, 'pending', ?, ?)`,
		ownerValue, conversationID, request.Key, request.Kind, request.Version, input, def.InitialPhase, request.Background)
	if err != nil {
		return 0, err
	}
	id, err := result.LastInsertId()
	return TaskID(id), err
}

// resolveConversation defaults a submission to the root conversation, and lets
// a child inherit its owner's conversation when the caller names none.
func (tx *Tx) resolveConversation(owner TaskID, requested string) (string, error) {
	if requested != "" {
		return requested, nil
	}
	if owner == 0 {
		return RootConversationID, nil
	}
	var inherited string
	err := tx.row("SELECT conversation_id FROM tasks WHERE id = ?", owner).Scan(&inherited)
	if errors.Is(err, sql.ErrNoRows) {
		return RootConversationID, nil
	}
	if err != nil {
		return "", err
	}
	if inherited == "" {
		return RootConversationID, nil
	}
	return inherited, nil
}

// Submission inputs ignore object member order. Preserve number literals
// exactly so that distinct large integers can never alias the same request.
func sameSubmissionInput(input, stored []byte) bool {
	if bytes.Equal(input, stored) {
		return true
	}
	left, right := jsontext.Value(input).Clone(), jsontext.Value(stored).Clone()
	order := jsontext.ReorderRawObjects(true)
	return left.Format(order) == nil && right.Format(order) == nil && bytes.Equal(left, right)
}

// GetTask returns the committed snapshot of a task.
func (r *Runtime) GetTask(ctx context.Context, id TaskID) (Task, error) {
	if _, err := r.updates(); err != nil {
		return Task{}, err
	}
	task, err := scanTask(r.queryPublished(ctx, "SELECT "+taskColumns+" FROM tasks WHERE id = ?", id))
	if err != nil {
		return Task{}, err
	}
	return task.Task, nil
}

// GetTask reads a task, including any updates made in this transaction.
func (tx *Tx) GetTask(id TaskID) (Task, error) {
	if err := tx.check(); err != nil {
		return Task{}, err
	}
	task, err := scanTask(tx.row("SELECT "+taskColumns+" FROM tasks WHERE id = ?", id))
	if err != nil {
		return Task{}, err
	}
	return task.Task, nil
}

// Wait blocks until a task has a terminal receipt or the context ends.
// A task's failure is reported in the returned Task.
func (r *Runtime) Wait(ctx context.Context, id TaskID) (Task, error) {
	return awaitChange(ctx, r, func(ctx context.Context) (Task, bool, error) {
		task, err := r.GetTask(ctx, id)
		return task, err == nil && task.Status.Terminal(), err
	})
}

// WaitForIdle waits for all foreground work to have terminal receipts.
// Parked and unavailable foreground tasks count as live. Run must drive the
// scheduler separately. Canceling ctx ends only this wait.
func (r *Runtime) WaitForIdle(ctx context.Context) error {
	_, err := awaitChange(ctx, r, func(ctx context.Context) (struct{}, bool, error) {
		var live bool
		err := r.queryPublished(ctx, foregroundTasks+" SELECT EXISTS(SELECT 1 FROM foreground)").Scan(&live)
		return struct{}{}, err == nil && !live, err
	})
	return err
}

// TaskContext supplies the persisted input and commit surface for one phase.
type TaskContext struct {
	shutdown   context.Context
	runtime    *Runtime
	definition TaskDefinition
	ctx        context.Context
	task       Task
	aborting   bool
	background bool

	mu        sync.Mutex
	ended     bool
	committed bool
}

type phaseContextKey struct{}

// Task returns a detached copy of the snapshot reserved for this phase.
func (t *TaskContext) Task() Task {
	task := t.task
	task.Input = bytes.Clone(task.Input)
	task.Checkpoint = bytes.Clone(task.Checkpoint)
	task.Result = bytes.Clone(task.Result)
	if task.Wake != nil {
		wake := *task.Wake
		wake.Value = bytes.Clone(wake.Value)
		wake.Children = append([]TaskID(nil), wake.Children...)
		wake.Tasks = slices.Clone(wake.Tasks)
		task.Wake = &wake
	}
	return task
}

// GetTask returns a committed task snapshot, including a child's receipt.
func (t *TaskContext) GetTask(ctx context.Context, id TaskID) (Task, error) {
	return t.readTask(ctx, id, t.runtime.GetTask)
}

// Wait waits for a task receipt while this phase remains active. Use a durable
// Tx.Wait for owned foreground children. An abort handler can wait here for
// independent background work while keeping its phase active.
func (t *TaskContext) Wait(ctx context.Context, id TaskID) (Task, error) {
	return t.readTask(ctx, id, t.runtime.Wait)
}

func (t *TaskContext) readTask(ctx context.Context, id TaskID, read func(context.Context, TaskID) (Task, error)) (Task, error) {
	t.mu.Lock()
	ended := t.ended
	t.mu.Unlock()
	if ended {
		return Task{}, ErrPhaseEnded
	}
	if err := context.Cause(t.ctx); err != nil {
		return Task{}, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(t.ctx, func() { cancel(context.Cause(t.ctx)) })
	defer stop()
	defer cancel(nil)
	task, err := read(ctx, id)
	if cause := context.Cause(t.ctx); cause != nil {
		return Task{}, cause
	}
	return task, err
}

// Commit atomically applies phase and database changes. A successful state
// transition ends the phase's write access.
func (t *TaskContext) Commit(ctx context.Context, change func(*Tx) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.check(); err != nil {
		return err
	}
	var transitioned bool
	err := t.runtime.Transaction(ctx, func(tx *Tx) error {
		tx.task = t
		if err := tx.requireRunning(t.task.ID); err != nil {
			return err
		}
		if err := change(tx); err != nil {
			return err
		}
		transitioned = tx.next != nil
		return t.ctx.Err()
	})
	if err == nil && transitioned {
		t.committed = true
	}
	return err
}

func (t *TaskContext) check() error {
	if t.ended || t.committed {
		return ErrPhaseEnded
	}
	return context.Cause(t.ctx)
}

type transition struct {
	status TaskStatus
	phase  string
	value  []byte
	park   park
	reason string
}

func (tx *Tx) phaseTx() error {
	if err := tx.check(); err != nil {
		return err
	}
	if tx.task == nil {
		return errors.New("durable: operation requires a phase transaction")
	}
	return nil
}

// Child creates or reuses a child owned by this phase's task.
func (tx *Tx) Child(request Submission) (TaskID, error) {
	if err := tx.phaseTx(); err != nil {
		return 0, err
	}
	if request.Key == "" {
		return 0, errors.New("durable: a child key is required")
	}
	if tx.task.aborting {
		return 0, ErrTaskCanceled
	}
	if err := tx.requireRunning(tx.task.task.ID); err != nil {
		return 0, err
	}
	return tx.submit(tx.task.task.ID, request)
}

func (tx *Tx) setTransition(next transition, value any) error {
	if err := tx.phaseTx(); err != nil {
		return err
	}
	if tx.next != nil {
		return errors.New("durable: only one phase transition is allowed per commit")
	}
	if tx.task.aborting && !next.status.Terminal() {
		return errors.New("durable: abort handlers must commit a terminal outcome")
	}
	if !next.status.Terminal() && tx.task.definition.Phases[next.phase] == nil {
		return fmt.Errorf("%w: unknown phase %q", ErrTaskDefinition, next.phase)
	}
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	next.value = data
	tx.next = &next
	return nil
}

// Checkpoint commits a value and makes the named phase runnable.
func (tx *Tx) Checkpoint(phase string, value any) error {
	return tx.setTransition(transition{status: Pending, phase: phase}, value)
}

// Wait parks at the next phase until all listed direct children settle.
func (tx *Tx) Wait(phase string, value any, children ...TaskID) error {
	if err := tx.phaseTx(); err != nil {
		return err
	}
	if len(children) == 0 {
		return errors.New("durable: a child wait needs at least one child")
	}
	for _, id := range children {
		if err := tx.requireChild(tx.task.task.ID, id); err != nil {
			return err
		}
	}
	return tx.setTransition(transition{
		status: Waiting,
		phase:  phase,
		park:   park{Children: append([]TaskID(nil), children...)},
	}, value)
}

func (tx *Tx) requireChild(parent, id TaskID) error {
	var owner sql.NullInt64
	err := tx.row("SELECT owner FROM tasks WHERE id = ?", id).Scan(&owner)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if !owner.Valid || TaskID(owner.Int64) != parent {
		return fmt.Errorf("durable: task %d is not a direct child of task %d", id, parent)
	}
	return nil
}

// WaitTasks parks until the specified task dependencies settle. WaitAny
// resumes on the first terminal subset. WaitAllSettled waits for every
// dependency. WaitFailFast applies only to direct children and cancels
// remaining children in the set after the first failure, then awaits them.
// An empty dependency set is ready on the next scheduling pass.
func (tx *Tx) WaitTasks(phase string, value any, policy WaitPolicy, on ...TaskID) error {
	if err := tx.phaseTx(); err != nil {
		return err
	}
	switch policy {
	case WaitAllSettled, WaitAny, WaitFailFast:
	default:
		return fmt.Errorf("durable: unknown wait policy %q", policy)
	}
	waiter := tx.task.task.ID
	var targets []TaskID
	for _, id := range on {
		var owner TaskID
		var status TaskStatus
		err := tx.row("SELECT coalesce(owner, 0), status FROM tasks WHERE id = ?", id).Scan(&owner, &status)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("durable: wait target %d: %w", id, ErrNotFound)
		}
		if err != nil {
			return err
		}
		if policy == WaitFailFast && owner != waiter {
			return fmt.Errorf("durable: task %d can wait failFast only on its direct children, got %d", waiter, id)
		}
		if !status.Terminal() && owner != waiter {
			targets = append(targets, id)
		}
	}
	if len(targets) > 0 {
		if err := tx.checkWaitCycle(waiter, targets); err != nil {
			return err
		}
	}
	return tx.setTransition(transition{
		status: Waiting,
		phase:  phase,
		park:   park{On: slices.Clone(on), Policy: policy},
	}, value)
}

func (tx *Tx) checkWaitCycle(waiter TaskID, targets []TaskID) error {
	// Both waiting edges and implicit owner-to-live-child edges can prevent
	// settlement. Read them from the transaction, including its staged edits.
	live, err := tx.liveTasks()
	if err != nil {
		return err
	}
	edges := make(map[TaskID][]TaskID, len(live))
	for _, task := range live {
		if task.Owner != 0 {
			edges[task.Owner] = append(edges[task.Owner], task.ID)
		}
		if task.Status == Waiting && !task.CancelRequested {
			edges[task.ID] = append(edges[task.ID], task.park.waitTargets()...)
		}
	}
	from := make(map[TaskID]TaskID)
	queue := slices.Clone(targets)
	for _, target := range targets {
		from[target] = 0
	}
	for i := 0; i < len(queue); i++ {
		id := queue[i]
		if id == waiter {
			path := []TaskID{waiter}
			for previous := from[id]; previous != 0; previous = from[previous] {
				path = append(path, previous)
			}
			path = append(path, waiter)
			slices.Reverse(path)
			return fmt.Errorf("%w: %v", ErrWaitCycle, path)
		}
		for _, next := range edges[id] {
			if _, visited := from[next]; !visited {
				from[next] = id
				queue = append(queue, next)
			}
		}
	}
	return nil
}

// Sleep parks at the next phase until the deadline or one of the signal keys
// arrives. A zero deadline waits for signals alone.
func (tx *Tx) Sleep(phase string, value any, until time.Time, signals ...string) error {
	if err := tx.phaseTx(); err != nil {
		return err
	}
	if until.IsZero() && len(signals) == 0 {
		return fmt.Errorf("%w: a deadline or signal is required", ErrInvalidSleep)
	}
	if _, err := until.MarshalJSON(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSleep, err)
	}
	for _, key := range signals {
		if key == "" {
			return fmt.Errorf("%w: signal key is empty", ErrInvalidSleep)
		}
		state, _, err := tx.signalState(tx.task.task.ID, key)
		if err != nil {
			return err
		}
		if state == "consumed" || state == "expired" {
			return fmt.Errorf("%w: signal %q already %s", ErrInvalidSleep, key, state)
		}
	}
	return tx.setTransition(transition{
		status: Sleeping,
		phase:  phase,
		park:   park{Until: until, Signals: append([]string(nil), signals...)},
	}, value)
}

// Complete records the task's result. A receipt becomes terminal once all
// its owned children have settled.
func (tx *Tx) Complete(result any) error {
	return tx.setTransition(transition{status: Completed}, result)
}

// Fail records an application failure and an optional partial result.
func (tx *Tx) Fail(reason string, result any) error {
	return tx.setTransition(transition{status: Failed, reason: reason}, result)
}

// Abort records a canceled receipt using the committed cancellation reason.
// It is available from the task's abort handler.
func (tx *Tx) Abort(result any) error {
	if err := tx.phaseTx(); err != nil {
		return err
	}
	if !tx.task.aborting {
		return errors.New("durable: abort outcome requires an abort handler")
	}
	return tx.setTransition(transition{status: Canceled, reason: tx.task.task.CancelReason}, result)
}

func (tx *Tx) applyTransition() error {
	id := tx.task.task.ID
	if err := tx.requireRunning(id); err != nil {
		return err
	}
	next := tx.next
	if next.status.Terminal() {
		return tx.settle(tx.task.task, next.status, next.value, next.reason)
	}
	var parked []byte
	if next.status == Sleeping || next.status == Waiting {
		data, err := json.Marshal(next.park)
		if err != nil {
			return err
		}
		parked = data
	}
	restarts := tx.task.task.Restarts
	if next.status != Pending || next.phase != tx.task.task.Phase || !bytes.Equal(next.value, tx.task.task.Checkpoint) {
		restarts = 0
	}
	_, err := tx.exec(`UPDATE tasks SET status = ?, phase = ?, checkpoint = ?, park = ?, wake = NULL, restarts = ?
		WHERE id = ?`, next.status, next.phase, next.value, parked, restarts, id)
	return err
}

func (tx *Tx) hasLiveChildren(id TaskID) (bool, error) {
	var live bool
	err := tx.row(`SELECT EXISTS(SELECT 1 FROM tasks WHERE owner = ? AND `+liveTask+`)`, id).Scan(&live)
	return live, err
}

func (tx *Tx) settle(task Task, outcome TaskStatus, result []byte, reason string) error {
	id := task.ID
	if outcome != Completed {
		if err := tx.cancelTree(id, reason, true); err != nil {
			return err
		}
	}
	live, err := tx.hasLiveChildren(id)
	if err != nil {
		return err
	}
	status := outcome
	var held TaskStatus
	if live {
		status = Completing
		held = outcome
	}
	_, err = tx.exec(`UPDATE tasks SET status = ?, held_status = ?,
		phase = CASE WHEN ? THEN phase ELSE '' END,
		checkpoint = CASE WHEN ? THEN checkpoint ELSE NULL END,
		park = NULL, wake = NULL, result = ?, error = ?, abort_running = 0,
		restarts = CASE WHEN ? THEN 0 ELSE restarts END WHERE id = ?`,
		status, held, live, live, result, reason, tx.task != nil && id == tx.task.task.ID, id)
	if err != nil {
		return err
	}
	if !status.Terminal() {
		return nil
	}
	if def, ok := tx.runtime.definition(task.Kind, task.Version); ok && def.OnTerminal != nil {
		terminal, err := tx.GetTask(id)
		if err != nil {
			return err
		}
		if err := def.OnTerminal(tx, terminal); err != nil {
			return err
		}
	}
	return tx.retireTaskDocuments(id)
}
