package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"modernc.org/sqlite"
)

// Run drives the scheduler until ctx ends, Close stops it, or a storage
// operation fails. Application failures are recorded on the affected tasks.
func (r *Runtime) Run(ctx context.Context) error {
	return r.run(ctx, scheduleAll, false, nil, nil)
}

// RunUntilIdle runs all currently ready phases and returns when the remaining
// tasks are parked or have unavailable definitions.
func (r *Runtime) RunUntilIdle(ctx context.Context) error {
	return r.run(ctx, scheduleAll, true, nil, nil)
}

// RunBackground drives background roots and their descendants until canceled.
// It can run alongside RunForegroundUntilIdle.
func (r *Runtime) RunBackground(ctx context.Context) error {
	return r.run(ctx, scheduleBackground, false, nil, nil)
}

// RunForegroundUntilIdle drives foreground work until it is parked. Timed
// sleeps for the listed task kinds keep the scheduler running until due.
func (r *Runtime) RunForegroundUntilIdle(ctx context.Context, waitForTimedKinds ...string) error {
	return r.run(ctx, scheduleForeground, true, waitForTimedKinds, nil)
}

// RunForegroundUntilBlocked drives ready foreground work and reports why id
// stopped. Only matching timers in the target's dependency graph keep it running.
func (r *Runtime) RunForegroundUntilBlocked(ctx context.Context, id TaskID, waitForTimedKinds ...string) (ForegroundStop, error) {
	stop := ForegroundStop{Task: Task{ID: id}}
	err := r.run(ctx, scheduleForeground, true, waitForTimedKinds, &stop)
	return stop, err
}

type scheduleScope uint8

const (
	scheduleAll scheduleScope = iota
	scheduleForeground
	scheduleBackground
)

func (scope scheduleScope) includes(background bool) bool {
	return scope == scheduleAll || (scope == scheduleBackground) == background
}

func (r *Runtime) run(ctx context.Context, scope scheduleScope, untilIdle bool, timedKinds []string, stop *ForegroundStop) (runErr error) {
	r.mu.Lock()
	run := &r.foregroundRun
	if scope == scheduleBackground {
		run = &r.backgroundRun
	}
	switch {
	case r.closed:
		r.mu.Unlock()
		return ErrClosed
	case run.done != nil || (scope == scheduleAll && r.backgroundRun.done != nil) ||
		(scope == scheduleBackground && r.foregroundRun.scope == scheduleAll && r.foregroundRun.done != nil):
		r.mu.Unlock()
		return ErrRunning
	}
	ctx, cancel := context.WithCancel(ctx)
	run.stop, run.done, run.scope = cancel, make(chan struct{}), scope
	r.mu.Unlock()
	var workers sync.WaitGroup
	var workerErr error
	defer func() {
		stopping := ctx.Err()
		cancel()
		workers.Wait()
		var stopErr error
		switch {
		case workerErr != nil:
			runErr = workerErr
		case runErr == nil || stopping != nil:
			if stopping != nil {
				runErr = stopping
			}
			stopErr = r.transaction(context.Background(), func(tx *Tx) error {
				return tx.resetRunningScope(false, scope)
			}, true)
			if stopErr != nil {
				runErr = errors.Join(runErr, stopErr)
			}
		}
		r.mu.Lock()
		run.err = stopErr
		close(run.done)
		run.done, run.stop = nil, nil
		r.mu.Unlock()
	}()

	var last TaskID
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		changed, err := r.updates()
		if err != nil {
			return err
		}
		task, worked, deadline, timedWait, err := r.reserve(ctx, last, scope, timedKinds, stop)
		if err != nil {
			return err
		}
		if task != nil {
			last = task.task.ID
			phaseCtx, stopPhase := context.WithCancelCause(ctx)
			task.shutdown = ctx
			task.ctx = context.WithValue(phaseCtx, phaseContextKey{}, task)
			r.mu.Lock()
			r.active[task.task.ID] = activePhase{cancel: stopPhase, aborting: task.aborting, background: task.background, concurrent: task.definition.Concurrent}
			r.mu.Unlock()
			workers.Add(1)
			go func() {
				defer workers.Done()
				err := task.invoke(ctx)
				stopPhase(nil)
				r.mu.Lock()
				defer r.mu.Unlock()
				delete(r.active, task.task.ID)
				if err != nil && ctx.Err() == nil {
					workerErr = err
					cancel()
				}
				if !r.closed {
					r.notifyLocked()
				}
			}()
		}
		if worked {
			continue
		}
		r.mu.Lock()
		active := false
		for _, phase := range r.active {
			active = active || scope.includes(phase.background)
		}
		r.mu.Unlock()
		if untilIdle && !active && !timedWait {
			// A phase may have committed and exited since reserve checked it.
			select {
			case <-changed:
				continue
			default:
			}
			if stop != nil && stop.Reason == ForegroundInternal {
				stop.Changed = changed
			}
			return nil
		}
		if err := r.awaitSchedule(ctx, changed, deadline); err != nil {
			return err
		}
	}
}

func (r *Runtime) awaitSchedule(ctx context.Context, changed <-chan struct{}, deadline time.Time) error {
	if deadline.IsZero() {
		return awaitWork(ctx, changed, deadline)
	}
	tick := make(chan struct{}, 1)
	wake := func() {
		select {
		case tick <- struct{}{}:
		default:
		}
	}
	var stop func()
	if r.setTimer != nil {
		stop = r.setTimer(deadline, wake)
	}
	if stop == nil {
		timer := time.AfterFunc(deadline.Sub(r.Now()), wake)
		stop = func() { timer.Stop() }
	}
	defer stop()
	select {
	case <-changed:
		return nil
	case <-tick:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func awaitWork(ctx context.Context, changed <-chan struct{}, deadline time.Time) error {
	var tick <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		tick = timer.C
	}
	select {
	case <-changed:
		return nil
	case <-tick:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Runtime) reserve(ctx context.Context, last TaskID, scope scheduleScope, timedKinds []string, stop *ForegroundStop) (*TaskContext, bool, time.Time, bool, error) {
	var task *TaskContext
	var deadline time.Time
	var worked, timedWait bool
	err := r.Transaction(ctx, func(tx *Tx) error {
		candidates, err := tx.liveTasks()
		if err != nil {
			return err
		}
		if err := tx.reconcileFailFast(candidates); err != nil {
			return err
		}
		if len(tx.cancelIDs) > 0 {
			worked = true
			return nil
		}
		background := backgroundTasks(candidates)
		r.mu.Lock()
		active := make(map[TaskID]bool, len(r.active))
		var foregroundBusy, foregroundExclusive bool
		for id, phase := range r.active {
			active[id] = true
			foregroundBusy = foregroundBusy || !phase.background
			foregroundExclusive = foregroundExclusive || (!phase.background && !phase.concurrent)
		}
		r.mu.Unlock()
		start := sort.Search(len(candidates), func(i int) bool { return candidates[i].ID > last })
		now := r.Now()
		type taskTimer struct {
			until      time.Time
			keepsAlive bool
		}
		var timers map[TaskID]taskTimer
		for i := range candidates {
			row := candidates[(start+i)%len(candidates)]
			if active[row.ID] || !scope.includes(background[row.ID]) {
				continue
			}
			aborting := row.CancelRequested
			def, blocked := r.resolveDefinition(row.Kind, row.Version)
			canDispatch := background[row.ID] || !foregroundExclusive && (!foregroundBusy || def.Concurrent)
			if !canDispatch && !aborting && row.Status != Completing && !r.restartExhausted(row) {
				continue
			}
			ready, wake, err := tx.reservationReady(row, now, blocked)
			if err != nil {
				return err
			}
			if !ready {
				until := row.park.Until
				if !aborting && row.Status != Completing && blocked == "" && !until.IsZero() {
					matches := slices.Contains(timedKinds, row.Kind)
					if stop == nil {
						timedWait = timedWait || matches
						deadline = earlierDeadline(deadline, until)
					} else {
						if timers == nil {
							timers = make(map[TaskID]taskTimer)
						}
						timers[row.ID] = taskTimer{until: until, keepsAlive: matches}
					}
				}
				continue
			}
			if row.Status == Completing {
				worked = true
				return tx.settle(row.Task, row.heldStatus, row.Result, row.Error)
			}
			if aborting {
				if blocked != "" {
					worked = true
					return tx.settle(row.Task, Orphaned, nil, string(blocked))
				}
				if def.Abort == nil {
					worked = true
					return tx.settle(row.Task, Canceled, nil, row.CancelReason)
				}
			}
			if r.restartExhausted(row) {
				worked = true
				return tx.fault(row, def, "restart_limit")
			}
			if !canDispatch {
				continue
			}
			if !aborting {
				if row.Status == Sleeping || isGated(row) {
					if err := tx.recordParkedWake(row, wake); err != nil {
						return err
					}
				}
				row.Wake = wake
			}
			var data []byte
			if row.Wake != nil {
				data, err = json.Marshal(row.Wake)
				if err != nil {
					return err
				}
			}
			if _, err := tx.exec(`UPDATE tasks SET status = 'running', park = NULL, wake = ?, abort_running = ?
				WHERE id = ?`, data, aborting, row.ID); err != nil {
				return err
			}
			row.Status = Running
			task = &TaskContext{
				runtime: r, definition: def, task: row.Task,
				aborting: aborting, background: background[row.ID],
			}
			worked = true
			return nil
		}
		if stop != nil {
			*stop, err = tx.foregroundStop(stop.Task.ID, candidates, background, active, now, func(id TaskID) {
				if timer, ok := timers[id]; ok {
					deadline = earlierDeadline(deadline, timer.until)
					timedWait = timedWait || timer.keepsAlive
				}
			})
			return err
		}
		return nil
	})
	return task, worked, deadline, timedWait, err
}

func earlierDeadline(deadline, until time.Time) time.Time {
	if deadline.IsZero() || until.Before(deadline) {
		return until
	}
	return deadline
}

func backgroundTasks(candidates []storedTask) map[TaskID]bool {
	background := make(map[TaskID]bool, len(candidates))
	for _, row := range candidates {
		background[row.ID] = row.Background || background[row.Owner]
	}
	return background
}

func (tx *Tx) liveTasks() ([]storedTask, error) {
	rows, err := tx.query("SELECT " + taskColumns + " FROM tasks WHERE " + liveTask + " ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var tasks []storedTask
	for rows.Next() {
		task, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

func (tx *Tx) resetRunning(crashed bool) error {
	return tx.resetRunningScope(crashed, scheduleAll)
}

func (tx *Tx) resetRunningScope(crashed bool, scope scheduleScope) error {
	var prefix, filter string
	switch scope {
	case scheduleForeground:
		prefix, filter = foregroundTasks, " AND id IN (SELECT task_id FROM foreground)"
	case scheduleBackground:
		prefix, filter = foregroundTasks, " AND id NOT IN (SELECT task_id FROM foreground)"
	}
	// An interrupted run that already received its cancel mark must not
	// spend the abort handler's restart budget.
	rows, err := tx.query(prefix+`
		UPDATE tasks SET status = 'pending', abort_running = 0,
			restarts = restarts + CASE WHEN ? AND (cancel_requested = 0 OR abort_running = 1) THEN 1 ELSE 0 END
		WHERE status = 'running'`+filter+` RETURNING id`, crashed)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id TaskID
		if err := rows.Scan(&id); err != nil {
			return err
		}
		tx.dirty = true
	}
	return rows.Err()
}

func (r *Runtime) restartExhausted(row storedTask) bool {
	return r.restartLimit > 0 && row.Restarts >= r.restartLimit
}

func (tx *Tx) reservationReady(row storedTask, now time.Time, blocked TaskGraphBlocked) (bool, *Wake, error) {
	switch {
	case row.Status == Completing || row.CancelRequested:
		live, err := tx.hasLiveChildren(row.ID)
		return !live && err == nil, nil, err
	case tx.runtime.restartExhausted(row):
		return true, nil, nil
	case blocked != "":
		return false, nil, nil
	default:
		return tx.ready(row, now)
	}
}

func (tx *Tx) ready(task storedTask, now time.Time) (bool, *Wake, error) {
	if isGated(task) {
		// A gated pending row keeps its park so it can re-evaluate. Dispatch the
		// real wake when a signal arrived or its deadline expired; otherwise
		// run it with the WakeGate marker.
		task.Status = Sleeping
		if task.park.Policy != "" || len(task.park.Children) > 0 {
			task.Status = Waiting
		}
		ready, wake, err := tx.ready(task, now)
		if err != nil {
			return false, nil, err
		}
		if ready {
			return true, wake, nil
		}
		return true, &Wake{Reason: WakeGate}, nil
	}
	switch task.Status {
	case Pending, Running:
		return true, task.Wake, nil
	case Waiting:
		on := task.park.waitTargets()
		var terminal []TaskID
		for _, id := range on {
			var status TaskStatus
			if err := tx.row("SELECT status FROM tasks WHERE id = ?", id).Scan(&status); err != nil {
				return false, nil, err
			}
			if status.Terminal() {
				terminal = append(terminal, id)
			} else if task.park.Policy != WaitAny {
				return false, nil, nil
			}
		}
		if task.park.Policy == "" {
			return true, &Wake{Reason: WakeChildren, Children: terminal}, nil
		}
		if len(on) > 0 && len(terminal) == 0 {
			return false, nil, nil
		}
		return true, &Wake{Reason: WakeTasks, Tasks: terminal}, nil
	case Sleeping:
		return tx.parkedWake(task, now)
	default:
		return false, nil, fmt.Errorf("durable: unsupported task status %q", task.Status)
	}
}

// fault settles a task as Faulted and runs its definition's OnFault hook in
// the same transaction.
func (tx *Tx) fault(row storedTask, def TaskDefinition, reason string) error {
	if def.OnFault != nil {
		if err := def.OnFault(tx, row.Task, reason); err != nil {
			return err
		}
	}
	return tx.settle(row.Task, Faulted, nil, reason)
}

func (tx *Tx) reconcileFailFast(candidates []storedTask) error {
	for _, waiter := range candidates {
		targets, err := tx.failFastTargets(waiter)
		if err != nil {
			return err
		}
		for _, id := range targets {
			if err := tx.cancelTree(id, "", false); err != nil {
				return err
			}
		}
	}
	return nil
}

func (tx *Tx) failFastTargets(waiter storedTask) ([]TaskID, error) {
	if waiter.Status != Waiting || waiter.CancelRequested || waiter.park.Policy != WaitFailFast {
		return nil, nil
	}
	var failed bool
	var remaining []TaskID
	for _, id := range waiter.park.On {
		var status, held TaskStatus
		var canceled bool
		if err := tx.row("SELECT status, held_status, cancel_requested FROM tasks WHERE id = ?", id).
			Scan(&status, &held, &canceled); err != nil {
			return nil, err
		}
		switch {
		case status.Terminal():
			failed = failed || status != Completed
		case status == Completing && held != Completed:
			failed = true
		case !canceled:
			remaining = append(remaining, id)
		}
	}
	if failed {
		return remaining, nil
	}
	return nil, nil
}

func (t *TaskContext) invoke(runCtx context.Context) error {
	r := t.runtime
	task, err := r.GetTask(runCtx, t.task.ID)
	if err != nil {
		return err
	}
	if task.CancelRequested == t.aborting && t.ctx.Err() == nil {
		err = t.call(t.ctx)
	}
	t.mu.Lock()
	t.ended = true
	committed := t.committed
	t.mu.Unlock()
	if committed {
		return nil
	}
	if err := runCtx.Err(); err != nil {
		return err
	}
	var storageErr *sqlite.Error
	if errors.As(err, &storageErr) {
		return err
	}
	if err == nil {
		err = errors.New("phase returned without committing a transition")
	}
	return r.Transaction(runCtx, func(tx *Tx) error {
		row, sqlErr := scanTask(tx.row("SELECT "+taskColumns+" FROM tasks WHERE id = ?", t.task.ID))
		if sqlErr != nil {
			return sqlErr
		}
		if row.CancelRequested && !t.aborting {
			// The cancellation owns the next reservation. Preserve the
			// checkpoint until the children and this invocation have drained.
			_, err := tx.exec("UPDATE tasks SET status = 'pending' WHERE id = ?", t.task.ID)
			return err
		}
		return tx.fault(row, t.definition, err.Error())
	})
}

func (t *TaskContext) call(ctx context.Context) (err error) {
	label := fmt.Sprintf("phase %q", t.task.Phase)
	handler := t.definition.Phases[t.task.Phase]
	if t.aborting {
		label, handler = "abort handler", t.definition.Abort
	}
	defer func() {
		if panicValue := recover(); panicValue != nil {
			err = fmt.Errorf("%s panicked: %v", label, panicValue)
		}
	}()
	if handler == nil {
		return fmt.Errorf("%s is missing from %s v%d", label, t.task.Kind, t.task.Version)
	}
	return handler(ctx, t)
}
