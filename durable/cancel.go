package durable

import (
	"context"
	"fmt"
)

// Every child belongs to its root's foreground or background scope. Terminal
// tasks have no live children, so traversal can stop at their receipts.
const foregroundTasks = `WITH RECURSIVE foreground(task_id) AS (
	SELECT id FROM tasks WHERE owner IS NULL AND background = 0 AND ` + liveTask + `
	UNION ALL
	SELECT tasks.id FROM tasks JOIN foreground ON tasks.owner = foreground.task_id WHERE ` + liveTask + `
)`

// Cancel durably requests cancellation of a task and its live descendants.
// The scheduler interrupts the active phase and settles the canceled tasks.
// Repeating a cancellation preserves the first committed reason.
func (r *Runtime) Cancel(ctx context.Context, id TaskID, reason string) error {
	return r.Transaction(ctx, func(tx *Tx) error { return tx.Cancel(id, reason) })
}

// Cancel stages cancellation in the enclosing transaction.
func (tx *Tx) Cancel(id TaskID, reason string) error {
	if err := tx.check(); err != nil {
		return err
	}
	task, err := tx.GetTask(id)
	if err != nil {
		return err
	}
	if task.Status.Terminal() {
		return nil
	}
	if err := tx.cancelTree(id, reason, false); err != nil {
		return err
	}
	if task.Status == Running || task.Status == Completing {
		return nil
	}
	_, blocked := tx.runtime.resolveDefinition(task.Kind, task.Version)
	if blocked == "" {
		return nil
	}
	live, err := tx.hasLiveChildren(id)
	if err != nil || live {
		return err
	}
	return tx.settle(id, Orphaned, nil, string(blocked))
}

// CancelAll marks the live tasks in the runtime's root scope. Set
// includeBackground to also mark the live background tasks and their children.
// Like Cancel, it returns once the request is committed.
func (r *Runtime) CancelAll(ctx context.Context, reason string, includeBackground bool) error {
	return r.Transaction(ctx, func(tx *Tx) error { return tx.CancelAll(reason, includeBackground) })
}

// CancelAll stages this root-scope cancellation in the current transaction.
func (tx *Tx) CancelAll(reason string, includeBackground bool) error {
	if err := tx.check(); err != nil {
		return err
	}
	if includeBackground {
		return tx.markCanceled("", "", reason)
	}
	return tx.markCanceled(foregroundTasks, " AND id IN (SELECT task_id FROM foreground)", reason)
}

func (tx *Tx) cancelTree(id TaskID, reason string, descendantsOnly bool) error {
	const tree = `WITH RECURSIVE tree(id) AS (
		SELECT id FROM tasks WHERE id = ? AND NOT ?
		UNION ALL
		SELECT id FROM tasks WHERE owner = ? AND ?
		UNION ALL
		SELECT tasks.id FROM tasks JOIN tree ON tasks.owner = tree.id
	)`
	return tx.markCanceled(tree, " AND id IN (SELECT id FROM tree)", reason,
		id, descendantsOnly, id, descendantsOnly)
}

func (tx *Tx) markCanceled(scope, filter, reason string, args ...any) error {
	if reason == "" {
		reason = ErrTaskCanceled.Error()
	}
	rows, err := tx.query(scope+`
		UPDATE tasks SET cancel_requested = 1, cancel_reason = ?, restarts = 0
		WHERE cancel_requested = 0 AND `+liveTask+filter+` RETURNING id`, append(args, reason)...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var canceled TaskID
		if err := rows.Scan(&canceled); err != nil {
			return err
		}
		tx.noteTask(canceled)
		tx.cancelIDs = append(tx.cancelIDs, canceled)
		tx.dirty = true
	}
	return rows.Err()
}

func (tx *Tx) requireRunning(id TaskID) error {
	var status TaskStatus
	var canceled bool
	if err := tx.row("SELECT status, cancel_requested FROM tasks WHERE id = ?", id).Scan(&status, &canceled); err != nil {
		return err
	}
	phase := tx.task
	if phase == nil {
		phase, _ = tx.ctx.Value(phaseContextKey{}).(*TaskContext)
	}
	if phase != nil && phase.runtime == tx.runtime && phase.task.ID == id {
		if err := phase.ctx.Err(); err != nil {
			return context.Cause(phase.ctx)
		}
		if phase.aborting && canceled && status == Running {
			return nil
		}
	}
	if canceled {
		return ErrTaskCanceled
	}
	if status != Running {
		return fmt.Errorf("%w: task %d is %s", ErrPhaseEnded, id, status)
	}
	return nil
}
