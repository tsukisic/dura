package durable

import (
	"context"
	"database/sql"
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
	return tx.settle(task, Orphaned, nil, string(blocked))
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

// CancelForegroundSubtree recursively cancels all live tasks belonging to child
// conversations reachable from rootConvID through running subscribed submissions
// (submissions.notify_task_id <> 0). Background subagents without a foreground
// subscriber are left untouched. Returns the canceled child conversation IDs.
func (tx *Tx) CancelForegroundSubtree(rootConvID, reason string) ([]string, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	if rootConvID == "" {
		rootConvID = RootConversationID
	}
	const fgConvs = `WITH RECURSIVE fg_convs(conv_id) AS (
		SELECT ?
		UNION
		SELECT s.conversation_id
		FROM submissions s
		JOIN tasks t ON t.id = s.notify_task_id
		JOIN fg_convs fc ON t.conversation_id = fc.conv_id
		WHERE s.is_primary = 1 AND s.status = 'running' AND s.notify_task_id <> 0
			AND t.` + liveTask + `
	)`
	rows, err := tx.query(fgConvs+` SELECT conv_id FROM fg_convs WHERE conv_id <> ?`, rootConvID, rootConvID)
	if err != nil {
		return nil, err
	}
	var convIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		convIDs = append(convIDs, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	if len(convIDs) == 0 {
		return nil, nil
	}
	if err := tx.markCanceled(fgConvs,
		" AND conversation_id IN (SELECT conv_id FROM fg_convs WHERE conv_id <> ?)",
		reason, rootConvID, rootConvID); err != nil {
		return nil, err
	}
	return convIDs, nil
}

// CancelConversationSubtree recursively cancels all live tasks in rootConvID's
// conversation subtree (walking conversations.parent_id). When includeSelf is
// false, only descendant conversations are canceled.
func (tx *Tx) CancelConversationSubtree(rootConvID, reason string, includeSelf bool) ([]string, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	if rootConvID == "" {
		rootConvID = RootConversationID
	}
	const subConvs = `WITH RECURSIVE sub_convs(conv_id) AS (
		SELECT id FROM conversations WHERE id = ?
		UNION ALL
		SELECT c.id FROM conversations c JOIN sub_convs sc ON c.parent_id = sc.conv_id
	)`
	var rows *sql.Rows
	var err error
	if includeSelf {
		rows, err = tx.query(subConvs+` SELECT conv_id FROM sub_convs`, rootConvID)
	} else {
		rows, err = tx.query(subConvs+` SELECT conv_id FROM sub_convs WHERE conv_id <> ?`, rootConvID, rootConvID)
	}
	if err != nil {
		return nil, err
	}
	var convIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		convIDs = append(convIDs, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	if len(convIDs) == 0 {
		return nil, nil
	}
	if includeSelf {
		if err := tx.markCanceled(subConvs, " AND conversation_id IN (SELECT conv_id FROM sub_convs)", reason, rootConvID); err != nil {
			return nil, err
		}
	} else {
		if err := tx.markCanceled(subConvs, " AND conversation_id IN (SELECT conv_id FROM sub_convs WHERE conv_id <> ?)", reason, rootConvID, rootConvID); err != nil {
			return nil, err
		}
	}
	return convIDs, nil
}
