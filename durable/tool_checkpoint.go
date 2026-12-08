package durable

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// RecordIntent commits the next recovery phase while retaining this running
// reservation. After a successful commit, this invocation may perform its
// effect and settle or park through Commit.
func (t *TaskContext) RecordIntent(ctx context.Context, phase string, value any) error {
	if t.definition.Phases[phase] == nil {
		return fmt.Errorf("%w: unknown phase %q", ErrTaskDefinition, phase)
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return t.Commit(ctx, func(tx *Tx) error {
		if t.aborting {
			return ErrTaskCanceled
		}
		id := t.task.ID
		if _, err := tx.exec("UPDATE tasks SET phase = ?, checkpoint = ?, restarts = 0 WHERE id = ?", phase, payload, id); err != nil {
			return err
		}
		tx.noteTask(id)
		return nil
	})
}

// CompleteTool records the result of a successful tool invocation and ends its
// phase. If cancellation won the race, this settles the task as canceled with
// the known result instead of scheduling its abort handler. The optional
// settle callback adds application writes to the same transaction.
func (t *TaskContext) CompleteTool(result any, settle func(*Tx) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.inTool {
		return errors.New("durable: a tool invocation is in progress")
	}
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	err = t.writeSuccessfulTool(func(tx *Tx, reason string) error {
		if settle != nil {
			if err := settle(tx); err != nil {
				return err
			}
		}
		tx.task = t
		if reason != "" {
			return tx.settle(t.task.ID, Canceled, data, reason)
		}
		return tx.settle(t.task.ID, Completed, data, "")
	})
	if err == nil {
		t.committed = true
	}
	return err
}

func (t *TaskContext) storeSuccessfulToolReceipt(write func(*Tx) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.writeSuccessfulTool(func(tx *Tx, _ string) error {
		return write(tx)
	})
}

// writeSuccessfulTool is called with t.mu held. Only a result write may
// outlive the phase's task-cancellation signal. The scheduler and running
// reservation must still be live.
func (t *TaskContext) writeSuccessfulTool(write func(*Tx, string) error) error {
	if t.ended || t.committed {
		return ErrPhaseEnded
	}
	return t.runtime.Transaction(t.shutdown, func(tx *Tx) error {
		if cause := context.Cause(t.ctx); cause != nil && !errors.Is(cause, ErrTaskCanceled) {
			return cause
		}
		var status TaskStatus
		var aborting bool
		var reason string
		if err := tx.row(`SELECT status, abort_running, cancel_reason FROM tasks WHERE id = ?`, t.task.ID).
			Scan(&status, &aborting, &reason); err != nil {
			return err
		}
		if status != Running || aborting != t.aborting {
			return ErrPhaseEnded
		}
		return write(tx, reason)
	})
}

// ShutdownContext remains live during task cancellation and ends when the
// scheduler stops. Use it to clean up work from a park refused by cancellation.
func (t *TaskContext) ShutdownContext() context.Context { return t.shutdown }
