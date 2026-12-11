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
	return t.Commit(ctx, func(tx *Tx) error {
		return tx.RecordIntent(phase, value)
	})
}

// RecordIntent commits the next recovery phase of this phase's task in the
// current transaction, keeping the running reservation. Callers may add other
// writes (tool intents, live progress) to the same transaction.
func (tx *Tx) RecordIntent(phase string, value any) error {
	if err := tx.phaseTx(); err != nil {
		return err
	}
	if tx.task.definition.Phases[phase] == nil {
		return fmt.Errorf("%w: unknown phase %q", ErrTaskDefinition, phase)
	}
	if tx.task.aborting {
		return ErrTaskCanceled
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if _, err := tx.exec("UPDATE tasks SET phase = ?, checkpoint = ?, restarts = 0 WHERE id = ?",
		phase, payload, tx.task.task.ID); err != nil {
		return err
	}
	return nil
}

// UpdateRunningCheckpoint rewrites the checkpoint of a still-running task
// without touching its status, park or restart budget.
func (tx *Tx) UpdateRunningCheckpoint(id TaskID, phase string, value any) error {
	if err := tx.check(); err != nil {
		return err
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return tx.mutateReturningRowCount(`UPDATE tasks SET phase = ?, checkpoint = ?
		WHERE id = ? AND status = 'running'`, phase, payload, id)
}

// ShutdownContext remains live during task cancellation and ends when the
// scheduler stops. Use it to clean up work from a park refused by cancellation.
func (t *TaskContext) ShutdownContext() context.Context { return t.shutdown }

// CommitToolResult settles a known tool outcome even when cancellation won the
// race: the receipt is recorded either way, and a canceled task keeps its
// result. Only a receipt write may outlive the phase's cancellation signal.
func (t *TaskContext) CommitToolResult(result any, write func(*Tx) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ended || t.committed {
		return ErrPhaseEnded
	}
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	err = t.runtime.Transaction(t.shutdown, func(tx *Tx) error {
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
		tx.task = t
		if err := write(tx); err != nil {
			return err
		}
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
