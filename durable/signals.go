package durable

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"
)

// SignalResult reports whether a durable signal was accepted.
type SignalResult string

const (
	SignalDelivered SignalResult = "delivered"
	SignalDuplicate SignalResult = "duplicate"
	SignalClosed    SignalResult = "closed"
	SignalNotFound  SignalResult = "not_found"
)

// Signal delivers a first-writer-wins value to a live task. Delivery may
// precede the phase that waits for this key.
func (r *Runtime) Signal(ctx context.Context, id TaskID, key string, value any) (SignalResult, error) {
	var result SignalResult
	err := r.Transaction(ctx, func(tx *Tx) error {
		var err error
		result, err = tx.Signal(id, key, value)
		return err
	})
	if err != nil {
		return "", err
	}
	return result, nil
}

// Signal stages a signal in the current transaction.
func (tx *Tx) Signal(id TaskID, key string, value any) (SignalResult, error) {
	if err := tx.check(); err != nil {
		return "", err
	}
	if key == "" {
		return "", errors.New("durable: signal key is empty")
	}
	task, err := scanTask(tx.row("SELECT "+taskColumns+" FROM tasks WHERE id = ?", id))
	if errors.Is(err, ErrNotFound) {
		return SignalNotFound, nil
	}
	if err != nil {
		return "", err
	}
	if task.Status.Terminal() || task.Status == Completing || task.CancelRequested {
		return SignalClosed, nil
	}

	state, _, err := tx.signalState(id, key)
	if err != nil {
		return "", err
	}
	switch state {
	case "delivered", "consumed":
		return SignalDuplicate, nil
	case "expired":
		return SignalClosed, nil
	}
	if (task.Status == Sleeping || isGated(task)) && !task.park.Until.IsZero() &&
		!tx.runtime.Now().Before(task.park.Until) &&
		slices.Contains(task.park.Signals, key) {
		if err := tx.expireSignal(id, key); err != nil {
			return "", err
		}
		return SignalClosed, nil
	}

	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	_, err = tx.exec(`INSERT INTO signals (task_id, key, value, state) VALUES (?, ?, ?, 'delivered')`,
		id, key, data)
	if err != nil {
		return "", err
	}
	return SignalDelivered, nil
}

func (tx *Tx) signalState(id TaskID, key string) (string, json.RawMessage, error) {
	var state string
	var value []byte
	err := tx.row("SELECT state, value FROM signals WHERE task_id = ? AND key = ?", id, key).
		Scan(&state, &value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil, nil
	}
	return state, value, err
}

// ReadSignal reads one signal's state and value without consuming it.
func (tx *Tx) ReadSignal(id TaskID, key string) (string, json.RawMessage, error) {
	if err := tx.check(); err != nil {
		return "", nil, err
	}
	return tx.signalState(id, key)
}

// ReadSignal reads one signal's state and value without consuming it.
func (r *Runtime) ReadSignal(ctx context.Context, id TaskID, key string) (string, json.RawMessage, error) {
	var (
		state string
		value json.RawMessage
	)
	err := r.Transaction(ctx, func(tx *Tx) error {
		var err error
		state, value, err = tx.ReadSignal(id, key)
		return err
	})
	return state, value, err
}

// WakeGatedTasks re-evaluates tasks of the given kind and phase that are
// parked on a gate. A task whose real wake already arrived keeps its parked
// status so the scheduler dispatches that wake; otherwise it becomes pending
// with a WakeGate marker while retaining its park.
func (r *Runtime) WakeGatedTasks(ctx context.Context, kind, phase string) error {
	return r.Transaction(ctx, func(tx *Tx) error { return tx.WakeGatedTasks(kind, phase) })
}

// WakeGatedTasks stages the gate re-evaluation in the current transaction.
func (tx *Tx) WakeGatedTasks(kind, phase string) error {
	if err := tx.check(); err != nil {
		return err
	}
	rows, err := tx.query(`SELECT `+taskColumns+` FROM tasks
		WHERE kind = ? AND phase = ? AND status IN ('sleeping', 'waiting') AND cancel_requested = 0
		ORDER BY id`, kind, phase)
	if err != nil {
		return err
	}
	var gated []storedTask
	for rows.Next() {
		task, scanErr := scanTask(rows)
		if scanErr != nil {
			return errors.Join(scanErr, rows.Close())
		}
		gated = append(gated, task)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	now := tx.runtime.Now()
	marker, err := json.Marshal(&Wake{Reason: WakeGate})
	if err != nil {
		return err
	}
	for _, task := range gated {
		ready, _, err := tx.ready(task, now)
		if err != nil {
			return err
		}
		if ready {
			// The real wake already arrived: leave the row untouched so the
			// scheduler dispatches WakeSignal/WakeExpired/WakeTasks.
			tx.dirty = true
			continue
		}
		if _, err := tx.exec(`UPDATE tasks SET status = 'pending', wake = ? WHERE id = ?`,
			marker, task.ID); err != nil {
			return err
		}
	}
	return nil
}

// isGated reports whether a pending task still carries its park while it waits
// for a gate re-evaluation.
func isGated(task storedTask) bool {
	return task.Status == Pending && task.Wake != nil && task.Wake.Reason == WakeGate
}

func (tx *Tx) expireSignal(id TaskID, key string) error {
	_, err := tx.exec(`INSERT INTO signals (task_id, key, state) VALUES (?, ?, 'expired')
		ON CONFLICT (task_id, key) DO NOTHING`, id, key)
	return err
}

func (tx *Tx) parkedWake(task storedTask, now time.Time) (bool, *Wake, error) {
	for _, key := range task.park.Signals {
		state, value, err := tx.signalState(task.ID, key)
		if err != nil {
			return false, nil, err
		}
		if state == "delivered" {
			return true, &Wake{Reason: WakeSignal, Signal: key, Value: value}, nil
		}
	}
	if task.park.Until.IsZero() || now.Before(task.park.Until) {
		return false, nil, nil
	}
	if len(task.park.Signals) == 0 {
		return true, &Wake{Reason: WakeTime}, nil
	}
	return true, &Wake{Reason: WakeExpired}, nil
}

// HasReadySleepingTask reports whether any task in ids is no longer sleeping,
// has cancellation requested, or already has a delivered signal or elapsed
// deadline ready to wake it on the next scheduler pass.
func (tx *Tx) HasReadySleepingTask(ids []TaskID) (bool, error) {
	if err := tx.check(); err != nil {
		return false, err
	}
	now := tx.runtime.Now()
	for _, id := range ids {
		task, err := scanTask(tx.row("SELECT "+taskColumns+" FROM tasks WHERE id = ?", id))
		if errors.Is(err, ErrNotFound) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if task.Status != Sleeping || task.CancelRequested {
			return true, nil
		}
		ready, _, err := tx.parkedWake(task, now)
		if err != nil {
			return false, err
		}
		if ready {
			return true, nil
		}
	}
	return false, nil
}

func (tx *Tx) recordParkedWake(task storedTask, wake *Wake) error {
	switch wake.Reason {
	case WakeSignal:
		_, err := tx.exec(`UPDATE signals SET state = 'consumed' WHERE task_id = ? AND key = ?`,
			task.ID, wake.Signal)
		return err
	case WakeExpired:
		for _, key := range task.park.Signals {
			if err := tx.expireSignal(task.ID, key); err != nil {
				return err
			}
		}
	}
	return nil
}
