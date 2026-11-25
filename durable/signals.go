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
	if task.Status == Sleeping && !task.park.Until.IsZero() && !tx.runtime.Now().Before(task.park.Until) &&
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

func (tx *Tx) expireSignal(id TaskID, key string) error {
	_, err := tx.exec(`INSERT INTO signals (task_id, key, state) VALUES (?, ?, 'expired')
		ON CONFLICT (task_id, key) DO NOTHING`, id, key)
	return err
}

func (tx *Tx) sleepingWake(task storedTask, now time.Time) (bool, *Wake, error) {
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

func (tx *Tx) recordSleepingWake(task storedTask, wake *Wake) error {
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
