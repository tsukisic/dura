package durable

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
)

const nestedEffectSchema = `
CREATE TABLE nested_effect_scopes (
	parent TEXT PRIMARY KEY REFERENCES tools(intent_id),
	snapshot BLOB
);

CREATE TABLE nested_tool_effects (
	parent TEXT NOT NULL REFERENCES nested_effect_scopes(parent),
	position INTEGER NOT NULL,
	intent_id TEXT NOT NULL UNIQUE,
	name TEXT NOT NULL,
	arguments BLOB NOT NULL,
	replay TEXT NOT NULL,
	status TEXT NOT NULL,
	result BLOB,
	error TEXT NOT NULL DEFAULT '',
	delivery INTEGER,
	PRIMARY KEY (parent, position),
	UNIQUE (parent, delivery)
);
`

type nestedEffectsContextKey struct{}

// NestedEffects is the durable journal for one executing outer tool.
type NestedEffects struct {
	task   *TaskContext
	parent string
	closed atomic.Bool

	mu       sync.Mutex
	admitted int
}

// NestedEffectsFromContext returns the journal enabled by ToolWithNestedEffects.
func NestedEffectsFromContext(ctx context.Context) (*NestedEffects, bool) {
	scope, ok := ctx.Value(nestedEffectsContextKey{}).(*NestedEffects)
	return scope, ok
}

func (s *NestedEffects) transaction(ctx context.Context, fn func(*Tx) error) error {
	return s.task.runtime.Transaction(ctx, func(tx *Tx) error {
		if s.closed.Load() {
			return ErrPhaseEnded
		}
		if err := s.task.ctx.Err(); err != nil {
			return err
		}
		if err := tx.requireRunning(s.task.task.ID); err != nil {
			return err
		}
		return fn(tx)
	})
}

// Snapshot returns the initial input saved for this outer invocation. It
// runs load outside the database transaction before the first snapshot.
func (s *NestedEffects) Snapshot(ctx context.Context, load func() (any, error)) (json.RawMessage, error) {
	var snapshot []byte
	err := s.transaction(ctx, func(tx *Tx) error {
		return tx.row("SELECT snapshot FROM nested_effect_scopes WHERE parent = ?", s.parent).Scan(&snapshot)
	})
	if err != nil || snapshot != nil {
		return snapshot, err
	}
	value, err := load()
	if err != nil {
		return nil, err
	}
	snapshot, err = json.Marshal(value)
	if err != nil {
		return nil, err
	}
	err = s.transaction(ctx, func(tx *Tx) error {
		if _, err := tx.exec("UPDATE nested_effect_scopes SET snapshot = ? WHERE parent = ? AND snapshot IS NULL", snapshot, s.parent); err != nil {
			return err
		}
		return tx.row("SELECT snapshot FROM nested_effect_scopes WHERE parent = ?", s.parent).Scan(&snapshot)
	})
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}

// NestedEffect is the admission of one call within its outer intent.
type NestedEffect struct {
	scope    *NestedEffects
	position int
	outcome  ToolOutcome
	started  atomic.Bool
}

// Admit records a consecutive batch before any member executes. The supplied
// position is one-indexed. On replay, all known slots in the batch must match.
func (s *NestedEffects) Admit(ctx context.Context, first int, calls []ToolCall) ([]*NestedEffect, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if first != s.admitted+1 {
		return nil, fmt.Errorf("%w: expected nested call position %d, got %d", ErrConflict, s.admitted+1, first)
	}
	effects := make([]*NestedEffect, 0, len(calls))
	err := s.transaction(ctx, func(tx *Tx) error {
		for index, call := range calls {
			effect, err := s.admit(tx, first+index, call)
			if err != nil {
				return err
			}
			effects = append(effects, effect)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.admitted += len(calls)
	return effects, nil
}

func (s *NestedEffects) admit(tx *Tx, position int, call ToolCall) (*NestedEffect, error) {
	if call.Name == "" || (call.Replay != ReplaySafe && call.Replay != ReplayUnsafe) {
		return nil, errors.New("durable: invalid nested tool call")
	}
	args, err := json.Marshal(call.Arguments)
	if err != nil {
		return nil, err
	}
	intent := ToolIntent{TaskID: s.task.task.ID, Key: s.parent + "/" + strconv.Itoa(position)}
	outcome := ToolOutcome{}
	var savedArgs, savedResult []byte
	err = tx.row(`SELECT intent_id, name, arguments, replay, status, result, error
		FROM nested_tool_effects WHERE parent = ? AND position = ?`, s.parent, position).
		Scan(&intent.ID, &intent.Name, &savedArgs, &intent.Replay, &outcome.Status, &savedResult, &outcome.Error)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		intent.ID, intent.Name, intent.Arguments, intent.Replay = rand.Text(), call.Name, args, call.Replay
		outcome = ToolOutcome{Intent: intent, Status: toolIntent}
		_, err = tx.exec(`INSERT INTO nested_tool_effects
			(parent, position, intent_id, name, arguments, replay, status)
			VALUES (?, ?, ?, ?, ?, ?, 'intent')`, s.parent, position, intent.ID, call.Name, args, call.Replay)
	case err == nil:
		intent.Arguments = savedArgs
		outcome.Intent, outcome.Result = intent, savedResult
		if intent.Name != call.Name || intent.Replay != call.Replay || !bytes.Equal(savedArgs, args) {
			return nil, fmt.Errorf("%w: nested call %d differs from its recorded tool, arguments, or replay policy", ErrConflict, position)
		}
		if outcome.Status == toolIntent && intent.Replay == ReplayUnsafe {
			outcome.Status, outcome.Error = ToolInterrupted, unknownEffectOutcome
			err = updateNestedOutcome(tx, s.parent, position, outcome)
		}
	}
	if err != nil {
		return nil, err
	}
	return &NestedEffect{scope: s, position: position, outcome: outcome}, nil
}

// Run executes an admitted effect or reads its existing receipt. The child
// receives its own committed intent through ToolIntentFromContext.
func (e *NestedEffect) Run(ctx context.Context, execute ToolFunc) (ToolOutcome, error) {
	if execute == nil {
		return ToolOutcome{}, errors.New("durable: a nested effect requires an executor")
	}
	if e.started.Swap(true) {
		return ToolOutcome{}, ErrConflict
	}
	outcome := e.outcome
	if outcome.Status != toolIntent {
		return outcome, nil
	}
	if err := ctx.Err(); err != nil {
		return ToolOutcome{}, err
	}
	if e.scope.closed.Load() {
		return ToolOutcome{}, ErrPhaseEnded
	}
	ctx = withToolIntent(ctx, outcome.Intent)
	value, execErr := invokeTool(ctx, execute, cloneToolIntent(outcome.Intent))
	outcome = finishToolOutcome(ctx, outcome, value, execErr)
	err := e.scope.transaction(e.scope.task.ctx, func(tx *Tx) error {
		return updateNestedOutcome(tx, e.scope.parent, e.position, outcome)
	})
	if err != nil {
		return ToolOutcome{}, err
	}
	return outcome, nil
}

func updateNestedOutcome(tx *Tx, parent string, position int, outcome ToolOutcome) error {
	result, err := tx.exec(`UPDATE nested_tool_effects SET status = ?, result = ?, error = ?
		WHERE parent = ? AND position = ? AND status = 'intent'`,
		outcome.Status, []byte(outcome.Result), outcome.Error, parent, position)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count != 1 {
		return ErrPhaseEnded
	}
	return err
}

// Deliveries returns the order in which prior results entered the script.
func (s *NestedEffects) Deliveries(ctx context.Context) ([]int, error) {
	var positions []int
	err := s.transaction(ctx, func(tx *Tx) error {
		rows, err := tx.query(`SELECT position FROM nested_tool_effects
			WHERE parent = ? AND delivery IS NOT NULL ORDER BY delivery`, s.parent)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var position int
			if err := rows.Scan(&position); err != nil {
				return err
			}
			positions = append(positions, position)
		}
		return rows.Err()
	})
	return positions, err
}

// Delivered records a result's order before the guest can act on it.
func (s *NestedEffects) Delivered(ctx context.Context, position int) error {
	return s.transaction(ctx, func(tx *Tx) error {
		_, err := tx.exec(`UPDATE nested_tool_effects
			SET delivery = (SELECT coalesce(max(delivery), 0) + 1 FROM nested_tool_effects WHERE parent = ?)
			WHERE parent = ? AND position = ? AND delivery IS NULL`, s.parent, s.parent, position)
		return err
	})
}

// Verify checks that replay did not skip a recorded nested call.
func (s *NestedEffects) Verify(ctx context.Context, count int) error {
	return s.transaction(ctx, func(tx *Tx) error {
		var recorded int
		if err := tx.row("SELECT coalesce(max(position), 0) FROM nested_tool_effects WHERE parent = ?", s.parent).Scan(&recorded); err != nil {
			return err
		}
		if count != recorded {
			return fmt.Errorf("%w: script issued %d calls, journal has %d", ErrConflict, count, recorded)
		}
		return nil
	})
}

// FinalEffect reserves a separate slot for the caller's finalization. The
// caller declares how recovery may repeat that operation.
func (s *NestedEffects) FinalEffect(ctx context.Context, call ToolCall, execute ToolFunc) (ToolOutcome, error) {
	var effect *NestedEffect
	err := s.transaction(ctx, func(tx *Tx) error {
		var err error
		effect, err = s.admit(tx, 0, call)
		return err
	})
	if err != nil {
		return ToolOutcome{}, err
	}
	return effect.Run(ctx, execute)
}
