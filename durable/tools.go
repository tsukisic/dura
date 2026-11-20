package durable

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
)

// ReplayPolicy declares what recovery may do with an intent lacking a receipt.
type ReplayPolicy string

const (
	ReplaySafe   ReplayPolicy = "safe"
	ReplayUnsafe ReplayPolicy = "unsafe"
)

// ToolCall identifies one logical effect, scoped by its key within the task.
type ToolCall struct {
	Key       string
	Name      string
	Arguments any
	Replay    ReplayPolicy
}

// ToolIntent contains the durable operation ID and the original arguments.
type ToolIntent struct {
	ID        string
	TaskID    TaskID
	Key       string
	Name      string
	Arguments json.RawMessage
	Replay    ReplayPolicy
}

// ToolFunc runs the effect outside SQLite. Use the intent ID as an external
// idempotency key when the receiver supports one.
type ToolFunc func(context.Context, ToolIntent) (any, error)

// ToolStatus describes a tool's durable receipt.
type ToolStatus string

const (
	ToolCompleted   ToolStatus = "completed"
	ToolFailed      ToolStatus = "failed"
	ToolInterrupted ToolStatus = "interrupted"
	ToolSkipped     ToolStatus = "skipped"
)

const toolIntent ToolStatus = "intent"

// ToolOutcome is returned both after execution and on subsequent calls with
// the same key. Interrupted means the effect's external outcome is unknown.
type ToolOutcome struct {
	Intent ToolIntent
	Status ToolStatus
	Result json.RawMessage
	Error  string
}

// Tool commits intent, calls execute, and commits the result in three separate
// steps. Phases call it synchronously, before committing their transition.
// A successful result can be recorded even when the call returns a cancellation
// error. A later call with the same key reads that receipt.
func (t *TaskContext) Tool(ctx context.Context, call ToolCall, execute ToolFunc) (ToolOutcome, error) {
	return t.tool(ctx, call, execute, false)
}

// ToolWithNestedEffects enables recovery of an orchestrating tool through
// independently journaled effects. Executors obtain the journal from ctx.
// Existing outer receipts and intents created before opt-in retain their
// original recovery semantics.
func (t *TaskContext) ToolWithNestedEffects(ctx context.Context, call ToolCall, execute ToolFunc) (ToolOutcome, error) {
	return t.tool(ctx, call, execute, true)
}

// ToolGroup runs independently journaled calls within one phase. The callback
// must join its workers before returning. Phase commits stay excluded until
// every admitted call has returned.
func (t *TaskContext) ToolGroup(run func(*ToolGroup) error) error {
	if err := t.beginToolGroup(); err != nil {
		return err
	}
	defer t.endToolGroup()

	group := &ToolGroup{task: t, keys: make(map[string]bool)}
	defer func() {
		group.mu.Lock()
		group.closed = true
		group.mu.Unlock()
		group.active.Wait()
	}()
	return run(group)
}

// ToolGroup admits callers with distinct keys. Canceling a call's context stops
// its executor while the live phase can still publish the outcome.
type ToolGroup struct {
	task   *TaskContext
	mu     sync.Mutex
	closed bool
	keys   map[string]bool
	active sync.WaitGroup
}

func (g *ToolGroup) Run(ctx context.Context, call ToolCall, execute ToolFunc, nested bool) (ToolOutcome, error) {
	return g.RunWithSettlement(ctx, call, execute, nested, nil)
}

// RunWithSettlement writes application state in the same transaction as the
// tool receipt. The callback runs for completed, interrupted, or skipped
// calls, including for a receipt already stored before this invocation.
func (g *ToolGroup) RunWithSettlement(ctx context.Context, call ToolCall, execute ToolFunc, nested bool, settle func(*Tx) error) (ToolOutcome, error) {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return ToolOutcome{}, ErrPhaseEnded
	}
	if g.keys[call.Key] {
		g.mu.Unlock()
		return ToolOutcome{}, fmt.Errorf("%w: duplicate tool group key %q", ErrConflict, call.Key)
	}
	g.keys[call.Key] = true
	g.active.Add(1)
	g.mu.Unlock()
	defer g.active.Done()
	return g.task.runTool(ctx, call, execute, nested, true, settle)
}

func (t *TaskContext) beginToolGroup() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.check(); err != nil {
		return err
	}
	t.inTool = true
	return nil
}

func (t *TaskContext) endToolGroup() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.inTool = false
}

func (t *TaskContext) tool(ctx context.Context, call ToolCall, execute ToolFunc, nested bool) (ToolOutcome, error) {
	if err := t.beginToolGroup(); err != nil {
		return ToolOutcome{}, err
	}
	defer t.endToolGroup()
	return t.runTool(ctx, call, execute, nested, false, nil)
}

func (t *TaskContext) runTool(ctx context.Context, call ToolCall, execute ToolFunc, nested, settleCanceled bool, settle func(*Tx) error) (ToolOutcome, error) {
	if call.Key == "" || call.Name == "" || execute == nil {
		return ToolOutcome{}, errors.New("durable: a tool requires a key, name and executor")
	}
	if call.Replay != ReplaySafe && call.Replay != ReplayUnsafe {
		return ToolOutcome{}, fmt.Errorf("durable: invalid tool replay policy %q", call.Replay)
	}
	args, err := json.Marshal(call.Arguments)
	if err != nil {
		return ToolOutcome{}, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(t.ctx, cancel)
	defer stop()
	journalCtx := ctx
	if settleCanceled {
		journalCtx = t.ctx
	}
	outcome, scoped, fresh, err := t.prepareTool(journalCtx, ctx, call, args, nested, settle)
	if err != nil || outcome.Status != toolIntent {
		return outcome, err
	}
	if err := t.ctx.Err(); err != nil {
		return ToolOutcome{}, err
	}
	success := false
	if err := ctx.Err(); err != nil {
		if !settleCanceled {
			return ToolOutcome{}, err
		}
		outcome.Status = ToolSkipped
		if !fresh {
			outcome.Status, outcome.Error = ToolInterrupted, unknownEffectOutcome
		}
	} else {
		ctx = withToolIntent(ctx, outcome.Intent)
		var scope *NestedEffects
		if scoped {
			scope = &NestedEffects{task: t, parent: outcome.Intent.ID}
			ctx = context.WithValue(ctx, nestedEffectsContextKey{}, scope)
		}
		value, execErr := invokeTool(ctx, execute, cloneToolIntent(outcome.Intent))
		if scope != nil {
			scope.closed.Store(true)
		}
		success = execErr == nil
		if success {
			outcome = finishToolOutcome(context.WithoutCancel(ctx), outcome, value, nil)
		} else {
			if err := t.ctx.Err(); err != nil {
				return ToolOutcome{}, err
			}
			outcome = finishToolOutcome(ctx, outcome, value, execErr)
			if settleCanceled && ctx.Err() != nil {
				outcome.Error = unknownEffectOutcome
			}
		}
	}
	writeReceipt := func(tx *Tx) error {
		if scoped {
			if _, err := tx.exec(`UPDATE nested_tool_effects SET status = 'interrupted', error = ?
				WHERE parent = ? AND status = 'intent'`, unknownEffectOutcome, outcome.Intent.ID); err != nil {
				return err
			}
		}
		return tx.settleToolOutcome(outcome, settle)
	}
	if success {
		err = t.storeSuccessfulToolReceipt(writeReceipt)
	} else {
		err = t.runtime.Transaction(t.ctx, func(tx *Tx) error {
			if err := tx.requireRunning(t.task.ID); err != nil {
				return err
			}
			return writeReceipt(tx)
		})
	}
	if err != nil {
		return ToolOutcome{}, err
	}
	if err := t.ctx.Err(); err != nil {
		return outcome, err
	}
	if !settleCanceled {
		return outcome, ctx.Err()
	}
	return outcome, nil
}

func (t *TaskContext) prepareTool(ctx, executeCtx context.Context, call ToolCall, args []byte, nested bool, settle func(*Tx) error) (ToolOutcome, bool, bool, error) {
	var scoped, fresh bool
	outcome := ToolOutcome{
		Intent: ToolIntent{TaskID: t.task.ID, Key: call.Key},
	}
	err := t.runtime.Transaction(ctx, func(tx *Tx) error {
		if err := tx.requireRunning(t.task.ID); err != nil {
			return err
		}
		intent := &outcome.Intent
		var arguments, result []byte
		err := tx.row(`SELECT intent_id, name, arguments, replay, status, result, error
			FROM tools WHERE task_id = ? AND key = ?`, intent.TaskID, intent.Key).
			Scan(&intent.ID, &intent.Name, &arguments, &intent.Replay, &outcome.Status, &result, &outcome.Error)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if executeCtx.Err() != nil {
				outcome.Status = ToolSkipped
				if settle != nil {
					return settle(tx)
				}
				return nil
			}
			fresh = true
			intent.ID = rand.Text()
			intent.Name = call.Name
			intent.Arguments = args
			intent.Replay = call.Replay
			outcome.Status = toolIntent
			_, err := tx.exec(`INSERT INTO tools (task_id, key, intent_id, name, arguments, replay, status)
				VALUES (?, ?, ?, ?, ?, ?, 'intent')`, intent.TaskID, intent.Key, intent.ID, intent.Name, args, intent.Replay)
			if err == nil && nested {
				_, err = tx.exec("INSERT INTO nested_effect_scopes (parent) VALUES (?)", intent.ID)
				scoped = err == nil
			}
			return err
		case err != nil:
			return err
		}

		intent.Arguments = arguments
		outcome.Result = result
		if intent.Name != call.Name || intent.Replay != call.Replay || !bytes.Equal(intent.Arguments, args) {
			return fmt.Errorf("%w: tool call %q", ErrConflict, call.Key)
		}
		if outcome.Status == toolIntent && nested {
			if err := tx.row("SELECT EXISTS(SELECT 1 FROM nested_effect_scopes WHERE parent = ?)", intent.ID).Scan(&scoped); err != nil {
				return err
			}
		}
		if outcome.Status == toolIntent && (executeCtx.Err() != nil || (intent.Replay == ReplayUnsafe && !scoped)) {
			outcome.Status = ToolInterrupted
			outcome.Error = unknownEffectOutcome
			return tx.settleToolOutcome(outcome, settle)
		}
		if outcome.Status != toolIntent && settle != nil {
			return settle(tx)
		}
		return nil
	})
	if err != nil {
		return ToolOutcome{}, false, false, err
	}
	return outcome, scoped, fresh, nil
}

func (tx *Tx) settleToolOutcome(outcome ToolOutcome, settle func(*Tx) error) error {
	if err := tx.storeToolOutcome(outcome); err != nil {
		return err
	}
	if settle != nil {
		return settle(tx)
	}
	return nil
}

func (tx *Tx) storeToolOutcome(outcome ToolOutcome) error {
	_, err := tx.exec(`UPDATE tools SET status = ?, result = ?, error = ?
		WHERE task_id = ? AND key = ?`, outcome.Status, []byte(outcome.Result), outcome.Error,
		outcome.Intent.TaskID, outcome.Intent.Key)
	return err
}

const unknownEffectOutcome = "external outcome unknown after interrupted execution"

type toolIntentContextKey struct{}

func cloneToolIntent(intent ToolIntent) ToolIntent {
	intent.Arguments = bytes.Clone(intent.Arguments)
	return intent
}

func withToolIntent(ctx context.Context, intent ToolIntent) context.Context {
	return context.WithValue(ctx, toolIntentContextKey{}, cloneToolIntent(intent))
}

// ToolIntentFromContext returns the committed identity of the executing effect.
func ToolIntentFromContext(ctx context.Context) (ToolIntent, bool) {
	intent, ok := ctx.Value(toolIntentContextKey{}).(ToolIntent)
	return cloneToolIntent(intent), ok
}

func finishToolOutcome(ctx context.Context, outcome ToolOutcome, value any, execErr error) ToolOutcome {
	outcome.Status = ToolCompleted
	var panicErr toolPanic
	switch {
	case ctx.Err() != nil:
		outcome.Status = ToolInterrupted
		outcome.Error = ctx.Err().Error()
	case errors.As(execErr, &panicErr):
		outcome.Status = ToolInterrupted
		outcome.Error = panicErr.Error()
	case execErr != nil:
		outcome.Status = ToolFailed
		outcome.Error = execErr.Error()
	default:
		var err error
		outcome.Result, err = json.Marshal(value)
		if err != nil {
			outcome.Status = ToolInterrupted
			outcome.Error = fmt.Sprintf("result could not be recorded: %v", err)
		}
	}
	return outcome
}

type toolPanic struct{ value any }

func (e toolPanic) Error() string { return fmt.Sprintf("tool panicked: %v", e.value) }

func invokeTool(ctx context.Context, execute ToolFunc, intent ToolIntent) (value any, err error) {
	defer func() {
		if panicValue := recover(); panicValue != nil {
			err = toolPanic{value: panicValue}
		}
	}()
	return execute(ctx, intent)
}
