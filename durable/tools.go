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
	ReplaySafe      ReplayPolicy = "safe"
	ReplayUnsafe    ReplayPolicy = "unsafe"
	ReplayContained ReplayPolicy = "contained"
)

// ToolReplayPolicy is implemented by tools that declare their replay policy.
type ToolReplayPolicy interface {
	ReplayPolicy() ReplayPolicy
}

// ToolRecovery supplies opaque baseline snapshot and rollback hooks for ReplayContained tools.
type ToolRecovery struct {
	Prepare func(ctx context.Context, key string, args json.RawMessage) (snapshotRef string, err error)
	Recover func(ctx context.Context, intent ToolIntent) error
	Cleanup func(ctx context.Context, snapshotRef string)
}

// ToolCall identifies one logical effect, scoped by its key within the task.
type ToolCall struct {
	Key           string
	Name          string
	Arguments     any
	Replay        ReplayPolicy
	Recovery      *ToolRecovery
	CanonicalPath string
}

// ToolIntent contains the durable operation ID and the original arguments.
type ToolIntent struct {
	ID             string
	TaskID         TaskID
	ConversationID string
	Key            string
	Name           string
	Arguments      json.RawMessage
	Replay         ReplayPolicy
	SnapshotRef    string
	CanonicalPath  string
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
	// ToolIntentStatus indicates a tool intent committed before execution
	// without a terminal receipt (for example, after an unclean crash).
	ToolIntentStatus ToolStatus = "intent"
)

const toolIntent ToolStatus = ToolIntentStatus

// ToolOutcome is returned both after execution and on subsequent calls with
// the same key. Interrupted means the effect's external outcome is unknown.
type ToolOutcome struct {
	Intent    ToolIntent
	Status    ToolStatus
	Result    json.RawMessage
	Error     string
	Reused    bool
	Recovered bool
}

// Tool commits intent, calls execute, and commits the result in three separate
// steps. Phases call it synchronously, before committing their transition.
// A successful result can be recorded even when the call returns a cancellation
// error. A later call with the same key reads that receipt.
func (t *TaskContext) Tool(ctx context.Context, call ToolCall, execute ToolFunc) (ToolOutcome, error) {
	if err := t.beginToolGroup(); err != nil {
		return ToolOutcome{}, err
	}
	defer t.endToolGroup()
	return t.runTool(ctx, call, execute, false, nil)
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

func (g *ToolGroup) Run(ctx context.Context, call ToolCall, execute ToolFunc) (ToolOutcome, error) {
	return g.RunWithSettlement(ctx, call, execute, nil)
}

// RunWithSettlement writes application state in the same transaction as the
// tool receipt. The callback runs for completed, interrupted, or skipped
// calls, including for a receipt already stored before this invocation.
func (g *ToolGroup) RunWithSettlement(ctx context.Context, call ToolCall, execute ToolFunc, settle func(*Tx) error) (ToolOutcome, error) {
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
	return g.task.runTool(ctx, call, execute, true, settle)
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

func (t *TaskContext) runTool(ctx context.Context, call ToolCall, execute ToolFunc, settleCanceled bool, settle func(*Tx) error) (ToolOutcome, error) {
	if call.Key == "" || call.Name == "" || execute == nil {
		return ToolOutcome{}, errors.New("durable: a tool requires a key, name and executor")
	}
	if call.Replay != ReplaySafe && call.Replay != ReplayUnsafe && call.Replay != ReplayContained {
		return ToolOutcome{}, fmt.Errorf("durable: invalid tool replay policy %q", call.Replay)
	}
	if call.Replay == ReplayContained && (call.Recovery == nil || call.Recovery.Prepare == nil || call.Recovery.Recover == nil) {
		return ToolOutcome{}, errors.New("durable: contained tool requires prepare and recover hooks")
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
	var preparedSnapshot string
	if call.Replay == ReplayContained && ctx.Err() == nil {
		exists, err := t.toolExists(journalCtx, call.Key)
		if err != nil {
			return ToolOutcome{}, err
		}
		if !exists {
			preparedSnapshot, err = call.Recovery.Prepare(ctx, call.Key, bytes.Clone(args))
			if err != nil {
				return ToolOutcome{}, fmt.Errorf("durable: prepare snapshot for %q: %w", call.Key, err)
			}
			if preparedSnapshot == "" {
				return ToolOutcome{}, fmt.Errorf("durable: prepare snapshot for %q returned empty ref", call.Key)
			}
		}
	}
	outcome, fresh, err := t.prepareTool(journalCtx, ctx, call, args, preparedSnapshot, settle)
	if err != nil {
		if preparedSnapshot != "" && call.Recovery != nil && call.Recovery.Cleanup != nil {
			call.Recovery.Cleanup(context.WithoutCancel(ctx), preparedSnapshot)
		}
		return ToolOutcome{}, err
	}
	if preparedSnapshot != "" && (!fresh || outcome.Intent.SnapshotRef != preparedSnapshot) && call.Recovery != nil && call.Recovery.Cleanup != nil {
		call.Recovery.Cleanup(context.WithoutCancel(ctx), preparedSnapshot)
	}
	if outcome.Status != toolIntent {
		return outcome, nil
	}
	if err := t.ctx.Err(); err != nil {
		return ToolOutcome{}, err
	}
	if !fresh && outcome.Intent.Replay == ReplayContained {
		if outcome.Intent.SnapshotRef == "" || call.Recovery == nil || call.Recovery.Recover == nil {
			return ToolOutcome{}, fmt.Errorf("durable: contained intent %s lacks snapshot recovery", outcome.Intent.ID)
		}
		if err := call.Recovery.Recover(journalCtx, cloneToolIntent(outcome.Intent)); err != nil {
			return ToolOutcome{}, fmt.Errorf("durable: recover contained intent %s: %w", outcome.Intent.ID, err)
		}
		outcome.Recovered = true
	} else if !fresh {
		outcome.Recovered = true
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
		value, execErr := invokeTool(ctx, execute, cloneToolIntent(outcome.Intent))
		success = execErr == nil
		if success {
			outcome = finishToolOutcome(context.WithoutCancel(ctx), outcome, value, nil)
		} else {
			if outcome.Intent.Replay == ReplayContained && (ctx.Err() != nil || t.ctx.Err() != nil) {
				if rbErr := call.Recovery.Recover(context.WithoutCancel(ctx), cloneToolIntent(outcome.Intent)); rbErr != nil {
					return ToolOutcome{}, fmt.Errorf("durable: rollback canceled contained intent %s: %w", outcome.Intent.ID, rbErr)
				}
			}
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
	if outcome.Intent.Replay == ReplayContained && outcome.Intent.SnapshotRef != "" && call.Recovery != nil && call.Recovery.Cleanup != nil {
		call.Recovery.Cleanup(context.WithoutCancel(ctx), outcome.Intent.SnapshotRef)
	}
	if err := t.ctx.Err(); err != nil {
		return outcome, err
	}
	if !settleCanceled {
		return outcome, ctx.Err()
	}
	return outcome, nil
}

func (t *TaskContext) toolExists(ctx context.Context, key string) (bool, error) {
	var exists bool
	err := t.runtime.Transaction(ctx, func(tx *Tx) error {
		return tx.row(`SELECT EXISTS(SELECT 1 FROM tools WHERE task_id = ? AND key = ?)`, t.task.ID, key).Scan(&exists)
	})
	return exists, err
}

func (t *TaskContext) prepareTool(ctx, executeCtx context.Context, call ToolCall, args []byte, snapshotRef string, settle func(*Tx) error) (ToolOutcome, bool, error) {
	var fresh bool
	outcome := ToolOutcome{
		Intent: ToolIntent{TaskID: t.task.ID, Key: call.Key, CanonicalPath: call.CanonicalPath},
	}
	err := t.runtime.Transaction(ctx, func(tx *Tx) error {
		if err := tx.requireRunning(t.task.ID); err != nil {
			return err
		}
		conversationID, err := tx.toolConversation(t.task.ID)
		if err != nil {
			return err
		}
		outcome.Intent.ConversationID = conversationID
		intent := &outcome.Intent
		var arguments, result []byte
		err = tx.row(`SELECT intent_id, name, arguments, replay, status, result, error, snapshot_ref, canonical_path
			FROM tools WHERE task_id = ? AND key = ?`, intent.TaskID, intent.Key).
			Scan(&intent.ID, &intent.Name, &arguments, &intent.Replay, &outcome.Status, &result, &outcome.Error,
				&intent.SnapshotRef, &intent.CanonicalPath)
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
			intent.SnapshotRef = snapshotRef
			outcome.Status = toolIntent
			_, err := tx.exec(`INSERT INTO tools (task_id, key, conversation_id, intent_id, name, arguments, replay, status, snapshot_ref, canonical_path)
				VALUES (?, ?, ?, ?, ?, ?, ?, 'intent', ?, ?)`,
				intent.TaskID, intent.Key, conversationID, intent.ID, intent.Name, args, intent.Replay,
				intent.SnapshotRef, intent.CanonicalPath)
			return err
		case err != nil:
			return err
		}

		intent.Arguments = arguments
		outcome.Result = result
		if intent.Name != call.Name || intent.Replay != call.Replay || !bytes.Equal(intent.Arguments, args) {
			return fmt.Errorf("%w: tool call %q", ErrConflict, call.Key)
		}
		if outcome.Status == toolIntent && intent.Replay != ReplayContained && (executeCtx.Err() != nil || intent.Replay == ReplayUnsafe) {
			outcome.Status = ToolInterrupted
			outcome.Error = unknownEffectOutcome
			return tx.settleToolOutcome(outcome, settle)
		}
		if outcome.Status != toolIntent {
			outcome.Reused = true
			if settle != nil {
				return settle(tx)
			}
		}
		return nil
	})
	if err != nil {
		return ToolOutcome{}, false, err
	}
	return outcome, fresh, nil
}

// toolConversation resolves the conversation a task's tool records belong to.
func (tx *Tx) toolConversation(id TaskID) (string, error) {
	var conversationID string
	if err := tx.row("SELECT conversation_id FROM tasks WHERE id = ?", id).Scan(&conversationID); err != nil {
		return "", err
	}
	if conversationID == "" {
		return RootConversationID, nil
	}
	return conversationID, nil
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

// ActiveToolSnapshots returns snapshot refs for all unsettled ReplayContained tool intents.
func (tx *Tx) ActiveToolSnapshots() ([]string, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	rows, err := tx.query(`SELECT snapshot_ref FROM tools WHERE status = 'intent' AND snapshot_ref != ''`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var refs []string
	for rows.Next() {
		var ref string
		if err := rows.Scan(&ref); err != nil {
			return nil, err
		}
		refs = append(refs, ref)
	}
	return refs, rows.Err()
}

// ActiveToolIntents returns all unsettled ReplayContained tool intents that hold
// a non-empty snapshot_ref.
func (tx *Tx) ActiveToolIntents() ([]ToolIntent, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	rows, err := tx.query(`SELECT task_id, key, conversation_id, intent_id, name, arguments, replay, snapshot_ref, canonical_path
		FROM tools WHERE status = 'intent' AND snapshot_ref != ''`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var intents []ToolIntent
	for rows.Next() {
		var (
			intent ToolIntent
			args   []byte
		)
		if err := rows.Scan(&intent.TaskID, &intent.Key, &intent.ConversationID, &intent.ID, &intent.Name,
			&args, &intent.Replay, &intent.SnapshotRef, &intent.CanonicalPath); err != nil {
			return nil, err
		}
		intent.Arguments = bytes.Clone(args)
		intents = append(intents, intent)
	}
	return intents, rows.Err()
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
