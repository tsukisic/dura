package durable

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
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

// ToolRecord is the durable index row for one logical tool effect.
type ToolRecord struct {
	Intent        ToolIntent
	Status        ToolStatus
	Result        json.RawMessage
	Error         string
	PartialOutput string
}

// GetToolRecord reads the durable index row for taskID/key.
func (tx *Tx) GetToolRecord(taskID TaskID, key string) (ToolRecord, error) {
	if err := tx.check(); err != nil {
		return ToolRecord{}, err
	}
	var (
		record    ToolRecord
		arguments []byte
		result    []byte
	)
	err := tx.row(`SELECT task_id, key, conversation_id, intent_id, name, arguments, replay,
		status, result, error, snapshot_ref, canonical_path, partial_output
		FROM tools WHERE task_id = ? AND key = ?`, taskID, key).
		Scan(&record.Intent.TaskID, &record.Intent.Key, &record.Intent.ConversationID, &record.Intent.ID,
			&record.Intent.Name, &arguments, &record.Intent.Replay, &record.Status, &result, &record.Error,
			&record.Intent.SnapshotRef, &record.Intent.CanonicalPath, &record.PartialOutput)
	if errors.Is(err, sql.ErrNoRows) {
		return ToolRecord{}, ErrNotFound
	}
	if err != nil {
		return ToolRecord{}, err
	}
	record.Intent.Arguments = bytes.Clone(arguments)
	record.Result = bytes.Clone(result)
	return record, nil
}

// RecordToolIntent commits the intent for one logical effect. An identical
// unsettled intent for the same key is reused; a different request conflicts.
func (tx *Tx) RecordToolIntent(intent ToolIntent) (ToolIntent, error) {
	if err := tx.check(); err != nil {
		return ToolIntent{}, err
	}
	if intent.TaskID == 0 || intent.Key == "" || intent.Name == "" {
		return ToolIntent{}, errors.New("durable: a tool intent requires a task, key and name")
	}
	if intent.Replay != ReplaySafe && intent.Replay != ReplayUnsafe && intent.Replay != ReplayContained {
		return ToolIntent{}, fmt.Errorf("durable: invalid tool replay policy %q", intent.Replay)
	}
	if len(intent.Arguments) == 0 {
		intent.Arguments = json.RawMessage("null")
	}
	if !json.Valid(intent.Arguments) {
		return ToolIntent{}, errors.New("durable: invalid tool arguments JSON")
	}
	if intent.ConversationID == "" {
		conversationID, err := tx.toolConversation(intent.TaskID)
		if err != nil {
			return ToolIntent{}, err
		}
		intent.ConversationID = conversationID
	}
	existing, err := tx.GetToolRecord(intent.TaskID, intent.Key)
	switch {
	case err == nil:
		stored := existing.Intent
		if stored.Name != intent.Name || stored.Replay != intent.Replay || stored.ConversationID != intent.ConversationID ||
			!bytes.Equal(stored.Arguments, intent.Arguments) {
			return ToolIntent{}, fmt.Errorf("%w: tool call %q", ErrConflict, intent.Key)
		}
		if existing.Status != ToolIntentStatus {
			return ToolIntent{}, fmt.Errorf("%w: tool call %q already settled as %s", ErrConflict, intent.Key, existing.Status)
		}
		return stored, nil
	case !errors.Is(err, ErrNotFound):
		return ToolIntent{}, err
	}
	if intent.ID == "" {
		intent.ID = rand.Text()
	}
	args := bytes.Clone(intent.Arguments)
	if _, err := tx.exec(`INSERT INTO tools (task_id, key, conversation_id, intent_id, name, arguments,
		replay, status, snapshot_ref, canonical_path)
		VALUES (?, ?, ?, ?, ?, ?, ?, 'intent', ?, ?)`,
		intent.TaskID, intent.Key, intent.ConversationID, intent.ID, intent.Name, args,
		intent.Replay, intent.SnapshotRef, intent.CanonicalPath); err != nil {
		return ToolIntent{}, err
	}
	intent.Arguments = args
	return intent, nil
}

// UpdateToolPartialOutput persists bounded streaming output for an unsettled
// tool intent without advancing commit_seq. It returns ErrNotFound when no
// matching in-flight intent exists (for example, once settled).
func (tx *Tx) UpdateToolPartialOutput(taskID TaskID, key, partial string) error {
	if err := tx.check(); err != nil {
		return err
	}
	if err := tx.awaitPublication(nil); err != nil {
		return err
	}
	const query = `UPDATE tools SET partial_output = ? WHERE task_id = ? AND key = ? AND status = 'intent'`
	result, err := tx.sql.ExecContext(tx.ctx, query, partial, taskID, key)
	if err != nil {
		return err
	}
	tx.recordSQL(query, []any{partial, taskID, key})
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return ErrNotFound
	}
	return nil
}

// SettleToolIntent writes the terminal receipt for a recorded intent.
// Completed, failed, and skipped settlements clear partial_output; interrupted
// settlements preserve partial_output for post-crash inspection.
func (tx *Tx) SettleToolIntent(taskID TaskID, key string, status ToolStatus, result json.RawMessage, errMsg string) error {
	if err := tx.check(); err != nil {
		return err
	}
	switch status {
	case ToolCompleted, ToolFailed, ToolSkipped:
		return tx.mutateReturningRowCount(`UPDATE tools SET status = ?, result = ?, error = ?, partial_output = ''
			WHERE task_id = ? AND key = ? AND status = 'intent'`, status, []byte(result), errMsg, taskID, key)
	case ToolInterrupted:
		return tx.mutateReturningRowCount(`UPDATE tools SET status = ?, result = ?, error = ?
			WHERE task_id = ? AND key = ? AND status = 'intent'`, status, []byte(result), errMsg, taskID, key)
	default:
		return fmt.Errorf("durable: invalid terminal tool status %q", status)
	}
}

// DeleteToolIntent removes an unsettled intent, for example when a tool parks
// cleanly and no external effect is in flight.
func (tx *Tx) DeleteToolIntent(taskID TaskID, key string) error {
	if err := tx.check(); err != nil {
		return err
	}
	return tx.mutateReturningRowCount(`DELETE FROM tools WHERE task_id = ? AND key = ? AND status = 'intent'`, taskID, key)
}

func (tx *Tx) mutateReturningRowCount(query string, args ...any) error {
	result, err := tx.exec(query, args...)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return ErrNotFound
	}
	return nil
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

type toolIntentContextKey struct{}

func cloneToolIntent(intent ToolIntent) ToolIntent {
	intent.Arguments = bytes.Clone(intent.Arguments)
	return intent
}

// WithToolIntent binds the committed intent identity to an execution context.
func WithToolIntent(ctx context.Context, intent ToolIntent) context.Context {
	return context.WithValue(ctx, toolIntentContextKey{}, cloneToolIntent(intent))
}

// ToolIntentFromContext returns the committed identity of the executing effect.
func ToolIntentFromContext(ctx context.Context) (ToolIntent, bool) {
	intent, ok := ctx.Value(toolIntentContextKey{}).(ToolIntent)
	return cloneToolIntent(intent), ok
}
