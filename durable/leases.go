package durable

import "strings"

// WriteLease represents a persisted write lease row in the write_leases table.
type WriteLease struct {
	LeaseKey       string
	ConversationID string
	TaskID         TaskID
	Scope          string
	Path           string
	CreatedAt      int64
}

// ActiveIntentPath identifies an unsettled tool intent with a canonical target path.
type ActiveIntentPath struct {
	ConversationID string
	CanonicalPath  string
}

// ListWriteLeases returns all active write leases in deterministic order.
func (tx *Tx) ListWriteLeases() ([]WriteLease, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	rows, err := tx.query(`SELECT lease_key, conversation_id, task_id, scope, path, created_at
		FROM write_leases ORDER BY created_at, lease_key`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var leases []WriteLease
	for rows.Next() {
		var l WriteLease
		if err := rows.Scan(&l.LeaseKey, &l.ConversationID, &l.TaskID, &l.Scope, &l.Path, &l.CreatedAt); err != nil {
			return nil, err
		}
		leases = append(leases, l)
	}
	return leases, rows.Err()
}

// ActiveToolIntentPaths returns all unsettled tool intents (status = 'intent')
// that carry a non-empty canonical_path.
func (tx *Tx) ActiveToolIntentPaths() ([]ActiveIntentPath, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	rows, err := tx.query(`SELECT conversation_id, canonical_path
		FROM tools WHERE status = 'intent' AND canonical_path <> ''`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []ActiveIntentPath
	for rows.Next() {
		var item ActiveIntentPath
		if err := rows.Scan(&item.ConversationID, &item.CanonicalPath); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// PutWriteLease inserts or updates a write lease row.
func (tx *Tx) PutWriteLease(lease WriteLease) error {
	if err := tx.check(); err != nil {
		return err
	}
	convID := strings.TrimSpace(lease.ConversationID)
	if convID == "" {
		convID = RootConversationID
	}
	scope := strings.TrimSpace(lease.Scope)
	if scope == "" {
		scope = "path"
	}
	_, err := tx.exec(`INSERT INTO write_leases (lease_key, conversation_id, task_id, scope, path, created_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(lease_key) DO UPDATE SET
			conversation_id = excluded.conversation_id,
			task_id = excluded.task_id,
			scope = excluded.scope,
			path = excluded.path,
			created_at = excluded.created_at`,
		lease.LeaseKey, convID, lease.TaskID, scope, lease.Path, lease.CreatedAt)
	return err
}

// DeleteWriteLease removes a single write lease by key.
func (tx *Tx) DeleteWriteLease(leaseKey string) error {
	if err := tx.check(); err != nil {
		return err
	}
	_, err := tx.exec(`DELETE FROM write_leases WHERE lease_key = ?`, leaseKey)
	return err
}

// DeleteWriteLeasesByConversation removes all write leases owned by conversationID.
func (tx *Tx) DeleteWriteLeasesByConversation(conversationID string) error {
	if err := tx.check(); err != nil {
		return err
	}
	_, err := tx.exec(`DELETE FROM write_leases WHERE conversation_id = ?`, conversationID)
	return err
}

// DeleteStaleWriteLeases removes ephemeral leases from a prior process and any
// task-bound leases whose owning task is no longer live.
func (tx *Tx) DeleteStaleWriteLeases() error {
	if err := tx.check(); err != nil {
		return err
	}
	_, err := tx.exec(`DELETE FROM write_leases
		WHERE scope = 'ephemeral'
		   OR (task_id <> 0 AND NOT EXISTS (
		       SELECT 1 FROM tasks WHERE tasks.id = write_leases.task_id AND (` + liveTask + `)
		   ))`)
	return err
}
