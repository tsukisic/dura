package durable

import (
	"bytes"
	"database/sql"
	"errors"
)

// Conversation is one durable transcript tree. Every record in a database
// belongs to exactly one conversation; the root conversation always exists.
type Conversation struct {
	ID          string
	ParentID    string
	OwnerTaskID TaskID
	Kind        string
	Status      string
	HeadEntryID string
	EntryCount  int
	Metadata    []byte
	CreatedAt   CommitSeq
	UpdatedAt   CommitSeq
}

// EntryRecord is one append-only transcript node stored natively in SQLite.
// Data holds the caller's opaque payload; durable never interprets it.
type EntryRecord struct {
	Seq            int64
	ConversationID string
	ID             string
	ParentID       string
	Type           string
	Data           []byte
	CommitSeq      CommitSeq
}

const conversationColumns = `id, coalesce(parent_id, ''), coalesce(owner_task_id, 0), kind, status,
	head_entry_id, entry_count, coalesce(metadata, x''), created_at, updated_at`

const entryColumns = `seq, conversation_id, id, parent_id, type, data, commit_seq`

func scanConversation(row rowScanner) (Conversation, error) {
	var conv Conversation
	err := row.Scan(&conv.ID, &conv.ParentID, &conv.OwnerTaskID, &conv.Kind, &conv.Status,
		&conv.HeadEntryID, &conv.EntryCount, &conv.Metadata, &conv.CreatedAt, &conv.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Conversation{}, ErrNotFound
	}
	return conv, err
}

func scanEntry(row rowScanner) (EntryRecord, error) {
	var entry EntryRecord
	err := row.Scan(&entry.Seq, &entry.ConversationID, &entry.ID, &entry.ParentID, &entry.Type,
		&entry.Data, &entry.CommitSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return EntryRecord{}, ErrNotFound
	}
	return entry, err
}

// EnsureConversation creates the conversation if it is absent and otherwise
// leaves an existing row untouched.
func (tx *Tx) EnsureConversation(conv Conversation) error {
	if err := tx.check(); err != nil {
		return err
	}
	if conv.ID == "" {
		return errors.New("durable: a conversation requires an id")
	}
	if conv.Kind == "" {
		conv.Kind = "root"
	}
	if conv.Status == "" {
		conv.Status = "active"
	}
	seq, err := tx.commitSequence()
	if err != nil {
		return err
	}
	var parent, owner any
	if conv.ParentID != "" {
		parent = conv.ParentID
	}
	if conv.OwnerTaskID != 0 {
		owner = int64(conv.OwnerTaskID)
	}
	var metadata any
	if len(conv.Metadata) > 0 {
		metadata = bytes.Clone(conv.Metadata)
	}
	_, err = tx.exec(`INSERT INTO conversations
		(id, parent_id, owner_task_id, kind, status, head_entry_id, entry_count, metadata, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO NOTHING`,
		conv.ID, parent, owner, conv.Kind, conv.Status, conv.HeadEntryID, conv.EntryCount, metadata, seq, seq)
	return err
}

// Conversation reads one conversation, including writes staged in this transaction.
func (tx *Tx) Conversation(convID string) (Conversation, error) {
	if err := tx.check(); err != nil {
		return Conversation{}, err
	}
	return scanConversation(tx.row("SELECT "+conversationColumns+" FROM conversations WHERE id = ?", convID))
}

// AppendEntry stores one entry and advances the conversation head, count and
// update watermark in the same transaction.
func (tx *Tx) AppendEntry(convID string, entry EntryRecord) (EntryRecord, error) {
	if err := tx.check(); err != nil {
		return EntryRecord{}, err
	}
	if convID == "" {
		return EntryRecord{}, errors.New("durable: an entry requires a conversation id")
	}
	if entry.ID == "" {
		return EntryRecord{}, errors.New("durable: an entry requires an id")
	}
	if entry.Type == "" {
		return EntryRecord{}, errors.New("durable: an entry requires a type")
	}
	seq, err := tx.commitSequence()
	if err != nil {
		return EntryRecord{}, err
	}
	data := bytes.Clone(entry.Data)
	if data == nil {
		data = []byte{}
	}
	res, err := tx.exec(`INSERT INTO entries
		(conversation_id, id, parent_id, type, data, commit_seq)
		VALUES (?, ?, ?, ?, ?, ?)`, convID, entry.ID, entry.ParentID, entry.Type, data, seq)
	if err != nil {
		return EntryRecord{}, err
	}
	insertedSeq, err := res.LastInsertId()
	if err != nil {
		stored, lookupErr := tx.EntryByID(convID, entry.ID)
		if lookupErr != nil {
			return EntryRecord{}, lookupErr
		}
		insertedSeq = stored.Seq
	}
	entry.Seq = insertedSeq
	entry.ConversationID, entry.CommitSeq, entry.Data = convID, seq, data
	if _, err := tx.exec(`UPDATE conversations
		SET head_entry_id = ?, entry_count = entry_count + 1, updated_at = ?
		WHERE id = ?`, entry.ID, seq, convID); err != nil {
		return EntryRecord{}, err
	}
	return entry, nil
}

// Entries returns every entry of a conversation in append order.
func (tx *Tx) Entries(convID string) ([]EntryRecord, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	rows, err := tx.query("SELECT "+entryColumns+" FROM entries WHERE conversation_id = ? ORDER BY seq ASC", convID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var entries []EntryRecord
	for rows.Next() {
		entry, scanErr := scanEntry(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		entries = append(entries, entry)
	}
	return entries, rows.Err()
}

const entryByID = "SELECT " + entryColumns + " FROM entries WHERE conversation_id = ? AND id = ?"

// EntryByID reads one entry of a conversation by its caller-assigned id.
func (tx *Tx) EntryByID(convID, entryID string) (EntryRecord, error) {
	if err := tx.check(); err != nil {
		return EntryRecord{}, err
	}
	return scanEntry(tx.row(entryByID, normalizeConversation(convID), entryID))
}

// WalkEntriesReverse visits a conversation's entries from newest to oldest
// until visit returns stop=true, an error, or all entries have been visited.
func (tx *Tx) WalkEntriesReverse(convID string, visit func(EntryRecord) (stop bool, err error)) error {
	if err := tx.check(); err != nil {
		return err
	}
	rows, err := tx.query("SELECT "+entryColumns+" FROM entries WHERE conversation_id = ? ORDER BY seq DESC", normalizeConversation(convID))
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		entry, scanErr := scanEntry(rows)
		if scanErr != nil {
			return scanErr
		}
		stop, err := visit(entry)
		if err != nil {
			return err
		}
		if stop {
			return nil
		}
	}
	return rows.Err()
}
