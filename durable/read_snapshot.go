package durable

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
)

// SnapshotMeta describes the schema version and commit watermark observed
// inside a single read-only snapshot transaction.
type SnapshotMeta struct {
	SchemaVersion int
	WatermarkSeq  int64
	Uninitialized bool
}

// ConversationSnapshot is the single-transaction read-only view of one
// conversation: its metadata, native entries, submissions and documents.
type ConversationSnapshot struct {
	Meta         SnapshotMeta
	Conversation Conversation
	Entries      []EntryRecord
	Submissions  []TurnSubmission
	Document     func(DocumentDefinition) (Document, error)
	Task         func(TaskID) (Task, error)
}

// SubmissionSnapshot is the committed view of a single submission and its
// answer entry, if present. Document is valid only during the read callback.
type SubmissionSnapshot struct {
	Found      bool
	Submission TurnSubmission
	Answer     EntryRecord
	Document   func(DocumentDefinition) (Document, error)
}

// HasLiveTasks reports whether any non-terminal task remains in a durable
// session database using a read-only WAL transaction without acquiring the
// exclusive ownership lock.
func HasLiveTasks(ctx context.Context, path string) (hasLive bool, err error) {
	db, tx, err := openReadOnly(ctx, path)
	if err != nil {
		return false, err
	}
	defer func() {
		if rollbackErr := tx.Rollback(); !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, rollbackErr)
		}
		err = errors.Join(err, db.Close())
	}()
	version, err := readSchemaVersion(ctx, tx)
	if err != nil {
		return false, err
	}
	if version == 0 {
		return false, nil
	}
	err = tx.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM tasks WHERE status NOT IN (?, ?, ?, ?))`,
		Completed, Failed, Canceled, Orphaned,
	).Scan(&hasLive)
	return hasLive, err
}

// ReadSubmissionSnapshot reads a turn key and its answer in one read-only
// transaction without acquiring the runtime ownership lock.
func ReadSubmissionSnapshot(ctx context.Context, path, convID, turnKey string, read func(SubmissionSnapshot) error) (err error) {
	db, tx, err := openReadOnly(ctx, path)
	if err != nil {
		return err
	}
	defer func() {
		if rollbackErr := tx.Rollback(); !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, rollbackErr)
		}
		err = errors.Join(err, db.Close())
	}()
	version, err := readSchemaVersion(ctx, tx)
	if err != nil {
		return err
	}
	if version == 0 {
		return read(SubmissionSnapshot{Document: func(DocumentDefinition) (Document, error) {
			return Document{}, ErrNotFound
		}})
	}
	convID = normalizeConversation(convID)
	view := SubmissionSnapshot{Document: snapshotDocumentReader(ctx, tx, convID)}
	sub, err := scanSubmission(tx.QueryRowContext(ctx, submissionByKey, convID, turnKey))
	if errors.Is(err, ErrNotFound) {
		return read(view)
	}
	if err != nil {
		return err
	}
	view.Found, view.Submission = true, sub
	if sub.AnswerEntryID != "" {
		view.Answer, err = scanEntry(tx.QueryRowContext(ctx, entryByID, convID, sub.AnswerEntryID))
		if err != nil {
			return fmt.Errorf("durable: read answer entry %q for conversation %q turn %q: %w", sub.AnswerEntryID, convID, turnKey, err)
		}
	}
	return read(view)
}

// openReadOnly resolves path and opens one read-only SQLite transaction.
func openReadOnly(ctx context.Context, path string) (*sql.DB, *sql.Tx, error) {
	if path == "" {
		return nil, nil, errors.New("durable: a database file path is required")
	}
	resolved, err := databasePath(path)
	if err != nil {
		return nil, nil, err
	}
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(resolved), RawQuery: "mode=ro&_pragma=busy_timeout%28200%29"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, nil, err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, nil, errors.Join(err, db.Close())
	}
	return db, tx, nil
}

const minReadSchemaVersion = 9

// readSchemaVersion reads PRAGMA user_version and accepts an empty database (0)
// as well as readable schema versions [minReadSchemaVersion, schemaVersion].
func readSchemaVersion(ctx context.Context, tx *sql.Tx) (int, error) {
	var version int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return 0, err
	}
	if version == 0 || (version >= minReadSchemaVersion && version <= schemaVersion) {
		return version, nil
	}
	return 0, unsupportedSchema(version)
}

func unsupportedSchema(version int) error {
	return fmt.Errorf("%w: %d (expected %d); rebuild the session database", ErrUnsupportedSchema, version, schemaVersion)
}

// conversationWatermarkSeq reports the commit watermark of one conversation.
// Writes to other conversations never advance it.
func conversationWatermarkSeq(ctx context.Context, tx *sql.Tx, conversationID string) (int64, error) {
	var watermark int64
	// entries is strictly append-only with monotonic AUTOINCREMENT seq and
	// monotonic commit_seq, so the highest seq row carries the maximum commit_seq
	// via a single O(log N) seek on entry_conversation_seq instead of scanning all entries.
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM (
		SELECT (SELECT commit_seq FROM entries WHERE conversation_id = ? ORDER BY seq DESC LIMIT 1) AS seq
		UNION ALL
		SELECT MAX(d.commit_seq) AS seq FROM documents d
			JOIN document_records r ON r.id = d.document_id
			WHERE r.conversation_id = ? AND r.owner IS NULL
	)`, conversationID, conversationID).Scan(&watermark)
	if err != nil {
		return 0, err
	}
	if watermark < 0 {
		return 0, nil
	}
	return watermark, nil
}

func snapshotDocumentReader(ctx context.Context, tx *sql.Tx, conversationID string) func(DocumentDefinition) (Document, error) {
	return func(def DocumentDefinition) (Document, error) {
		if err := def.validate(); err != nil {
			return Document{}, err
		}
		doc, err := scanDocument(tx.QueryRowContext(ctx, currentDocument, conversationID, 0, def.Key))
		if err != nil {
			return Document{}, err
		}
		return def.materialize(doc)
	}
}

func snapshotTaskReader(ctx context.Context, tx *sql.Tx) func(TaskID) (Task, error) {
	return func(id TaskID) (Task, error) {
		stored, err := scanTask(tx.QueryRowContext(ctx, "SELECT "+taskColumns+" FROM tasks WHERE id = ?", id))
		return stored.Task, err
	}
}

// ReadSnapshot reads committed global documents in one read-only transaction.
// It neither starts the scheduler nor acquires the runtime ownership lock.
func ReadSnapshot(ctx context.Context, path string, read func(func(DocumentDefinition) (Document, error)) error) error {
	return ReadSnapshotWithTasks(ctx, path, func(document func(DocumentDefinition) (Document, error), _ func(TaskID) (Task, error)) error {
		return read(document)
	})
}

// ReadSnapshotWithMeta reads committed root-conversation documents alongside
// the schema version and watermark inside one read-only transaction, without
// starting the scheduler or acquiring dura-owner.lock.
//
// When PRAGMA user_version == 0 (a brand-new empty SQLite file before schema
// initialization commits), read receives SnapshotMeta{Uninitialized: true} and
// a nil error.
func ReadSnapshotWithMeta(ctx context.Context, path string, read func(SnapshotMeta, func(DocumentDefinition) (Document, error)) error) (err error) {
	db, tx, err := openReadOnly(ctx, path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	defer func() { _ = tx.Rollback() }()
	version, err := readSchemaVersion(ctx, tx)
	if err != nil {
		return err
	}
	if version == 0 {
		return read(SnapshotMeta{Uninitialized: true}, func(DocumentDefinition) (Document, error) {
			return Document{}, ErrNotFound
		})
	}
	watermarkSeq, err := conversationWatermarkSeq(ctx, tx, RootConversationID)
	if err != nil {
		return err
	}
	return read(SnapshotMeta{
		SchemaVersion: version,
		WatermarkSeq:  watermarkSeq,
	}, snapshotDocumentReader(ctx, tx, RootConversationID))
}

// ReadConversationSnapshot reads one conversation's metadata, entries,
// submissions and documents in a single read-only transaction. A database at
// PRAGMA user_version == 0 delivers Meta.Uninitialized with a nil error.
func ReadConversationSnapshot(ctx context.Context, path, conversationID string, read func(ConversationSnapshot) error) error {
	return readConversationSnapshot(ctx, path, conversationID, submissionsOfConversation, read)
}

// ReadRecentConversationSnapshot loads the last two primary receipts in admission order.
func ReadRecentConversationSnapshot(ctx context.Context, path, conversationID string, read func(ConversationSnapshot) error) error {
	return readConversationSnapshot(ctx, path, conversationID, "SELECT * FROM (SELECT "+submissionColumns+
		" FROM submissions WHERE conversation_id = ? AND is_primary = 1 ORDER BY generation_id DESC, id DESC LIMIT 2) ORDER BY generation_id ASC, id ASC", read)
}

func readConversationSnapshot(ctx context.Context, path, conversationID, submissionQuery string, read func(ConversationSnapshot) error) (err error) {
	if conversationID == "" {
		conversationID = RootConversationID
	}
	db, tx, err := openReadOnly(ctx, path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	defer func() { _ = tx.Rollback() }()
	version, err := readSchemaVersion(ctx, tx)
	if err != nil {
		return err
	}
	if version == 0 {
		return read(ConversationSnapshot{
			Meta: SnapshotMeta{Uninitialized: true},
			Document: func(DocumentDefinition) (Document, error) {
				return Document{}, ErrNotFound
			},
			Task: func(TaskID) (Task, error) {
				return Task{}, ErrNotFound
			},
		})
	}
	watermarkSeq, err := conversationWatermarkSeq(ctx, tx, conversationID)
	if err != nil {
		return err
	}
	snap := ConversationSnapshot{
		Meta:     SnapshotMeta{SchemaVersion: version, WatermarkSeq: watermarkSeq},
		Document: snapshotDocumentReader(ctx, tx, conversationID),
		Task:     snapshotTaskReader(ctx, tx),
	}
	conv, err := scanConversation(tx.QueryRowContext(ctx, "SELECT "+conversationColumns+" FROM conversations WHERE id = ?", conversationID))
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	snap.Conversation = conv
	entryRows, err := tx.QueryContext(ctx, "SELECT "+entryColumns+" FROM entries WHERE conversation_id = ? ORDER BY seq ASC", conversationID)
	if err != nil {
		return err
	}
	for entryRows.Next() {
		entry, scanErr := scanEntry(entryRows)
		if scanErr != nil {
			_ = entryRows.Close()
			return scanErr
		}
		snap.Entries = append(snap.Entries, entry)
	}
	if err := errors.Join(entryRows.Err(), entryRows.Close()); err != nil {
		return err
	}
	submissionRows, err := tx.QueryContext(ctx, submissionQuery, conversationID)
	if err != nil {
		return err
	}
	for submissionRows.Next() {
		sub, scanErr := scanSubmission(submissionRows)
		if scanErr != nil {
			_ = submissionRows.Close()
			return scanErr
		}
		snap.Submissions = append(snap.Submissions, sub)
	}
	if err := errors.Join(submissionRows.Err(), submissionRows.Close()); err != nil {
		return err
	}
	return read(snap)
}

// ReadSnapshotWithTasks reads committed root-conversation documents and task
// receipts in one read-only transaction, without taking ownership of the
// scheduler.
func ReadSnapshotWithTasks(ctx context.Context, path string, read func(func(DocumentDefinition) (Document, error), func(TaskID) (Task, error)) error) (err error) {
	db, tx, err := openReadOnly(ctx, path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	defer func() { _ = tx.Rollback() }()
	version, err := readSchemaVersion(ctx, tx)
	if err != nil {
		return err
	}
	if version == 0 {
		return read(func(DocumentDefinition) (Document, error) {
			return Document{}, ErrNotFound
		}, func(TaskID) (Task, error) {
			return Task{}, ErrNotFound
		})
	}
	return read(snapshotDocumentReader(ctx, tx, RootConversationID), snapshotTaskReader(ctx, tx))
}
