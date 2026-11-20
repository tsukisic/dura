package durable

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// DocumentDefinition identifies a versioned JSON document. Migrate converts
// an older stored version to the requested version. It must be pure.
type DocumentDefinition struct {
	Key     string
	Version int
	History DocumentHistory
	Fork    DocumentForkMode
	Migrate func(value json.RawMessage, fromVersion int) (any, error)
}

// DocumentHistory controls revision retention and eligibility for deferred writes.
// The zero value keeps all stored revisions.
type DocumentHistory string

const (
	// HistoryLatest allows deferred updates and keeps all stored revisions.
	HistoryLatest DocumentHistory = "latest"
	// HistorySnapshot allows deferred updates and stores only the last value
	// per incarnation. Revision numbers and commit publications keep advancing.
	// A slow watcher skips replaced values. Historical reads of replaced
	// revisions return ErrNotFound.
	HistorySnapshot DocumentHistory = "snapshot"
)

// Document is a detached revision. Snapshot and subscription reads may
// migrate Value in memory and report the original version in StoredVersion.
type Document struct {
	Key           string
	Revision      int64
	Version       int
	StoredVersion int
	Value         json.RawMessage
	Record        DocumentRecord
	Commit        CommitSeq
	// Deferred marks live content ahead of this stored Revision and Commit.
	Deferred bool
	// Carry the writer's retention policy through deferred flushes.
	snapshotOnly bool
}

func (def DocumentDefinition) validate() error {
	if def.Key == "" || def.Version < 1 {
		return errors.New("durable: a document requires a key and positive version")
	}
	return nil
}

// DocumentID identifies one lifetime of a document, even when its key is reused.
type DocumentID int64

// DocumentRecord describes the lifetime of one document. Owner is zero for
// global documents. RetiredAt is zero while the document is current.
type DocumentRecord struct {
	ID        DocumentID
	Key       string
	Owner     TaskID
	CreatedAt CommitSeq
	RetiredAt CommitSeq
}

type DocumentChangeKind string

const (
	DocumentChanged DocumentChangeKind = "change"
	DocumentRetired DocumentChangeKind = "retire"
	DocumentCopied  DocumentChangeKind = "copy"
)

// DocumentChange describes a stored change. A retirement supersedes any
// content change to the same incarnation in that commit.
type DocumentChange struct {
	Kind           DocumentChangeKind
	Record         DocumentRecord
	Revision       int64
	Source         DocumentID
	SourceAt       CommitSeq
	SourceRevision int64
}

const documentColumns = `r.id, r.key, coalesce(r.owner, 0), r.created_at,
	coalesce(r.retired_at, 0), d.revision, d.version, d.value, d.commit_seq`
const documentRows = "SELECT " + documentColumns + " FROM document_records r JOIN documents d ON d.document_id = r.id"
const documentAddress = "coalesce(r.owner, 0) = ? AND r.key = ?"
const currentDocument = documentRows + " WHERE " + documentAddress + " AND r.retired_at IS NULL ORDER BY d.revision DESC LIMIT 1"
const asOfDocument = documentRows + " WHERE " + documentAddress + `
	AND r.created_at <= ? AND (r.retired_at IS NULL OR r.retired_at > ?) AND d.commit_seq <= ?
	AND ? <= (SELECT coalesce(max(seq), 0) FROM commits)
	ORDER BY r.id DESC, d.revision DESC LIMIT 1`

func scanDocument(row rowScanner) (Document, error) {
	var doc Document
	var value []byte
	err := row.Scan(&doc.Record.ID, &doc.Record.Key, &doc.Record.Owner, &doc.Record.CreatedAt,
		&doc.Record.RetiredAt, &doc.Revision, &doc.StoredVersion, &value, &doc.Commit)
	if errors.Is(err, sql.ErrNoRows) {
		return Document{}, ErrNotFound
	}
	doc.Key, doc.Version, doc.Value = doc.Record.Key, doc.StoredVersion, value
	return doc, err
}

func (def DocumentDefinition) materialize(doc Document) (Document, error) {
	doc.snapshotOnly = def.History == HistorySnapshot
	if doc.Version == def.Version {
		return doc, nil
	}
	if doc.Version > def.Version || def.Migrate == nil {
		return Document{}, fmt.Errorf("%w: %s stored at v%d, requested v%d",
			ErrDocumentVersion, doc.Key, doc.Version, def.Version)
	}
	value, err := def.Migrate(bytes.Clone(doc.Value), doc.Version)
	if err != nil {
		return Document{}, fmt.Errorf("durable: migrate %s from v%d: %w", doc.Key, doc.Version, err)
	}
	doc.Value, err = json.Marshal(value)
	if err != nil {
		return Document{}, err
	}
	doc.Version = def.Version
	return doc, nil
}

// Snapshot returns the current document without persisting a migration.
func (r *Runtime) Snapshot(ctx context.Context, def DocumentDefinition) (Document, error) {
	if err := def.validate(); err != nil {
		return Document{}, err
	}
	if _, err := r.updates(); err != nil {
		return Document{}, err
	}
	doc, err := r.snapshotLive(ctx, def.Key)
	if err != nil {
		return Document{}, err
	}
	if doc.Deferred && doc.StoredVersion != def.Version {
		err := r.Transaction(ctx, func(tx *Tx) error {
			stored, err := tx.currentDocument(0, def.Key)
			if err != nil {
				return err
			}
			tx.acquireDocument(stored)
			if err := tx.storeAcquired(); err != nil {
				return r.failStorage(err)
			}
			return nil
		})
		if err != nil {
			return Document{}, err
		}
		return r.readDocument(ctx, def, currentDocument, 0, def.Key)
	}
	return def.materialize(doc)
}

func (r *Runtime) snapshotLive(ctx context.Context, key string) (Document, error) {
	if err := r.lockRead(ctx); err != nil {
		return Document{}, err
	}
	defer r.unlockPublished()
	if held, ok := r.held[documentKey{key: key}]; ok {
		return held.detached(), nil
	}
	return scanDocument(r.db.QueryRowContext(ctx, currentDocument, 0, key))
}

// SnapshotAt returns a revision of the most recent incarnation of the key.
func (r *Runtime) SnapshotAt(ctx context.Context, def DocumentDefinition, revision int64) (Document, error) {
	return r.readDocument(ctx, def, documentRows+` WHERE d.revision = ? AND r.id = (
		SELECT id FROM document_records WHERE owner IS NULL AND key = ? ORDER BY id DESC LIMIT 1)`, revision, def.Key)
}

// SnapshotAsOf returns the document that was live at the given commit.
// Commit zero addresses the database baseline.
func (r *Runtime) SnapshotAsOf(ctx context.Context, def DocumentDefinition, at CommitSeq) (Document, error) {
	if at < 0 {
		return Document{}, errors.New("durable: invalid document commit")
	}
	return r.readDocument(ctx, def, asOfDocument, 0, def.Key, at, at, at, at)
}

// SnapshotTaskDocument reads a task-owned document while its owner is live.
func (r *Runtime) SnapshotTaskDocument(ctx context.Context, owner TaskID, def DocumentDefinition) (Document, error) {
	if owner <= 0 {
		return Document{}, errors.New("durable: a task document requires a positive owner ID")
	}
	return r.readDocument(ctx, def, currentDocument, owner, def.Key)
}

func (r *Runtime) readDocument(ctx context.Context, def DocumentDefinition, query string, args ...any) (Document, error) {
	if err := def.validate(); err != nil {
		return Document{}, err
	}
	if _, err := r.updates(); err != nil {
		return Document{}, err
	}
	doc, err := scanDocument(r.queryPublished(ctx, query, args...))
	if err != nil {
		return Document{}, err
	}
	return def.materialize(doc)
}

// Document reads the current document in this transaction. Typed access
// stages a newer version if migration is required.
func (tx *Tx) Document(def DocumentDefinition) (Document, error) {
	return tx.document(0, def)
}

// TaskDocument is Document scoped to an existing live task.
func (tx *Tx) TaskDocument(owner TaskID, def DocumentDefinition) (Document, error) {
	if err := tx.requireDocumentOwner(owner); err != nil {
		return Document{}, err
	}
	return tx.document(owner, def)
}

func (tx *Tx) requireDocumentOwner(owner TaskID) error {
	if owner <= 0 {
		return errors.New("durable: a task document requires a positive owner ID")
	}
	task, err := tx.GetTask(owner)
	if err != nil {
		return err
	}
	if task.Status.Terminal() {
		return ErrDocumentRetired
	}
	if tx.task != nil && tx.task.task.ID == owner && tx.next != nil && tx.next.status.Terminal() {
		live, err := tx.hasLiveChildren(owner)
		if err != nil {
			return err
		}
		if !live {
			return ErrDocumentRetired
		}
	}
	return nil
}

func (tx *Tx) document(owner TaskID, def DocumentDefinition) (Document, error) {
	if err := tx.check(); err != nil {
		return Document{}, err
	}
	if err := def.validate(); err != nil {
		return Document{}, err
	}
	doc, err := tx.currentDocument(owner, def.Key)
	if err != nil {
		return Document{}, err
	}
	tx.setDocumentPolicy(doc, def)
	doc = tx.acquireDocument(doc)
	doc, err = def.materialize(doc)
	if err != nil {
		return Document{}, err
	}
	if doc.StoredVersion != doc.Version {
		return tx.writeDocument(doc, doc.Value)
	}
	return doc, nil
}

// GetOrCreateDocument calls initial in the transaction if the key is absent.
func (tx *Tx) GetOrCreateDocument(def DocumentDefinition, initial func() (any, error)) (Document, error) {
	return tx.getOrCreateDocument(0, def, initial)
}

// GetOrCreateTaskDocument acquires a document scoped to owner.
func (tx *Tx) GetOrCreateTaskDocument(owner TaskID, def DocumentDefinition, initial func() (any, error)) (Document, error) {
	if err := tx.requireDocumentOwner(owner); err != nil {
		return Document{}, err
	}
	return tx.getOrCreateDocument(owner, def, initial)
}

func (tx *Tx) getOrCreateDocument(owner TaskID, def DocumentDefinition, initial func() (any, error)) (Document, error) {
	doc, err := tx.document(owner, def)
	if err != ErrNotFound {
		return doc, err
	}
	if initial == nil {
		return Document{}, errors.New("durable: missing document initializer")
	}
	value, err := initial()
	if err != nil {
		return Document{}, err
	}
	data, err := json.Marshal(value)
	if err != nil {
		return Document{}, err
	}
	return tx.createDocument(owner, def.Key, def.Version, data)
}

// PutDocument creates or replaces a document. Multiple writes, including
// migration, produce one final revision per incarnation in a commit.
func (tx *Tx) PutDocument(def DocumentDefinition, value any) error {
	return tx.putDocument(0, def, value)
}

// PutTaskDocument writes a document owned by an existing live task.
func (tx *Tx) PutTaskDocument(owner TaskID, def DocumentDefinition, value any) error {
	if err := tx.requireDocumentOwner(owner); err != nil {
		return err
	}
	return tx.putDocument(owner, def, value)
}

func (tx *Tx) putDocument(owner TaskID, def DocumentDefinition, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	doc, err := tx.document(owner, def)
	switch err {
	case ErrNotFound:
		_, err = tx.createDocument(owner, def.Key, def.Version, data)
	case nil:
		_, err = tx.writeDocument(doc, data)
	}
	return err
}

func (tx *Tx) createDocument(owner TaskID, key string, version int, data []byte) (Document, error) {
	seq, err := tx.commitSequence()
	if err != nil {
		return Document{}, err
	}
	var record DocumentRecord
	record.Key, record.Owner, record.CreatedAt = key, owner, seq
	err = tx.mutateReturning(&record.ID, `INSERT INTO document_records (owner, key, created_at)
		VALUES (nullif(?, 0), ?, ?) RETURNING id`, owner, key, seq)
	if err != nil {
		return Document{}, err
	}
	return tx.writeDocument(Document{Key: key, Record: record, Version: version}, data)
}

func (tx *Tx) writeDocument(doc Document, data []byte) (Document, error) {
	seq, err := tx.commitSequence()
	if err != nil {
		return Document{}, err
	}
	if doc.Commit != seq {
		if _, candidate := tx.policies[doc.Record.ID]; candidate {
			if tx.docBaselines == nil {
				tx.docBaselines = make(map[DocumentID]CommitSeq)
			}
			tx.docBaselines[doc.Record.ID] = doc.Commit
		}
		doc.Revision++
	}
	if _, err := tx.mutate(`INSERT INTO documents (document_id, revision, version, value, commit_seq)
		VALUES (?, ?, ?, ?, ?) ON CONFLICT(document_id, revision)
		DO UPDATE SET version = excluded.version, value = excluded.value`,
		doc.Record.ID, doc.Revision, doc.Version, data, seq); err != nil {
		return Document{}, err
	}
	if doc.snapshotOnly && doc.Revision > 1 {
		if _, err := tx.mutate("DELETE FROM documents WHERE document_id = ? AND revision < ?", doc.Record.ID, doc.Revision); err != nil {
			return Document{}, err
		}
	}
	doc.StoredVersion, doc.Commit, doc.Value, doc.Deferred = doc.Version, seq, bytes.Clone(data), false
	if _, candidate := tx.policies[doc.Record.ID]; candidate {
		if tx.docValues == nil {
			tx.docValues = make(map[DocumentID]Document)
		}
		staged := doc
		staged.Value = bytes.Clone(doc.Value)
		tx.docValues[doc.Record.ID] = staged
	}
	tx.noteDocument(DocumentChange{Kind: DocumentChanged, Record: doc.Record, Revision: doc.Revision})
	return doc, nil
}

// RetireDocument ends the current lifetime, if any, at this commit.
func (tx *Tx) RetireDocument(key string) error { return tx.retireDocument(0, key) }

// RetireTaskDocument ends the current lifetime at an owned key, if any.
func (tx *Tx) RetireTaskDocument(owner TaskID, key string) error {
	if err := tx.requireDocumentOwner(owner); err != nil {
		return err
	}
	return tx.retireDocument(owner, key)
}

func (tx *Tx) retireDocument(owner TaskID, key string) error {
	if err := tx.check(); err != nil {
		return err
	}
	if key == "" {
		return errors.New("durable: a document key is required")
	}
	doc, err := tx.currentDocument(owner, key)
	switch {
	case errors.Is(err, ErrNotFound):
		return nil
	case err != nil:
		return err
	default:
		doc = tx.acquireDocument(doc)
		if doc.Deferred {
			if _, err := tx.writeDocument(doc, doc.Value); err != nil {
				return err
			}
		}
		return tx.retireDocumentRecord(doc.Record)
	}
}

func (tx *Tx) retireDocumentRecord(record DocumentRecord) error {
	seq, err := tx.commitSequence()
	if err != nil {
		return err
	}
	if _, err := tx.mutate("UPDATE document_records SET retired_at = ? WHERE id = ?", seq, record.ID); err != nil {
		return err
	}
	record.RetiredAt = seq
	tx.noteDocument(DocumentChange{Kind: DocumentRetired, Record: record})
	return nil
}

func (tx *Tx) retireTaskDocuments(owner TaskID) error {
	rows, err := tx.query(`SELECT id, key, created_at FROM document_records
		WHERE owner = ? AND retired_at IS NULL`, owner)
	if err != nil {
		return err
	}
	defer rows.Close()
	var records []DocumentRecord
	for rows.Next() {
		record := DocumentRecord{Owner: owner}
		if err := rows.Scan(&record.ID, &record.Key, &record.CreatedAt); err != nil {
			return err
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, record := range records {
		if err := tx.retireDocumentRecord(record); err != nil {
			return err
		}
	}
	return nil
}
