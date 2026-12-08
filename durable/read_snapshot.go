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

// ReadSnapshot reads committed global documents in one read-only transaction.
// It neither starts the scheduler nor acquires the runtime ownership lock.
func ReadSnapshot(ctx context.Context, path string, read func(func(DocumentDefinition) (Document, error)) error) error {
	return ReadSnapshotWithTasks(ctx, path, func(document func(DocumentDefinition) (Document, error), _ func(TaskID) (Task, error)) error {
		return read(document)
	})
}

// ReadSnapshotWithMeta reads committed global documents alongside the schema
// version and version-projected watermark inside one read-only transaction,
// without starting the scheduler or acquiring dura-owner.lock.
//
// When PRAGMA user_version == 0 (a brand-new empty SQLite file before schema
// initialization commits), read receives SnapshotMeta{Uninitialized: true} and
// a nil error.
func ReadSnapshotWithMeta(ctx context.Context, path string, read func(SnapshotMeta, func(DocumentDefinition) (Document, error)) error) (err error) {
	if path == "" {
		return errors.New("durable: a database file path is required")
	}
	path, err = databasePath(path)
	if err != nil {
		return err
	}
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "mode=ro&_pragma=busy_timeout%28200%29"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var version int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version == 0 {
		return read(SnapshotMeta{Uninitialized: true}, func(DocumentDefinition) (Document, error) {
			return Document{}, ErrNotFound
		})
	}
	if version < 1 || version > schemaVersion {
		return fmt.Errorf("durable: unsupported schema version %d", version)
	}
	var watermarkSeq int64
	if version == 1 || version == 2 {
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(revision), 0) FROM documents`).Scan(&watermarkSeq); err != nil {
			return err
		}
	} else {
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM commits`).Scan(&watermarkSeq); err != nil {
			return err
		}
	}
	document := snapshotDocumentReader(ctx, tx, version)
	return read(SnapshotMeta{
		SchemaVersion: version,
		WatermarkSeq:  watermarkSeq,
	}, document)
}

func snapshotDocumentReader(ctx context.Context, tx *sql.Tx, version int) func(DocumentDefinition) (Document, error) {
	return func(def DocumentDefinition) (Document, error) {
		if err := def.validate(); err != nil {
			return Document{}, err
		}
		var doc Document
		var err error
		if version <= 2 {
			doc.Key = def.Key
			var rawVal []byte
			err = tx.QueryRowContext(ctx, `SELECT revision, version, value FROM documents
				WHERE key = ? ORDER BY revision DESC LIMIT 1`, def.Key).Scan(&doc.Revision, &doc.Version, &rawVal)
			doc.Value = rawVal
			doc.StoredVersion = doc.Version
			if errors.Is(err, sql.ErrNoRows) {
				err = ErrNotFound
			}
		} else {
			doc, err = scanDocument(tx.QueryRowContext(ctx, currentDocument, 0, def.Key))
		}
		if err != nil {
			return Document{}, err
		}
		return def.materialize(doc)
	}
}

// ReadSnapshotWithTasks reads committed documents and task receipts in one
// read-only transaction, without taking ownership of the scheduler.
func ReadSnapshotWithTasks(ctx context.Context, path string, read func(func(DocumentDefinition) (Document, error), func(TaskID) (Task, error)) error) (err error) {
	if path == "" {
		return errors.New("durable: a database file path is required")
	}
	path, err = databasePath(path)
	if err != nil {
		return err
	}
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "mode=ro&_pragma=busy_timeout%28200%29"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var version int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version < 1 || version > schemaVersion {
		return fmt.Errorf("durable: unsupported schema version %d", version)
	}
	document := snapshotDocumentReader(ctx, tx, version)
	task := func(id TaskID) (Task, error) {
		columns := taskColumns
		switch {
		case version == 1:
			columns = baseTaskColumns + ", 0, '', 0, 0"
		case version < 5:
			columns = baseTaskColumns + ", cancel_requested, cancel_reason, 0, 0"
		}
		stored, err := scanTask(tx.QueryRowContext(ctx, "SELECT "+columns+" FROM tasks WHERE id = ?", id))
		return stored.Task, err
	}
	return read(document, task)
}
