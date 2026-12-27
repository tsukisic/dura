package durable_test

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
)

func TestSnapshotRetentionPrunesSupersededRevisions(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "retention.sqlite")
	r, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Adopt an existing document that has multiple stored revisions, then switch to HistorySnapshot.
	def := durable.DocumentDefinition{Key: "test.progress", Version: 1}
	for _, val := range []string{"first", "second"} {
		if err := r.Transaction(ctx, func(tx *durable.Tx) error {
			return tx.PutDocument(def, val)
		}); err != nil {
			t.Fatal(err)
		}
	}
	doc, err := r.Snapshot(ctx, def)
	if err != nil || doc.Revision != 2 || string(doc.Value) != `"second"` {
		t.Fatalf("before snapshot mode: %+v (%s), %v", doc, doc.Value, err)
	}

	def.History = durable.HistorySnapshot
	if err := r.Transaction(ctx, func(tx *durable.Tx) error {
		return tx.PutDocument(def, "third")
	}); err != nil {
		t.Fatal(err)
	}

	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var afterClose durable.Document
	if err := durable.ReadSnapshot(ctx, path, func(document func(durable.DocumentDefinition) (durable.Document, error)) error {
		var err error
		afterClose, err = document(def)
		return err
	}); err != nil || afterClose.Revision != 3 || string(afterClose.Value) != `"third"` {
		t.Fatalf("independent read after close: %+v (%s), %v", afterClose, afterClose.Value, err)
	}

	// Verify HistorySnapshot pruned superseded revisions 1 and 2 from SQLite,
	// and commits.changes keeps its default '{}' without publication bloat.
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var rowCount int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM documents WHERE document_id = ?`, afterClose.Record.ID).Scan(&rowCount); err != nil {
		t.Fatal(err)
	}
	if rowCount != 1 {
		t.Fatalf("HistorySnapshot retained %d revisions, want 1", rowCount)
	}
	var maxChangesLen int
	if err := db.QueryRowContext(ctx, `SELECT COALESCE(MAX(length(changes)), 0) FROM commits`).Scan(&maxChangesLen); err != nil {
		t.Fatal(err)
	}
	if maxChangesLen > 2 {
		t.Fatalf("commits.changes unexpectedly bloated: max length %d, want <= 2 ('{}')", maxChangesLen)
	}
}
