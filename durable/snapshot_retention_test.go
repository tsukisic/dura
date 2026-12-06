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

func TestSnapshotRetentionOnFlush(t *testing.T) {
	path := filepath.Join(t.TempDir(), "retention.sqlite")
	r, err := durable.OpenWithOptions(path, durable.Options{PersistWithin: durable.DeferUntilFlush})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Adopt an existing progress document that has multiple stored revisions.
	def := progressDocument
	putCommitDocument(t, r, def, "first", durable.CommitOptions{})
	putCommitDocument(t, r, def, "second", durable.CommitOptions{})
	requireCommitDocument(t, r, def, `"second"`, 2, false)

	def.History = durable.HistorySnapshot
	putCommitDocument(t, r, def, "third", durable.CommitOptions{Persistence: durable.PersistDeferred})
	requireCommitDocument(t, r, def, `"third"`, 2, true)

	// Independent read-only reader still sees stored revision 2 before Close flushes deferred state.
	var beforeFlush durable.Document
	if err := durable.ReadSnapshot(ctx, path, func(document func(durable.DocumentDefinition) (durable.Document, error)) error {
		var err error
		beforeFlush, err = document(def)
		return err
	}); err != nil || beforeFlush.Revision != 2 || string(beforeFlush.Value) != `"second"` {
		t.Fatalf("stored base while held: %+v (%s), %v", beforeFlush, beforeFlush.Value, err)
	}

	// Close() flushes deferred writes via tx.flushDeferred(false); verify via independent read-only reader.
	if err := r.Close(); err != nil {
		t.Fatalf("Close flush: %v", err)
	}
	var afterClose durable.Document
	if err := durable.ReadSnapshot(ctx, path, func(document func(durable.DocumentDefinition) (durable.Document, error)) error {
		var err error
		afterClose, err = document(def)
		return err
	}); err != nil || afterClose.Revision != 3 || afterClose.Deferred || string(afterClose.Value) != `"third"` {
		t.Fatalf("independent read after close flush: %+v (%s), %v", afterClose, afterClose.Value, err)
	}

	// Verify HistorySnapshot pruned superseded revisions 1 and 2 from SQLite.
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var rowCount int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM documents WHERE document_id = ?`, afterClose.Record.ID).Scan(&rowCount); err != nil {
		t.Fatal(err)
	}
	if rowCount != 1 {
		t.Fatalf("HistorySnapshot retained %d revisions, want 1", rowCount)
	}
}
