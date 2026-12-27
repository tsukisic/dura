package durable

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestTerminalTaskRetiresLegacyOwnedDocumentRecords(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "owned-retire.sqlite")
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	state := DocumentDefinition{Key: "state", Version: 1}
	taskDef := TaskDefinition{
		Kind: "owner", Version: 1, InitialPhase: "start",
		Phases: map[string]PhaseFunc{
			"start": func(ctx context.Context, task *TaskContext) error {
				return task.Commit(ctx, func(tx *Tx) error { return tx.Complete("done") })
			},
		},
	}
	if err := r.Register(taskDef); err != nil {
		t.Fatal(err)
	}

	var owner TaskID
	var ownedDocID DocumentID
	if err := r.Transaction(ctx, func(tx *Tx) error {
		var err error
		owner, err = tx.Submit(Submission{Kind: "owner", Version: 1})
		if err != nil {
			return err
		}
		if err := tx.PutDocument(state, "global"); err != nil {
			return err
		}
		doc, err := tx.createDocument(RootConversationID, owner, state.Key, state.Version, []byte(`"owned"`))
		if err != nil {
			return err
		}
		ownedDocID = doc.Record.ID
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	var retiredAt int64
	if err := r.db.QueryRowContext(ctx, `SELECT coalesce(retired_at, 0) FROM document_records WHERE id = ?`, ownedDocID).Scan(&retiredAt); err != nil {
		t.Fatal(err)
	}
	if retiredAt == 0 {
		t.Fatalf("expected task-owned document %d to be retired on terminal commit", ownedDocID)
	}
	if got, err := r.Snapshot(ctx, state); err != nil || string(got.Value) != `"global"` {
		t.Fatalf("global document affected by task retirement: %+v, %v", got, err)
	}
}

func TestGetOrCreateDocumentAcrossReopen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "policies.sqlite")
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}

	initial := DocumentDefinition{Key: "initial", Version: 2}
	if _, err := r.Snapshot(ctx, initial); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing document read: %v", err)
	}
	if err := r.Transaction(ctx, func(tx *Tx) error {
		_, err := tx.GetOrCreateDocument(initial, func() (any, error) { return "initialized", nil })
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	var stored Document
	if err := ReadSnapshot(ctx, path, func(document func(DocumentDefinition) (Document, error)) error {
		var err error
		stored, err = document(initial)
		return err
	}); err != nil || string(stored.Value) != `"initialized"` || stored.Revision != 1 {
		t.Fatalf("reopened document: %+v (%s), %v", stored, stored.Value, err)
	}
}
