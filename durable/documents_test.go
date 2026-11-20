package durable_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/gopi/durable"
)

func TestDocumentRollbackAndMigration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := durable.Open(filepath.Join(t.TempDir(), "documents.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	v1 := durable.DocumentDefinition{Key: "receipt", Version: 1}
	v2 := durable.DocumentDefinition{
		Key: v1.Key, Version: 2,
		Migrate: func(value json.RawMessage, _ int) (any, error) {
			return map[string]string{"total": string(value)}, nil
		},
	}
	if err := r.Transaction(ctx, func(tx *durable.Tx) error { return tx.PutDocument(v1, 42) }); err != nil {
		t.Fatal(err)
	}
	read, err := r.Snapshot(ctx, v2)
	if err != nil || read.Revision != 1 || read.StoredVersion != 1 || string(read.Value) != `{"total":"42"}` {
		t.Fatalf("migrated read: %+v, %v", read, err)
	}
	sub, err := r.WatchDocument(v2, read.Revision)
	if err != nil {
		t.Fatal(err)
	}

	rollback := errors.New("roll back this transaction")
	err = r.Transaction(ctx, func(tx *durable.Tx) error {
		if err := tx.PutDocument(v2, map[string]string{"total": "discarded"}); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatal(err)
	}
	original, err := r.Snapshot(ctx, v1)
	if err != nil || original.Revision != 1 || string(original.Value) != "42" {
		t.Fatalf("original after rollback: %+v, %v", original, err)
	}

	if err := r.Transaction(ctx, func(tx *durable.Tx) error {
		if _, err := tx.Document(v2); err != nil {
			return err
		}
		return tx.PutDocument(v2, map[string]string{"total": "84"})
	}); err != nil {
		t.Fatal(err)
	}
	change, err := sub.Next(ctx)
	if err != nil || change.Revision != 2 || change.StoredVersion != 2 || string(change.Value) != `{"total":"84"}` {
		t.Fatalf("committed revision: %+v, %v", change, err)
	}
	if _, err := r.Snapshot(ctx, v1); !errors.Is(err, durable.ErrDocumentVersion) {
		t.Fatalf("older definition: %v", err)
	}
	history, err := r.SnapshotAt(ctx, v1, 1)
	if err != nil || string(history.Value) != "42" {
		t.Fatalf("historical revision: %+v, %v", history, err)
	}
}

func TestForkCopiesStoredRevision(t *testing.T) {
	ctx := context.Background()
	r, err := durable.Open(filepath.Join(t.TempDir(), "fork.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	source := durable.DocumentDefinition{Key: "parent", Version: 1}
	for _, value := range []int{1, 2} {
		if err := r.Transaction(ctx, func(tx *durable.Tx) error { return tx.PutDocument(source, value) }); err != nil {
			t.Fatal(err)
		}
	}
	child, err := r.ForkDocument(ctx, "parent", 1, "child")
	if err != nil || child.Revision != 1 || child.StoredVersion != 1 || string(child.Value) != "1" {
		t.Fatalf("fork: %+v, %v", child, err)
	}
	child.Value[0] = '9'
	childDef := durable.DocumentDefinition{Key: "child", Version: 1}
	current, err := r.Snapshot(ctx, childDef)
	if err != nil || string(current.Value) != "1" {
		t.Fatalf("detached copy: %+v, %v", current, err)
	}
	err = r.Transaction(ctx, func(tx *durable.Tx) error {
		if _, err := tx.ForkDocument("parent", 0, "rollback"); err != nil {
			return err
		}
		return tx.PutDocument(source, 3)
	})
	if !errors.Is(err, durable.ErrConflict) {
		t.Fatalf("concurrent source update: %v", err)
	}
	if _, err := r.Snapshot(ctx, durable.DocumentDefinition{Key: "rollback", Version: 1}); !errors.Is(err, durable.ErrNotFound) {
		t.Fatalf("rolled-back copy: %v", err)
	}
}
