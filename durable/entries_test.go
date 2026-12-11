package durable

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func TestEntriesAppendOrderUniqueIDsAndConversationIsolation(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	r, err := Open(filepath.Join(t.TempDir(), "entries.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Errorf("close runtime: %v", err)
		}
	})

	if err := r.Transaction(ctx, func(tx *Tx) error {
		return tx.EnsureConversation(Conversation{ID: "child-1", ParentID: RootConversationID, Kind: "child"})
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.Transaction(ctx, func(tx *Tx) error {
		return tx.EnsureConversation(Conversation{ID: "child-1", ParentID: RootConversationID, Kind: "child"})
	}); err != nil {
		t.Fatalf("EnsureConversation must be idempotent: %v", err)
	}

	if err := r.Transaction(ctx, func(tx *Tx) error {
		for _, id := range []string{"e1", "e2", "e3"} {
			if _, err := tx.AppendEntry(RootConversationID, EntryRecord{
				ID: id, ParentID: "parent", Type: "message", Data: []byte(`{"id":"` + id + `"}`),
			}); err != nil {
				return err
			}
		}
		_, err := tx.AppendEntry("child-1", EntryRecord{ID: "e1", Type: "message", Data: []byte(`{"child":true}`)})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	// A duplicate id inside one conversation must be rejected by the UNIQUE index.
	err = r.Transaction(ctx, func(tx *Tx) error {
		_, err := tx.AppendEntry(RootConversationID, EntryRecord{ID: "e1", Type: "message", Data: []byte(`{}`)})
		return err
	})
	if err == nil {
		t.Fatal("duplicate entry id in one conversation must fail")
	}

	var root, child []EntryRecord
	var rootConv, childConv Conversation
	if err := r.Transaction(ctx, func(tx *Tx) error {
		var err error
		root, err = tx.Entries(RootConversationID)
		if err != nil {
			return err
		}
		child, err = tx.Entries("child-1")
		if err != nil {
			return err
		}
		rootConv, err = tx.Conversation(RootConversationID)
		if err != nil {
			return err
		}
		childConv, err = tx.Conversation("child-1")
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if len(root) != 3 || root[0].ID != "e1" || root[1].ID != "e2" || root[2].ID != "e3" {
		t.Fatalf("root entries out of order: %+v", root)
	}
	if root[0].Seq >= root[1].Seq || root[1].Seq >= root[2].Seq {
		t.Fatalf("root entry seq must increase: %+v", root)
	}
	if len(child) != 1 || child[0].ID != "e1" || child[0].ConversationID != "child-1" {
		t.Fatalf("child entries: %+v", child)
	}
	if rootConv.EntryCount != 3 || rootConv.HeadEntryID != "e3" {
		t.Fatalf("root conversation head/count = %+v", rootConv)
	}
	if childConv.EntryCount != 1 || childConv.HeadEntryID != "e1" {
		t.Fatalf("child conversation head/count = %+v", childConv)
	}

	if err := r.Transaction(ctx, func(tx *Tx) error {
		entry, err := tx.EntryByID(RootConversationID, "e2")
		if err != nil {
			return err
		}
		if entry.ID != "e2" || string(entry.Data) != `{"id":"e2"}` {
			return errors.New("EntryByID returned the wrong row")
		}
		if _, err := tx.EntryByID(RootConversationID, "missing"); !errors.Is(err, ErrNotFound) {
			return errors.New("missing entry must report ErrNotFound")
		}
		if _, err := tx.Conversation("missing"); !errors.Is(err, ErrNotFound) {
			return errors.New("missing conversation must report ErrNotFound")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAppendEntryValidation(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	r, err := Open(filepath.Join(t.TempDir(), "entries-validate.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Errorf("close runtime: %v", err)
		}
	})

	for name, record := range map[string]EntryRecord{
		"missing id":   {Type: "message"},
		"missing type": {ID: "e1"},
	} {
		t.Run(name, func(t *testing.T) {
			err := r.Transaction(ctx, func(tx *Tx) error {
				_, err := tx.AppendEntry(RootConversationID, record)
				return err
			})
			if err == nil {
				t.Fatalf("%s must be rejected", name)
			}
		})
	}
	if err := r.Transaction(ctx, func(tx *Tx) error {
		_, err := tx.AppendEntry("", EntryRecord{ID: "e1", Type: "message"})
		return err
	}); err == nil {
		t.Fatal("an empty conversation id must be rejected")
	}
}

func TestConversationForeignKeysAndEmptyConversationDocNormalization(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	r, err := Open(filepath.Join(t.TempDir(), "fk-and-norm.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Errorf("close runtime: %v", err)
		}
	})
	if err := r.Register(TaskDefinition{
		Kind: "noop", Version: 1, InitialPhase: "done",
		Phases: map[string]PhaseFunc{
			"done": func(ctx context.Context, task *TaskContext) error {
				return task.Commit(ctx, func(tx *Tx) error { return tx.Complete(nil) })
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Empty conversation id must normalize to RootConversationID on both write and read.
	docDef := DocumentDefinition{Key: "norm.doc", Version: 1}
	if err := r.Transaction(ctx, func(tx *Tx) error {
		if err := tx.PutConversationDocument("", docDef, "v1"); err != nil {
			return err
		}
		got, err := tx.Document(docDef)
		if err != nil {
			return err
		}
		if got.Record.ConversationID != RootConversationID || string(got.Value) != `"v1"` {
			return errors.New("empty conversation write did not normalize to root")
		}
		gotEmpty, err := tx.ConversationDocument("", docDef)
		if err != nil || string(gotEmpty.Value) != `"v1"` {
			return errors.New("empty conversation read did not normalize to root")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Tasks and document_records must reject unknown conversations via FK.
	if err := r.Transaction(ctx, func(tx *Tx) error {
		_, err := tx.Submit(Submission{Kind: "noop", Version: 1, ConversationID: "missing-conv"})
		return err
	}); err == nil {
		t.Fatal("submitting task for non-existent conversation must fail")
	}
	if err := r.Transaction(ctx, func(tx *Tx) error {
		return tx.PutConversationDocument("missing-conv", docDef, "v2")
	}); err == nil {
		t.Fatal("writing document for non-existent conversation must fail")
	}

	// Tools table FK must forbid mismatch between tools.conversation_id and tasks.conversation_id.
	var taskID TaskID
	if err := r.Transaction(ctx, func(tx *Tx) error {
		if err := tx.EnsureConversation(Conversation{ID: "child-1", ParentID: RootConversationID, Kind: "child"}); err != nil {
			return err
		}
		var err error
		taskID, err = tx.Submit(Submission{Kind: "noop", Version: 1, ConversationID: RootConversationID})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.Transaction(ctx, func(tx *Tx) error {
		_, err := tx.exec(`INSERT INTO tools (task_id, key, conversation_id, intent_id, name, arguments, replay, status)
			VALUES (?, 'k1', 'child-1', 'intent-bad', 'echo', '{}', 'safe', 'intent')`, taskID)
		return err
	}); err == nil {
		t.Fatal("inserting tool with conversation mismatch against task must fail FK")
	}
}
