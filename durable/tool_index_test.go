package durable

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
)

func TestToolIndexRecordSettleAndConflict(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	rt, err := Open(filepath.Join(t.TempDir(), "tools.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rt.Close(); err != nil {
			t.Errorf("close runtime: %v", err)
		}
	}()

	if err := rt.Register(TaskDefinition{
		Kind: "tool", Version: 1, InitialPhase: "run",
		Phases: map[string]PhaseFunc{"run": func(context.Context, *TaskContext) error { return nil }},
	}); err != nil {
		t.Fatal(err)
	}

	var taskID TaskID
	if err := rt.Transaction(ctx, func(tx *Tx) error {
		var err error
		taskID, err = tx.Submit(Submission{Key: "job", Kind: "tool", Version: 1})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	intent := ToolIntent{
		TaskID: taskID, Key: "write/0", Name: "write",
		Arguments: json.RawMessage(`{"path":"a.txt"}`), Replay: ReplayContained,
		SnapshotRef: "snap-1", CanonicalPath: "/tmp/a.txt",
	}
	if err := rt.Transaction(ctx, func(tx *Tx) error {
		recorded, err := tx.RecordToolIntent(intent)
		if err != nil {
			return err
		}
		if recorded.ID == "" || recorded.ConversationID != RootConversationID {
			t.Fatalf("recorded intent = %+v", recorded)
		}
		intent.ID = recorded.ID
		// An identical unsettled intent is reused, including its ID.
		again, err := tx.RecordToolIntent(intent)
		if err != nil {
			return err
		}
		if again.ID != recorded.ID {
			t.Fatalf("reused intent ID = %q, want %q", again.ID, recorded.ID)
		}
		// A different request for the same key conflicts.
		downgrade := intent
		downgrade.Replay = ReplayUnsafe
		if _, err := tx.RecordToolIntent(downgrade); !errors.Is(err, ErrConflict) {
			t.Fatalf("downgrade error = %v, want ErrConflict", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := rt.Transaction(ctx, func(tx *Tx) error {
		record, err := tx.GetToolRecord(taskID, "write/0")
		if err != nil {
			return err
		}
		if record.Status != ToolIntentStatus || record.Intent.SnapshotRef != "snap-1" ||
			record.Intent.CanonicalPath != "/tmp/a.txt" {
			t.Fatalf("record = %+v", record)
		}
		return tx.SettleToolIntent(taskID, "write/0", ToolCompleted, json.RawMessage(`"ok"`), "")
	}); err != nil {
		t.Fatal(err)
	}

	if err := rt.Transaction(ctx, func(tx *Tx) error {
		record, err := tx.GetToolRecord(taskID, "write/0")
		if err != nil {
			return err
		}
		if record.Status != ToolCompleted || string(record.Result) != `"ok"` {
			t.Fatalf("settled record = %+v", record)
		}
		if _, err := tx.GetToolRecord(taskID, "missing"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("missing record error = %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestToolIndexDeleteUnsettledIntent(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	rt, err := OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rt.Close(); err != nil {
			t.Errorf("close runtime: %v", err)
		}
	}()
	if err := rt.Register(TaskDefinition{
		Kind: "tool", Version: 1, InitialPhase: "run",
		Phases: map[string]PhaseFunc{"run": func(context.Context, *TaskContext) error { return nil }},
	}); err != nil {
		t.Fatal(err)
	}
	var taskID TaskID
	if err := rt.Transaction(ctx, func(tx *Tx) error {
		var err error
		taskID, err = tx.Submit(Submission{Key: "job", Kind: "tool", Version: 1})
		if err != nil {
			return err
		}
		_, err = tx.RecordToolIntent(ToolIntent{
			TaskID: taskID, Key: "park", Name: "park",
			Arguments: json.RawMessage(`{}`), Replay: ReplaySafe,
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Transaction(ctx, func(tx *Tx) error {
		if err := tx.DeleteToolIntent(taskID, "park"); err != nil {
			return err
		}
		if _, err := tx.GetToolRecord(taskID, "park"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("deleted record error = %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
