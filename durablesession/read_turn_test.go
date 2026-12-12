package durablesession

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/dura/durable"
)

func TestReadTurnScopesKeyAndAnswerToConversation(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	rt, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		if err := tx.EnsureConversation(durable.Conversation{ID: "child", ParentID: durable.RootConversationID}); err != nil {
			return err
		}
		for _, conv := range []string{durable.RootConversationID, "child"} {
			data := []byte(`{"id":"answer","message":{"role":"assistant","content":[{"type":"text","text":"` + conv + `"},{"type":"thinking","text":"private"},{"type":"text","text":"done"}]}}`)
			if _, err := tx.AppendEntry(conv, durable.EntryRecord{ID: "answer", Type: "message", Data: data}); err != nil {
				return err
			}
			if _, err := tx.PutSubmission(durable.TurnSubmission{
				ConversationID: conv, TurnKey: "same-key", AnswerEntryID: "answer", Status: durable.SubmissionCompleted,
			}); err != nil {
				return err
			}
		}
		if _, err := tx.AppendEntry(durable.RootConversationID, durable.EntryRecord{
			ID: "corrupt", Type: "message", Data: []byte("{"),
		}); err != nil {
			return err
		}
		if _, err := tx.PutSubmission(durable.TurnSubmission{
			TurnKey: "corrupt-key", AnswerEntryID: "corrupt", Status: durable.SubmissionCompleted,
		}); err != nil {
			return err
		}
		return putStateConv(tx, "child", persistedState{Active: 42})
	}); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		conv, summary string
		active        durable.TaskID
	}{
		{conv: "", summary: durable.RootConversationID + "\ndone"},
		{conv: "child", summary: "child\ndone", active: 42},
	} {
		got, active, found, err := ReadTurn(ctx, path, tc.conv, "same-key")
		if err != nil || !found || active != tc.active || got.Status != "completed" || got.Summary != tc.summary {
			t.Fatalf("%q: got %+v, active=%d, found=%t, err=%v", tc.conv, got, active, found, err)
		}
	}
	if _, active, found, err := ReadTurn(ctx, path, "child", "missing"); err != nil || found || active != 42 {
		t.Fatalf("missing key: active=%d, found=%t, err=%v", active, found, err)
	}
	if _, _, _, err := ReadTurn(ctx, path, "", "corrupt-key"); err == nil {
		t.Fatal("malformed answer entry was accepted")
	}
}

func TestReadTurnRejectsOldSchemaAndAcceptsEmptyDatabase(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	got, active, found, err := ReadTurn(ctx, path, "", "any")
	if err != nil || found || active != 0 || got != (TurnRecord{}) {
		t.Fatalf("empty database: got %+v, active=%d, found=%t, err=%v", got, active, found, err)
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, "PRAGMA user_version = 7")
	if err := errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := ReadTurn(ctx, path, "", "any"); !errors.Is(err, durable.ErrUnsupportedSchema) {
		t.Fatalf("old database schema: %v", err)
	}
}
