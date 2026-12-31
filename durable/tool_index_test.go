package durable

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"path/filepath"
	"testing"
)

func TestToolIndexRecordSettleAndConflict(t *testing.T) {
	t.Parallel()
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
	t.Parallel()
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

func TestToolPartialOutputCommitSeqAndSettlement(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "partial.sqlite")
	rt, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			if err := rt.Close(); err != nil {
				t.Errorf("close runtime: %v", err)
			}
		}
	}()

	if err := rt.Register(TaskDefinition{
		Kind: "tool", Version: 1, InitialPhase: "run",
		Phases: map[string]PhaseFunc{"run": func(context.Context, *TaskContext) error { return nil }},
	}); err != nil {
		t.Fatal(err)
	}

	var taskID TaskID
	statuses := []struct {
		key      string
		status   ToolStatus
		preserve bool
	}{
		{key: "k-completed", status: ToolCompleted, preserve: false},
		{key: "k-failed", status: ToolFailed, preserve: false},
		{key: "k-skipped", status: ToolSkipped, preserve: false},
		{key: "k-interrupted", status: ToolInterrupted, preserve: true},
	}
	if err := rt.Transaction(ctx, func(tx *Tx) error {
		var err error
		taskID, err = tx.Submit(Submission{Key: "job", Kind: "tool", Version: 1})
		if err != nil {
			return err
		}
		for _, tc := range statuses {
			if _, err := tx.RecordToolIntent(ToolIntent{
				TaskID: taskID, Key: tc.key, Name: "bash",
				Arguments: json.RawMessage(`{}`), Replay: ReplayUnsafe,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	readCommitSeq := func() int64 {
		t.Helper()
		dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(dbPath), RawQuery: "mode=ro"}
		db, err := sql.Open("sqlite", dsn.String())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		var seq int64
		if err := db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM commits`).Scan(&seq); err != nil {
			t.Fatal(err)
		}
		return seq
	}

	seqBefore := readCommitSeq()
	for _, tc := range statuses {
		if err := rt.Transaction(ctx, func(tx *Tx) error {
			return tx.UpdateToolPartialOutput(taskID, tc.key, "chunk-1:"+tc.key)
		}); err != nil {
			t.Fatalf("UpdateToolPartialOutput(%s): %v", tc.key, err)
		}
		if err := rt.Transaction(ctx, func(tx *Tx) error {
			return tx.UpdateToolPartialOutput(taskID, tc.key, "chunk-2:"+tc.key)
		}); err != nil {
			t.Fatalf("UpdateToolPartialOutput overwrite(%s): %v", tc.key, err)
		}
	}
	if seqAfter := readCommitSeq(); seqAfter != seqBefore {
		t.Fatalf("UpdateToolPartialOutput advanced commit_seq from %d to %d", seqBefore, seqAfter)
	}

	// Missing key returns ErrNotFound.
	if err := rt.Transaction(ctx, func(tx *Tx) error {
		return tx.UpdateToolPartialOutput(taskID, "missing", "nope")
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("UpdateToolPartialOutput(missing) = %v, want ErrNotFound", err)
	}

	// ReadRawSnapshot exposes PartialOutput while status == intent.
	snapBefore, err := ReadRawSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatalf("ReadRawSnapshot before settle: %v", err)
	}
	if len(snapBefore.Tools) != len(statuses) {
		t.Fatalf("tools count = %d, want %d", len(snapBefore.Tools), len(statuses))
	}
	for _, tool := range snapBefore.Tools {
		want := "chunk-2:" + tool.Key
		if tool.Status != ToolIntentStatus || tool.PartialOutput != want {
			t.Fatalf("in-flight raw tool %q = status:%s partial:%q, want intent/%q", tool.Key, tool.Status, tool.PartialOutput, want)
		}
	}

	// Settle each intent and verify clear vs preserve semantics + post-settlement ErrNotFound.
	for _, tc := range statuses {
		if err := rt.Transaction(ctx, func(tx *Tx) error {
			return tx.SettleToolIntent(taskID, tc.key, tc.status, json.RawMessage(`"done"`), "")
		}); err != nil {
			t.Fatalf("SettleToolIntent(%s, %s): %v", tc.key, tc.status, err)
		}
		if err := rt.Transaction(ctx, func(tx *Tx) error {
			rec, err := tx.GetToolRecord(taskID, tc.key)
			if err != nil {
				return err
			}
			wantPartial := ""
			if tc.preserve {
				wantPartial = "chunk-2:" + tc.key
			}
			if rec.Status != tc.status || rec.PartialOutput != wantPartial {
				t.Fatalf("settled %s: status=%s partial=%q, want %s/%q", tc.key, rec.Status, rec.PartialOutput, tc.status, wantPartial)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := rt.Transaction(ctx, func(tx *Tx) error {
			return tx.UpdateToolPartialOutput(taskID, tc.key, "late-write")
		}); !errors.Is(err, ErrNotFound) {
			t.Fatalf("UpdateToolPartialOutput after %s settle = %v, want ErrNotFound", tc.status, err)
		}
	}

	// ReadRawSnapshot after settlement preserves interrupted partial_output and clears others.
	snapAfter, err := ReadRawSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatalf("ReadRawSnapshot after settle: %v", err)
	}
	byKey := make(map[string]RawToolRecord, len(snapAfter.Tools))
	for _, tool := range snapAfter.Tools {
		byKey[tool.Key] = tool
	}
	for _, tc := range statuses {
		tool := byKey[tc.key]
		wantPartial := ""
		if tc.preserve {
			wantPartial = "chunk-2:" + tc.key
		}
		if tool.Status != tc.status || tool.PartialOutput != wantPartial {
			t.Fatalf("post-settle raw tool %q: status=%s partial=%q, want %s/%q", tc.key, tool.Status, tool.PartialOutput, tc.status, wantPartial)
		}
	}

	// Closed/relinquished runtime rejects UpdateToolPartialOutput with ErrClosed.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
	if err := rt.Transaction(ctx, func(tx *Tx) error {
		return tx.UpdateToolPartialOutput(taskID, "k-interrupted", "fenced-write")
	}); !errors.Is(err, ErrClosed) {
		t.Fatalf("UpdateToolPartialOutput on closed runtime = %v, want ErrClosed", err)
	}
}
