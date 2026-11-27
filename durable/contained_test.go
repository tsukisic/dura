package durable

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
)

func TestV6ToolsSchemaMigratesToV7PreservingPendingAndReceipts(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "v6.sqlite")
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	v6Schema := strings.Replace(schema, "\tsnapshot_ref TEXT NOT NULL DEFAULT '',\n", "", 1)
	if _, err := db.Exec(v6Schema + `
		INSERT INTO tasks (id, request_key, kind, version, input, status, phase)
		VALUES (1, 'req', 'v6-task', 1, 'null', 'pending', 'run');
		INSERT INTO tools (task_id, key, intent_id, name, arguments, replay, status)
		VALUES (1, 'k-safe', 'int-safe', 'read', '{}', 'safe', 'intent');
		INSERT INTO tools (task_id, key, intent_id, name, arguments, replay, status)
		VALUES (1, 'k-unsafe', 'int-unsafe', 'write', '{}', 'unsafe', 'intent');
		INSERT INTO tools (task_id, key, intent_id, name, arguments, replay, status, result)
		VALUES (1, 'k-done', 'int-done', 'done', '{}', 'unsafe', 'completed', '"ok"');
		PRAGMA user_version = 6;
	`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := Open(path)
	if err != nil {
		t.Fatalf("Open v6 db: %v", err)
	}
	defer r.Close()

	var safeRan, doneRan int
	var unsafeStatus, doneStatus ToolStatus
	var safeRecovered, doneReused bool
	if err := r.Register(TaskDefinition{
		Kind: "v6-task", Version: 1, InitialPhase: "run",
		Phases: map[string]PhaseFunc{"run": func(ctx context.Context, task *TaskContext) error {
			out1, err := task.Tool(ctx, ToolCall{Key: "k-safe", Name: "read", Arguments: map[string]any{}, Replay: ReplaySafe}, func(_ context.Context, intent ToolIntent) (any, error) {
				safeRan++
				if intent.ID != "int-safe" {
					return nil, errors.New("intent ID changed")
				}
				return "replayed", nil
			})
			if err != nil {
				return err
			}
			safeRecovered = out1.Recovered

			out2, err := task.Tool(ctx, ToolCall{Key: "k-unsafe", Name: "write", Arguments: map[string]any{}, Replay: ReplayUnsafe}, func(context.Context, ToolIntent) (any, error) {
				t.Fatal("unsafe pending tool must not replay")
				return nil, nil
			})
			if err != nil {
				return err
			}
			unsafeStatus = out2.Status

			out3, err := task.Tool(ctx, ToolCall{Key: "k-done", Name: "done", Arguments: map[string]any{}, Replay: ReplayUnsafe}, func(context.Context, ToolIntent) (any, error) {
				doneRan++
				return "nope", nil
			})
			if err != nil {
				return err
			}
			doneStatus, doneReused = out3.Status, out3.Reused
			return task.Commit(ctx, func(tx *Tx) error { return tx.Complete(nil) })
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if safeRan != 1 || !safeRecovered || unsafeStatus != ToolInterrupted || doneRan != 0 || doneStatus != ToolCompleted || !doneReused {
		t.Fatalf("unexpected v6 migration outcomes: safeRan=%d safeRecovered=%v unsafe=%s doneRan=%d done=%s reused=%v",
			safeRan, safeRecovered, unsafeStatus, doneRan, doneStatus, doneReused)
	}
}

func TestReplayContainedRecoveryAndNoSilentDowngrade(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "contained.sqlite")

	// First run: snapshot created, intent committed, tool mutates state, then process closes before receipt.
	stateLines := 0
	snapLines := 0
	var preparedRef, recoveredRef, recoveredIntentID, firstIntentID, cleanedRef string

	r1, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	crashCtx, cancelCrash := context.WithCancel(ctx)
	if err := r1.Register(TaskDefinition{
		Kind: "c-task", Version: 1, InitialPhase: "run",
		Phases: map[string]PhaseFunc{"run": func(ctx context.Context, task *TaskContext) error {
			_, err := task.Tool(ctx, ToolCall{
				Key: "bash/0", Name: "bash", Arguments: map[string]string{"cmd": "append"}, Replay: ReplayContained,
				Recovery: &ToolRecovery{
					Prepare: func(context.Context, string, json.RawMessage) (string, error) {
						snapLines = stateLines
						preparedRef = "snap-v1"
						return preparedRef, nil
					},
					Recover: func(context.Context, ToolIntent) error {
						// Simulate abrupt crash (no rollback during simulated SIGKILL).
						return nil
					},
				},
			}, func(_ context.Context, intent ToolIntent) (any, error) {
				firstIntentID = intent.ID
				stateLines++ // dirty write before crash
				cancelCrash()
				return nil, context.Canceled
			})
			return err
		}},
	}); err != nil {
		t.Fatal(err)
	}
	id, err := r1.Submit(ctx, Submission{Key: "job", Kind: "c-task", Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	_ = r1.RunUntilIdle(crashCtx)
	if err := r1.Close(); err != nil {
		t.Fatal(err)
	}

	// Attempting to downgrade persisted Contained intent to Unsafe must fail with ErrConflict.
	rBad, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	var conflictErr error
	if err := rBad.Register(TaskDefinition{
		Kind: "c-task", Version: 1, InitialPhase: "run",
		Phases: map[string]PhaseFunc{"run": func(ctx context.Context, task *TaskContext) error {
			_, conflictErr = task.Tool(ctx, ToolCall{
				Key: "bash/0", Name: "bash", Arguments: map[string]string{"cmd": "append"}, Replay: ReplayUnsafe,
			}, func(context.Context, ToolIntent) (any, error) { return "no", nil })
			return conflictErr
		}},
	}); err != nil {
		t.Fatal(err)
	}
	_ = rBad.RunUntilIdle(ctx)
	_ = rBad.Close()
	if !errors.Is(conflictErr, ErrConflict) {
		t.Fatalf("expected ErrConflict when downgrading Contained intent, got %v", conflictErr)
	}

	// Re-seed pending status (previous test faulted task on conflict) to verify full Contained recovery on clean DB.
	path2 := filepath.Join(t.TempDir(), "contained2.sqlite")
	stateLines = 0
	r2, err := Open(path2)
	if err != nil {
		t.Fatal(err)
	}
	// Directly write a pending Contained intent to simulate SIGKILL after dirty write before receipt.
	if err := r2.Register(TaskDefinition{
		Kind: "c-task", Version: 1, InitialPhase: "run",
		Phases: map[string]PhaseFunc{"run": func(ctx context.Context, task *TaskContext) error {
			out, err := task.Tool(ctx, ToolCall{
				Key: "bash/0", Name: "bash", Arguments: map[string]string{"cmd": "append"}, Replay: ReplayContained,
				Recovery: &ToolRecovery{
					Prepare: func(context.Context, string, json.RawMessage) (string, error) {
						t.Fatal("Prepare must not run when recovering an existing intent")
						return "", nil
					},
					Recover: func(_ context.Context, intent ToolIntent) error {
						recoveredRef = intent.SnapshotRef
						recoveredIntentID = intent.ID
						stateLines = snapLines // rollback dirty write
						return nil
					},
					Cleanup: func(_ context.Context, ref string) {
						cleanedRef = ref
					},
				},
			}, func(_ context.Context, intent ToolIntent) (any, error) {
				if intent.ID != "intent-orig-1" {
					return nil, errors.New("intent ID changed on replay")
				}
				stateLines++
				return "done", nil
			})
			if err != nil {
				return err
			}
			if !out.Recovered || out.Status != ToolCompleted {
				t.Fatalf("unexpected outcome: %+v", out)
			}
			return task.Commit(ctx, func(tx *Tx) error { return tx.Complete("ok") })
		}},
	}); err != nil {
		t.Fatal(err)
	}
	id2, err := r2.Submit(ctx, Submission{Key: "job", Kind: "c-task", Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate dirty state + committed intent without receipt.
	stateLines = 1
	snapLines = 0
	if _, err := r2.db.Exec(`INSERT INTO tools (task_id, key, intent_id, name, arguments, replay, status, snapshot_ref)
		VALUES (?, 'bash/0', 'intent-orig-1', 'bash', '{"cmd":"append"}', 'contained', 'intent', 'snap-orig-1')`, id2); err != nil {
		t.Fatal(err)
	}
	if err := r2.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	got, err := r2.GetTask(ctx, id2)
	if err != nil || got.Status != Completed {
		t.Fatalf("expected Completed task, got %+v err=%v", got, err)
	}
	_ = r2.Close()

	if firstIntentID == "" || id == 0 {
		t.Fatal("expected initial task ID and intent")
	}
	if stateLines != 1 || recoveredRef != "snap-orig-1" || recoveredIntentID != "intent-orig-1" || cleanedRef != "snap-orig-1" {
		t.Fatalf("unexpected recovery state: lines=%d recoveredRef=%q recoveredIntent=%q cleaned=%q",
			stateLines, recoveredRef, recoveredIntentID, cleanedRef)
	}
}
