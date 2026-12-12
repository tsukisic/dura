package daemon

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
)

func TestSupervisorRejectsTerminalTaskWithRunningSubmission(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	d, ev, run := newTurnReconcileFixture(t)
	run.Model, run.ActiveExecMode, run.JournalDir = "fixture", "host", ev.JournalDir
	d.factory = NewStandardSessionFactory(StandardFactoryConfig{
		HomeDir: run.CWD, Model: run.Model, Provider: stubProvider{},
	})
	d.registry = newSessionRegistry(d, d.factory)
	s, err := durablesession.Open(ctx, run.SessionDB, sdk.Config{Model: run.Model, Provider: stubProvider{}})
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := s.PromptWithKey(ctx, ev.ID, ev.Prompt)
	if err := errors.Join(err, s.Close()); err != nil || outcome.Status != "completed" {
		t.Fatalf("seed generation: %+v, %v", outcome, err)
	}

	// Task and submission must commit their terminal outcome together.
	db, err := sql.Open("sqlite", run.SessionDB)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `
		UPDATE tasks SET status = 'canceled', error = 'context canceled' WHERE id = ?1;
		UPDATE submissions SET status = 'running', answer_entry_id = '' WHERE generation_id = ?1;
		UPDATE documents SET value = CAST(json_set(CAST(value AS TEXT), '$.active', ?1, '$.aborted', json('true')) AS BLOB)
		WHERE document_id = (SELECT id FROM document_records WHERE key = 'dura.conversation');`, outcome.GenerationID)
	if err := errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
	if err := d.store.UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatal(err)
	}

	d.reconcileOneRun(ctx, run)
	got, ok, err := d.store.GetSupervisedRun(ctx, run.SessionID)
	if err != nil || !ok || got.State != RunStateFailed || got.Reason != "corrupt_state" {
		t.Fatalf("recovered run: %+v, found=%t, %v", got, ok, err)
	}
	turn, active, found, err := durablesession.ReadTurn(ctx, run.SessionDB, durable.RootConversationID, ev.ID)
	if err != nil || !found || turn.Status != "running" || active != outcome.GenerationID {
		t.Fatalf("unexpected change to corrupt submission: %+v, active=%d, found=%t, %v", turn, active, found, err)
	}
}

func TestReconcileQueueDoesNotLaunchWorkerOnTurnReadError(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	d, ev, run := newTurnReconcileFixture(t)
	if err := os.WriteFile(ev.SessionDB, []byte("corrupt SQLite file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := d.store.UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatal(err)
	}

	d.reconcileRunningEvent(ctx, ev)
	d.wg.Wait()
	if _, err := os.Stat(ev.SessionDB + ".dura-owner.lock"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("queue worker attempted to acquire ownership: %v", err)
	}
	events, err := d.store.ListDaemonEvents(ctx, 10, "scheduler")
	if err != nil || len(events) != 1 || events[0].Kind != "persist_error" || !strings.Contains(events[0].MetaJSON, "IsTurnSubmitted") {
		t.Fatalf("expected submission read error event, got %+v, %v", events, err)
	}
	got, ok, err := d.store.GetQueueEvent(ctx, ev.ID)
	if err != nil || !ok || got.Status != QueueStatusRunning {
		t.Fatalf("unreadable admission should remain running: %+v, found=%t, %v", got, ok, err)
	}
}

func TestReconcileTerminalQueueRetriesReadErrorAndFallsBackToBaseSummary(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	d, ev, run := newTurnReconcileFixture(t)
	if err := os.WriteFile(ev.SessionDB, []byte("corrupt SQLite file"), 0o600); err != nil {
		t.Fatal(err)
	}
	run.State = RunStateCompleted
	run.ActiveAttemptKey = "attempt"
	if err := d.store.UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatal(err)
	}

	d.reconcileRunningEvent(ctx, ev)
	got, ok, err := d.store.GetQueueEvent(ctx, ev.ID)
	if err != nil || !ok || got.Status != QueueStatusRunning {
		t.Fatalf("unreadable result should remain running: %+v, found=%t, %v", got, ok, err)
	}
	events, err := d.store.ListDaemonEvents(ctx, 10, "scheduler")
	if err != nil || len(events) != 1 || events[0].Kind != "persist_error" || !strings.Contains(events[0].MetaJSON, "ReadEventTurnSummary") {
		t.Fatalf("expected summary read error event, got %+v, %v", events, err)
	}

	if err := os.Rename(ev.SessionDB, filepath.Join(filepath.Dir(ev.SessionDB), "corrupt.sqlite")); err != nil {
		t.Fatal(err)
	}
	rt, err := durable.Open(ev.SessionDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		if _, err := tx.AppendEntry(durable.RootConversationID, durable.EntryRecord{
			ID: "answer", Type: "message",
			Data: []byte(`{"id":"answer","message":{"role":"assistant","content":[{"type":"text","text":"base answer"}]}}`),
		}); err != nil {
			return err
		}
		if _, err := tx.PutSubmission(durable.TurnSubmission{
			TurnKey: ev.ID, AnswerEntryID: "answer", Status: durable.SubmissionCompleted,
		}); err != nil {
			return err
		}
		_, err := tx.PutSubmission(durable.TurnSubmission{
			TurnKey: run.ActiveAttemptKey, Status: durable.SubmissionFailed,
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	d.reconcileRunningEvent(ctx, ev)
	got, ok, err = d.store.GetQueueEvent(ctx, ev.ID)
	if err != nil || !ok || got.Status != QueueStatusCompleted || got.ResultSummary != "base answer" {
		t.Fatalf("reconciled queue event: %+v, found=%t, %v", got, ok, err)
	}
}

func TestClassifySettledRunUsesNativeSubmissionForUnkeyedGeneration(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	for _, tc := range []struct {
		name, wantState, wantReason string
		complete, omitSubmission    bool
	}{
		{name: "awaits_first_queue_admission", wantState: RunStateActive},
		{name: "completed_without_external_key", complete: true, wantState: RunStateCompleted},
		{name: "completed_task_without_submission_is_corrupt", complete: true, omitSubmission: true, wantState: RunStateFailed, wantReason: "corrupt_state"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _, run := newTurnReconcileFixture(t)
			raw := durable.RawInspection{}
			if tc.complete {
				run.Source, run.BaseTurnKey, run.ActiveAttemptKey = "acp", "", ""
				s, err := durablesession.Open(ctx, run.SessionDB, sdk.Config{Model: "fixture", Provider: stubProvider{}})
				if err != nil {
					t.Fatal(err)
				}
				if err := errors.Join(s.Prompt(ctx, "unkeyed prompt"), s.Close()); err != nil {
					t.Fatal(err)
				}
				owner, err := durable.AcquireOwnership(run.SessionDB)
				if err != nil {
					t.Fatal(err)
				}
				raw, err = owner.InspectRaw(ctx)
				if err := errors.Join(err, owner.Close()); err != nil {
					t.Fatal(err)
				}
				if len(raw.Submissions) != 1 || raw.Submissions[0].TurnKey == "" || raw.Submissions[0].Status != durable.SubmissionCompleted {
					t.Fatalf("unkeyed generation has no completed native submission: %+v", raw.Submissions)
				}
				if tc.omitSubmission {
					raw.Submissions = nil
				}
			}

			if err := d.store.UpsertSupervisedRun(ctx, run); err != nil {
				t.Fatal(err)
			}
			d.classifySettledRun(ctx, run, raw)
			got, ok, err := d.store.GetSupervisedRun(ctx, run.SessionID)
			if err != nil || !ok || got.State != tc.wantState || got.Reason != tc.wantReason {
				t.Fatalf("classified run: %+v, found=%t, %v", got, ok, err)
			}
			if tc.omitSubmission && !strings.Contains(got.LastError, "without a matching submission") {
				t.Fatalf("missing submission error: %q", got.LastError)
			}
		})
	}
}

func newTurnReconcileFixture(t *testing.T) (*Daemon, QueueEvent, SupervisedRun) {
	t.Helper()
	root := t.TempDir()
	store, err := OpenStore(filepath.Join(root, DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx := t.Context()
	if created, err := store.EnqueueEvent(ctx, QueueEvent{ID: "base", CWD: root, Prompt: "fixture"}); err != nil || !created {
		t.Fatalf("enqueued=%t, %v", created, err)
	}
	ev, ok, err := store.ClaimNextQueuedEvent(ctx, func(_, _ string) (string, string, string) {
		return "session", filepath.Join(root, "session.sqlite"), filepath.Join(root, "journal")
	})
	if err != nil || !ok {
		t.Fatalf("claimed=%t, %v", ok, err)
	}
	d := &Daemon{store: store, activeWorkers: make(map[string]bool), activeQueueEvs: make(map[string]bool)}
	run := SupervisedRun{
		SessionID: ev.SessionID, SessionDB: ev.SessionDB, CWD: ev.CWD, Source: "queue",
		State: RunStateActive, BaseTurnKey: ev.ID, ActiveAttemptKey: ev.ID,
	}
	return d, ev, run
}
