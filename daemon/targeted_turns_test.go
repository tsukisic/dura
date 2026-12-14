package daemon

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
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
			TurnKey: run.ActiveAttemptKey, Status: durable.SubmissionFailed, AnswerEntryID: "dangling-answer",
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	d.reconcileRunningEvent(ctx, ev)
	got, ok, err = d.store.GetQueueEvent(ctx, ev.ID)
	if err != nil || !ok || got.Status != QueueStatusRunning {
		t.Fatalf("dangling attempt answer should defer settlement: %+v, found=%t, %v", got, ok, err)
	}
	events, err = d.store.ListDaemonEvents(ctx, 10, "scheduler")
	if err != nil || len(events) != 2 || !strings.Contains(events[1].Error, "dangling-answer") {
		t.Fatalf("expected dangling answer read error: %+v, %v", events, err)
	}
	if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		_, err := tx.AppendEntry(durable.RootConversationID, durable.EntryRecord{
			ID: "dangling-answer", Type: "message",
			Data: []byte(`{"id":"dangling-answer","message":{"role":"assistant","content":[]}}`),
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
				gen := raw.Submissions[0].GenerationID
				if tc.omitSubmission {
					raw.Submissions = nil
				}
				raw.Submissions = append(raw.Submissions,
					durable.TurnSubmission{Kind: durable.SubmissionKindWrite, ConversationID: durable.RootConversationID, TurnKey: "write", Status: durable.SubmissionCompleted},
					durable.TurnSubmission{Kind: durable.SubmissionKindInput, ConversationID: durable.RootConversationID, TurnKey: "attached", GenerationID: gen, Status: durable.SubmissionRunning},
					durable.TurnSubmission{Kind: durable.SubmissionKindWrite, ConversationID: durable.RootConversationID, TurnKey: "stale", Status: durable.SubmissionStale},
					durable.TurnSubmission{Kind: durable.SubmissionKindInput, ConversationID: durable.RootConversationID, TurnKey: "queued", Status: durable.SubmissionQueued},
					durable.TurnSubmission{Kind: durable.SubmissionKindInput, ConversationID: durable.RootConversationID, TurnKey: "withdrawn", Status: durable.SubmissionWithdrawn},
				)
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
	store, err := OpenStore(t.Context(), filepath.Join(root, DaemonDBFilename))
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
	d := &Daemon{store: store, activeWorkers: make(map[string]bool), activeQueueEvs: make(map[string]string)}
	run := SupervisedRun{
		SessionID: ev.SessionID, SessionDB: ev.SessionDB, CWD: ev.CWD, Source: "queue",
		State: RunStateActive, BaseTurnKey: ev.ID, ActiveAttemptKey: ev.ID,
	}
	return d, ev, run
}

type recoveryTestFactory struct {
	config      sdk.Config
	closer      func() error
	beforeClose func()
	session     *durablesession.Session
}

func (f *recoveryTestFactory) BuildToolCatalog(context.Context, SessionOpenParams) ([]agent.Tool, func() error, error) {
	return f.config.Tools, f.closer, nil
}

func (f *recoveryTestFactory) BuildToolCandidate(
	_ context.Context, name string, _ SessionOpenParams, childIDs []string, _ durable.RawInspection,
) (ToolCandidate, func() error, error) {
	candidate := ToolCandidate{Name: name, Tools: f.config.Tools, ChildTools: make(map[string][]agent.Tool)}
	for _, id := range childIDs {
		candidate.ChildTools[id] = f.config.Tools
	}
	return candidate, f.closer, nil
}

func (f *recoveryTestFactory) OpenSession(ctx context.Context, params SessionOpenParams) (ManagedSession, error) {
	s, err := durablesession.OpenWithOwner(ctx, params.Owner, f.config, durablesession.Options{
		ChildResolver: func(context.Context, *durablesession.Session, string) (durablesession.ChildSpec, error) {
			return durablesession.ChildSpec{Config: f.config}, nil
		},
	})
	if err != nil {
		return nil, err
	}
	f.session = s
	managed := &standardManagedSession{ds: s}
	if f.beforeClose != nil {
		return recoverySessionCloseProbe{ManagedSession: managed, beforeClose: f.beforeClose}, nil
	}
	return managed, nil
}

type recoverySessionCloseProbe struct {
	ManagedSession
	beforeClose func()
}

func (s recoverySessionCloseProbe) Close() error {
	s.beforeClose()
	return s.ManagedSession.Close()
}

func TestSupervisorRecoverySerializesACPAttachment(t *testing.T) {
	for _, mode := range []string{approvalModeAsk, approvalModeExternal, approvalModeAuto} {
		t.Run(mode, func(t *testing.T) {
			checkACPRecoveryHandoff(t, mode)
		})
	}
}

func checkACPRecoveryHandoff(t *testing.T, mode string) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	d, _, run := newTurnReconcileFixture(t)
	run.Source, run.Model, run.ActiveExecMode = "acp", "fixture", "host"
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "wait"},
		Run: func(context.Context, durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"continue"}}}, nil
		},
	}
	config := sdk.Config{
		CWD: run.CWD, Model: run.Model, Tools: []agent.Tool{tool},
		Provider: &recoveryPolicyProvider{fn: func(context.Context, agent.Request) (agent.Reply, error) {
			return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
				Type: "tool_call", ID: "wait-1", Name: "wait", Arguments: []byte("{}"),
			}}}, nil
		}},
	}
	sess, err := durablesession.Open(ctx, run.SessionDB, config)
	if err != nil {
		t.Fatal(err)
	}
	_, promptErr := sess.PromptWithKey(ctx, run.ActiveAttemptKey, "park for recovery")
	if closeErr := sess.Close(); !errors.Is(promptErr, sdk.ErrSessionParked) || closeErr != nil {
		t.Fatalf("seed parked generation: prompt=%v close=%v", promptErr, closeErr)
	}
	if err := d.store.UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	if err := d.store.SetApprovalMode(ctx, run.SessionID, mode); err != nil {
		t.Fatal(err)
	}

	checkAttachmentLock := func() {
		lock := d.registry.sessionLock(run.SessionID)
		if lock.TryLock() {
			lock.Unlock()
			t.Error("ACP attachment could enter while the supervisor still owns the database")
		}
	}
	triaged, closed := false, false
	factory := &recoveryTestFactory{
		config: config,
		closer: func() error {
			triaged = true
			checkAttachmentLock()
			return nil
		},
		beforeClose: func() {
			closed = true
			checkAttachmentLock()
			current, found, err := d.store.GetSupervisedRun(ctx, run.SessionID)
			if err != nil || !found || current.State != RunStateActive {
				t.Errorf("session closed after publishing outcome: state=%s found=%t err=%v", current.State, found, err)
			}
		},
	}
	d.factory, d.registry = factory, newSessionRegistry(d, factory)
	d.reconcileOneRun(ctx, run)
	wantReason := "acp_client_required"
	if mode == approvalModeAuto {
		wantReason = "session_parked"
	}
	parked, ok, err := d.store.GetSupervisedRun(ctx, run.SessionID)
	if !triaged || closed != (mode == approvalModeAuto) || err != nil || !ok ||
		parked.State != RunStateParked || parked.Reason != wantReason {
		t.Fatalf("recovery handoff: triaged=%v closed=%v state=%s/%s found=%t err=%v",
			triaged, closed, parked.State, parked.Reason, ok, err)
	}
	owner, err := durable.AcquireOwnership(run.SessionDB)
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSupervisorSettlesRootWhileBackgroundRecovers(t *testing.T) {
	for _, want := range []string{RunStateFailed, RunStateCanceled} {
		for _, work := range []string{"child", "compaction"} {
			t.Run(want+"/"+work, func(t *testing.T) {
				t.Setenv("HOME", t.TempDir())
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				d, ev, run := newTurnReconcileFixture(t)
				defer func() {
					cancel()
					d.wg.Wait()
				}()
				seed, config := seedRootForBackgroundRecovery(t, ctx, ev, want)
				id := seedSleepingBackground(t, ctx, seed, work)
				run.Model, run.ActiveExecMode = config.Model, "host"
				factory := &recoveryTestFactory{config: config}
				d.factory, d.registry = factory, newSessionRegistry(d, factory)
				if err := d.store.UpsertSupervisedRun(ctx, run); err != nil {
					t.Fatal(err)
				}

				d.reconcileOneRun(ctx, run)
				d.reconcileRunningEvent(ctx, ev)
				got, ok, err := d.store.GetSupervisedRun(ctx, run.SessionID)
				if err != nil || !ok || got.State != want {
					t.Fatalf("run = %+v, found=%t, err=%v, want %s", got, ok, err, want)
				}
				event, ok, err := d.store.GetQueueEvent(ctx, ev.ID)
				if err != nil || !ok || event.Status != want {
					t.Fatalf("event = %+v, found=%t, err=%v, want %s", event, ok, err, want)
				}
				turn, active, found, err := durablesession.ReadTurn(ctx, run.SessionDB, durable.RootConversationID, ev.ID)
				if err != nil || !found || active != 0 || turn.Status != want {
					t.Fatalf("original submission = %+v, active=%d, found=%t, err=%v", turn, active, found, err)
				}
				if factory.session == nil {
					t.Fatal("background work did not reopen")
				}
				if err := factory.session.Transaction(ctx, func(tx *durable.Tx) error {
					task, err := tx.GetTask(id)
					if err != nil {
						return err
					}
					if task.Status != durable.Sleeping {
						return fmt.Errorf("background task = %+v, want sleeping", task)
					}
					_, err = tx.Signal(id, "continue", nil)
					return err
				}); err != nil {
					t.Fatal(err)
				}
				d.wg.Wait()
				owner, err := durable.AcquireOwnership(run.SessionDB)
				if err != nil {
					t.Fatal(err)
				}
				raw, err := owner.InspectRaw(ctx)
				if err := errors.Join(err, owner.Close()); err != nil {
					t.Fatal(err)
				}
				if !slices.ContainsFunc(raw.Tasks, func(task durable.Task) bool {
					return task.ID == id && task.Status == durable.Completed
				}) {
					t.Fatalf("background task %d did not complete: %+v", id, raw.Tasks)
				}
			})
		}
	}
}

func TestSupervisorRestartRecoversDetachedBackgroundAfterRootSettled(t *testing.T) {
	cases := []struct {
		want string
		work string
	}{
		{want: RunStateFailed, work: "child"},
		{want: RunStateCanceled, work: "compaction"},
	}
	for _, tc := range cases {
		t.Run(tc.want+"/"+tc.work, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			d1, ev, run := newTurnReconcileFixture(t)
			seed, config := seedRootForBackgroundRecovery(t, ctx, ev, tc.want)
			id := seedSleepingBackground(t, ctx, seed, tc.work)
			run.Model, run.ActiveExecMode = config.Model, "host"
			f1 := &recoveryTestFactory{config: config}
			d1.factory, d1.registry = f1, newSessionRegistry(d1, f1)
			d1.loopCtx, d1.loopCancel = context.WithCancel(ctx)
			if err := d1.store.UpsertSupervisedRun(ctx, run); err != nil {
				t.Fatal(err)
			}

			// First daemon settles root and starts background recovery, then stops
			// BEFORE the detached background task completes.
			d1.ReconcileSupervisedRuns(ctx)
			d1.reconcileRunningEvent(ctx, ev)
			d1.loopCancel()
			d1.wg.Wait()

			// Second daemon restarts with the same daemon.db where supervised_runs is
			// already terminal and has no pending policy switch.
			f2 := &recoveryTestFactory{config: config}
			d2 := &Daemon{
				store:          d1.store,
				factory:        f2,
				activeWorkers:  make(map[string]bool),
				activeQueueEvs: make(map[string]string),
			}
			d2.registry = newSessionRegistry(d2, f2)
			d2.loopCtx, d2.loopCancel = context.WithCancel(ctx)
			defer func() {
				d2.loopCancel()
				d2.wg.Wait()
			}()

			d2.ReconcileSupervisedRuns(ctx)
			if f2.session == nil {
				t.Fatal("restarted daemon did not recover detached background work for settled root run")
			}
			if err := f2.session.Transaction(ctx, func(tx *durable.Tx) error {
				_, err := tx.Signal(id, "continue", nil)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			d2.wg.Wait()

			got, ok, err := d2.store.GetSupervisedRun(ctx, run.SessionID)
			if err != nil || !ok || got.State != tc.want {
				t.Fatalf("run after restart recovery = %+v, ok=%t, err=%v, want %s", got, ok, err, tc.want)
			}
			event, ok, err := d2.store.GetQueueEvent(ctx, ev.ID)
			if err != nil || !ok || event.Status != tc.want {
				t.Fatalf("event after restart recovery = %+v, ok=%t, err=%v, want %s", event, ok, err, tc.want)
			}
			owner, err := durable.AcquireOwnership(run.SessionDB)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := owner.InspectRaw(ctx)
			if err := errors.Join(err, owner.Close()); err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(raw.Tasks, func(task durable.Task) bool {
				return task.ID == id && task.Status == durable.Completed
			}) {
				t.Fatalf("background task %d did not complete after restart: %+v", id, raw.Tasks)
			}
		})
	}
}

func seedRootForBackgroundRecovery(t *testing.T, ctx context.Context, ev QueueEvent, want string) (*durablesession.Session, sdk.Config) {
	t.Helper()
	entered := make(chan struct{})
	failure := errors.New("test root failure")
	prov := &recoveryPolicyProvider{fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
		last := req.Messages[len(req.Messages)-1]
		if last.Role != "user" || last.Content[0].Text != ev.Prompt {
			return stubProvider{}.Stream(ctx, req, nil)
		}
		if want == RunStateFailed {
			return agent.Reply{}, failure
		}
		close(entered)
		<-ctx.Done()
		return agent.Reply{}, ctx.Err()
	}}
	config := sdk.Config{CWD: ev.CWD, Model: "fixture", Provider: prov}
	s, err := durablesession.Open(ctx, ev.SessionDB, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, prompt := range []string{"first history", "second history"} {
		if err := s.Prompt(ctx, prompt); err != nil {
			t.Fatal(err)
		}
	}
	if want == RunStateCanceled {
		done := make(chan error, 1)
		go func() {
			done <- s.PromptMessageWithKey(ctx, ev.ID, agent.Message{
				Role: "user", Content: []agent.Block{{Type: "text", Text: ev.Prompt}},
			})
		}()
		select {
		case <-entered:
			s.Abort()
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("abort returned %v", err)
		}
	} else if turn, err := s.PromptWithKey(ctx, ev.ID, ev.Prompt); err != nil || turn.Status != want {
		t.Fatalf("seed root = %+v, %v", turn, err)
	}
	return s, config
}

func seedSleepingBackground(t *testing.T, ctx context.Context, s *durablesession.Session, work string) durable.TaskID {
	t.Helper()
	var id durable.TaskID
	head := s.Head()
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		if work == "child" {
			receipt, err := s.SubmitChildTurnTx(tx, durablesession.ChildTurnRequest{
				ConversationID: "child", TurnKey: "child-turn", Prompt: "child input",
			})
			id = receipt.Submission.GenerationID
			return err
		}
		var err error
		id, err = tx.Submit(durable.Submission{
			Kind: "dura.conversation.compaction", Version: 1, Background: true,
			Input: map[string]any{"reason": "threshold", "tail": head, "model": "fixture", "requestId": "summary", "keepLast": 1},
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Persist a timed park without depending on model backoff or wall-clock sleeps.
	db, err := sql.Open("sqlite", s.Path())
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `UPDATE tasks SET status = 'sleeping',
		park = CAST(json_object('until', ?, 'signals', json_array('continue')) AS BLOB) WHERE id = ?`,
		time.Now().Add(time.Hour).Format(time.RFC3339Nano), id)
	if err := errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestCandidateCloseErrorStopsSupervisorOpen(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	d, ev, run := newTurnReconcileFixture(t)
	seed, config := seedRootForBackgroundRecovery(t, ctx, ev, RunStateFailed)
	seedSleepingBackground(t, ctx, seed, "compaction")
	run.Model, run.ActiveExecMode = config.Model, "host"
	var warnings bytes.Buffer
	d.cfg.Stderr = &warnings
	calls := 0
	factory := &recoveryTestFactory{config: config, closer: func() error {
		calls++
		return errors.Join(errors.New("backend close failed"), errors.New("catalog close failed"))
	}}
	d.factory, d.registry = factory, newSessionRegistry(d, factory)
	if err := d.store.UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	d.reconcileOneRun(ctx, run)
	if calls != 1 || factory.session != nil {
		t.Fatalf("close calls=%d, session opened=%t", calls, factory.session != nil)
	}
	events, err := d.store.ListDaemonEvents(ctx, 10, "supervisor")
	if err != nil || len(events) != 1 || events[0].Kind != "persist_error" ||
		!strings.Contains(events[0].MetaJSON, "supervisor recovery") {
		t.Fatalf("expected one cleanup warning for the recovery phase: %+v, %v", events, err)
	}

	for _, part := range []string{run.SessionID, "active candidate", "backend close failed", "catalog close failed"} {
		if !strings.Contains(warnings.String(), part) {
			t.Errorf("warning %q omitted %q", warnings.String(), part)
		}
	}
}
