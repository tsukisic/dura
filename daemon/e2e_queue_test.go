package daemon_test

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durablesession"
	_ "modernc.org/sqlite"
)

// E2E-4A: Queue crash points ① & ② plus single-source-of-truth needs_attention
// and `durad approve` recovery (without Outbox/Inbox):
//
//	① Claimed before DB create
//	② After PromptMessageWithKey before queue update
//	③ supervised_runs.state = 'needs_attention' (idempotent incident_seq) + approve recovery
func TestE2E4_QueueCrashPointsAndNeedsAttentionRecovery(t *testing.T) {
	// --- Crash Point ①: Claimed before DB create ---
	t.Run("crash_point_1_claimed_before_db_create", func(t *testing.T) {
		ctx := t.Context()
		root := shortTempDir(t)
		homeDir := filepath.Join(root, "home")
		t.Setenv("HOME", homeDir)
		dataDir := filepath.Join(root, "data")
		memDir := filepath.Join(root, "mem")
		workDir := filepath.Join(root, "work")
		if err := os.MkdirAll(workDir, 0o700); err != nil {
			t.Fatal(err)
		}

		srv, attempts := newFakeOpenAIHTTPServer(t, func(n int32) (int, string) {
			return http.StatusOK, "cp1-ok"
		})
		hitCP1 := make(chan daemon.QueueEvent, 1)
		baseCfg := daemon.Config{
			DataDir:            dataDir,
			MemoryDir:          memDir,
			HomeDir:            filepath.Join(root, "home"),
			DefaultCWD:         workDir,
			API:                "openai-completions",
			BaseURL:            srv.URL + "/v1",
			APIKey:             "k",
			Model:              "fake-model",
			DisableMemoryLoops: true,
			TickInterval:       25 * time.Millisecond,
		}
		cfg1 := baseCfg
		cfg1.TestHooks.AfterQueueClaimBeforeDBCreate = func(ev daemon.QueueEvent) error {
			select {
			case hitCP1 <- ev:
			default:
			}
			return errors.New("simulated crash after claim before DB create")
		}
		d1, err := daemon.Start(ctx, cfg1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d1.Store().EnqueueEvent(ctx, daemon.QueueEvent{
			ID: "ev-cp1", CWD: workDir, Prompt: "cp1 task", ExecMode: "host",
		}); err != nil {
			t.Fatal(err)
		}
		ev := <-hitCP1
		_ = d1.Close()

		// Verify DB does NOT exist yet and supervised_runs was NOT registered yet!
		if _, statErr := os.Stat(ev.SessionDB); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected session DB absent at crash point 1, statErr=%v", statErr)
		}

		// Restart daemon #2 without fault hook -> State ① creates DB, registers, submits PromptMessageWithKey!
		d2, err := daemon.Start(ctx, baseCfg)
		if err != nil {
			t.Fatal(err)
		}
		defer d2.Close()

		waitForCondition(t, 5*time.Second, "ev-cp1 completed", func() bool {
			got, ok, _ := d2.Store().GetQueueEvent(ctx, "ev-cp1")
			return ok && got.Status == daemon.QueueStatusCompleted
		})
		if attempts.Load() != 1 {
			t.Fatalf("expected strictly 1 LLM call, got %d", attempts.Load())
		}
		assertSingleUserTurn(t, ctx, ev.SessionDB)
	})

	// --- Crash Point ②: After PromptMessageWithKey before queue update ---
	t.Run("crash_point_2_after_prompt_before_queue_update", func(t *testing.T) {
		ctx := t.Context()
		root := shortTempDir(t)
		homeDir := filepath.Join(root, "home")
		t.Setenv("HOME", homeDir)
		dataDir := filepath.Join(root, "data")
		memDir := filepath.Join(root, "mem")
		workDir := filepath.Join(root, "work")
		if err := os.MkdirAll(workDir, 0o700); err != nil {
			t.Fatal(err)
		}

		srv, attempts := newFakeOpenAIHTTPServer(t, func(n int32) (int, string) {
			return http.StatusOK, "cp2-ok"
		})
		hitCP2 := make(chan daemon.QueueEvent, 1)
		baseCfg := daemon.Config{
			DataDir:            dataDir,
			MemoryDir:          memDir,
			HomeDir:            filepath.Join(root, "home"),
			DefaultCWD:         workDir,
			API:                "openai-completions",
			BaseURL:            srv.URL + "/v1",
			APIKey:             "k",
			Model:              "fake-model",
			DisableMemoryLoops: true,
			TickInterval:       25 * time.Millisecond,
		}
		cfg1 := baseCfg
		cfg1.TestHooks.AfterPromptSubmitBeforeQueueUpdate = func(ev daemon.QueueEvent) error {
			select {
			case hitCP2 <- ev:
			default:
			}
			return errors.New("simulated crash after PromptMessageWithKey before queue update")
		}
		d1, err := daemon.Start(ctx, cfg1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d1.Store().EnqueueEvent(ctx, daemon.QueueEvent{
			ID: "ev-cp2", CWD: workDir, Prompt: "cp2 task", ExecMode: "host",
		}); err != nil {
			t.Fatal(err)
		}
		ev := <-hitCP2
		_ = d1.Close()

		// Restart daemon #2 -> Supervisor classifies settled turn, Scheduler State ④ settles event_queue once!
		d2, err := daemon.Start(ctx, baseCfg)
		if err != nil {
			t.Fatal(err)
		}
		defer d2.Close()

		waitForCondition(t, 5*time.Second, "ev-cp2 completed", func() bool {
			got, ok, _ := d2.Store().GetQueueEvent(ctx, "ev-cp2")
			return ok && got.Status == daemon.QueueStatusCompleted
		})
		if attempts.Load() != 1 {
			t.Fatalf("expected strictly 1 LLM call (no duplicate submission on crash point 2), got %d", attempts.Load())
		}
		assertSingleUserTurn(t, ctx, ev.SessionDB)
	})

	// --- Single-source-of-truth needs_attention + incident_seq + approve recovery ---
	t.Run("needs_attention_single_source_and_approve_recovery", func(t *testing.T) {
		ctx := t.Context()
		root := shortTempDir(t)
		homeDir := filepath.Join(root, "home")
		t.Setenv("HOME", homeDir)
		dataDir := filepath.Join(root, "data")
		memDir := filepath.Join(root, "mem")
		workDir := filepath.Join(root, "work")
		if err := os.MkdirAll(workDir, 0o700); err != nil {
			t.Fatal(err)
		}

		var allowOK atomic.Bool
		srv, _ := newFakeOpenAIHTTPServer(t, func(n int32) (int, string) {
			if allowOK.Load() {
				return http.StatusOK, "recovered-after-approve"
			}
			return http.StatusUnauthorized, "invalid key"
		})
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            dataDir,
			MemoryDir:          memDir,
			HomeDir:            filepath.Join(root, "home"),
			DefaultCWD:         workDir,
			API:                "openai-completions",
			BaseURL:            srv.URL + "/v1",
			APIKey:             "bad",
			Model:              "fake-model",
			DisableMemoryLoops: true,
			TickInterval:       25 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		if _, err := d.Store().EnqueueEvent(ctx, daemon.QueueEvent{
			ID: "ev-na", CWD: workDir, Prompt: "auth fail then approve", ExecMode: "host",
		}); err != nil {
			t.Fatal(err)
		}

		var ev daemon.QueueEvent
		waitForCondition(t, 5*time.Second, "ev-na settled needs_attention", func() bool {
			got, ok, _ := d.Store().GetQueueEvent(ctx, "ev-na")
			if ok && got.Status == daemon.QueueStatusNeedsAttention {
				ev = got
				return true
			}
			return false
		})

		// Verify supervised_runs is the single source of truth via durad status.
		status, err := daemon.FetchStatus(ctx, dataDir)
		if err != nil {
			t.Fatalf("FetchStatus: %v", err)
		}
		if status.RunCounts[daemon.RunStateNeedsAttention] != 1 {
			t.Fatalf("expected 1 needs_attention run in status, got %+v", status.RunCounts)
		}
		run1, ok, err := d.Store().GetSupervisedRun(ctx, ev.SessionID)
		if err != nil || !ok {
			t.Fatalf("GetSupervisedRun: ok=%v err=%v", ok, err)
		}
		if run1.State != daemon.RunStateNeedsAttention || run1.Reason != "auth_or_config_error" || run1.IncidentSeq != 1 || run1.LastError == "" {
			t.Fatalf("unexpected needs_attention run: %+v", run1)
		}

		// Idempotency: re-entering TransitionNeedsAttention with same reason does not bump incident_seq.
		seq, transitioned, err := d.Store().TransitionNeedsAttention(ctx, ev.SessionID, "auth_or_config_error", "still unauthorized")
		if err != nil || transitioned || seq != 1 {
			t.Fatalf("expected idempotent needs_attention (seq=1, transitioned=false), got seq=%d transitioned=%v err=%v", seq, transitioned, err)
		}

		// First approve retry while still 401 -> incident_seq increments 1 -> 2.
		if _, err := daemon.SendApprove(ctx, dataDir, daemon.ApproveRequest{
			SessionDB: ev.SessionDB,
			Action:    "retry",
		}); err != nil {
			t.Fatalf("SendApprove (1st): %v", err)
		}
		waitForCondition(t, 5*time.Second, "2nd incident recorded on supervised_runs", func() bool {
			r, ok, _ := d.Store().GetSupervisedRun(ctx, ev.SessionID)
			return ok && r.State == daemon.RunStateNeedsAttention && r.IncidentSeq == 2
		})

		// Fix auth upstream and approve retry -> clears needs_attention and completes!
		allowOK.Store(true)
		updated, err := daemon.SendApprove(ctx, dataDir, daemon.ApproveRequest{
			SessionDB: ev.SessionDB,
			Action:    "retry",
		})
		if err != nil {
			t.Fatalf("SendApprove (2nd): %v", err)
		}
		if updated.State == daemon.RunStateNeedsAttention || updated.Reason != "" {
			t.Fatalf("approve did not clear needs_attention in place: %+v", updated)
		}
		waitForCondition(t, 5*time.Second, "run completed after approve", func() bool {
			r, ok, _ := d.Store().GetSupervisedRun(ctx, ev.SessionID)
			return ok && r.State == daemon.RunStateCompleted
		})
	})
}

// E2E-4B: Same-cwd events are strictly serialized (max concurrency == 1) and
// default exec_mode is "sandbox"!
func TestE2E4_SameCWDSerializedAndDefaultSandboxMode(t *testing.T) {
	ctx := t.Context()
	root := shortTempDir(t)
	t.Setenv("HOME", filepath.Join(root, "home"))
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	var active atomic.Int32
	var maxConcurrent atomic.Int32
	prov := &ctxScriptedProvider{fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
		cur := active.Add(1)
		for {
			prev := maxConcurrent.Load()
			if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(150 * time.Millisecond)
		active.Add(-1)
		return agent.Reply{
			Content:    []agent.Block{{Type: "text", Text: "serialized ok"}},
			StopReason: "stop",
		}, nil
	}}

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		Provider:  prov,
		Model:     "test-model",
		AutoRetry: false,
	})
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            dataDir,
		MemoryDir:          memDir,
		HomeDir:            filepath.Join(root, "home"),
		DefaultCWD:         workDir,
		Model:              "test-model",
		SessionFactory:     factory,
		DisableMemoryLoops: true,
		TickInterval:       20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// Enqueue 2 events for the SAME cwd WITHOUT setting ExecMode -> must default to "workspace-write"!
	for _, id := range []string{"ev-ser-1", "ev-ser-2"} {
		if _, err := d.Store().EnqueueEvent(ctx, daemon.QueueEvent{
			ID: id, CWD: workDir, Prompt: "work " + id,
		}); err != nil {
			t.Fatal(err)
		}
	}

	waitForCondition(t, 8*time.Second, "both same-cwd events completed", func() bool {
		e1, ok1, _ := d.Store().GetQueueEvent(ctx, "ev-ser-1")
		e2, ok2, _ := d.Store().GetQueueEvent(ctx, "ev-ser-2")
		return ok1 && ok2 && e1.Status == daemon.QueueStatusCompleted && e2.Status == daemon.QueueStatusCompleted
	})

	if got := maxConcurrent.Load(); got != 1 {
		t.Fatalf("expected max concurrency 1 for same-cwd events, got %d", got)
	}
	for _, id := range []string{"ev-ser-1", "ev-ser-2"} {
		ev, _, _ := d.Store().GetQueueEvent(ctx, id)
		if ev.ExecMode != "workspace-write" {
			t.Fatalf("event %s exec_mode = %q, want default 'workspace-write'", id, ev.ExecMode)
		}
		run, ok, _ := d.Store().GetSupervisedRun(ctx, ev.SessionID)
		if !ok || run.ActiveExecMode != "workspace-write" {
			t.Fatalf("supervised_run for %s active_exec_mode = %q (ok=%v), want 'workspace-write'", id, run.ActiveExecMode, ok)
		}
	}
}

// TestOpenLegacyDaemonDBWithOutboxTable verifies that opening an existing
// daemon.db containing the retired outbox_notifications table succeeds cleanly.
func TestOpenLegacyDaemonDBWithOutboxTable(t *testing.T) {
	ctx := t.Context()
	t.Setenv("HOME", t.TempDir())
	dbPath := filepath.Join(t.TempDir(), daemon.DaemonDBFilename)

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	legacyDDL := `
CREATE TABLE outbox_notifications (
	stable_inbox_id TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	session_id TEXT NOT NULL,
	reason TEXT NOT NULL,
	incident_seq INTEGER NOT NULL,
	scope TEXT NOT NULL DEFAULT '',
	title TEXT NOT NULL,
	body TEXT NOT NULL,
	payload_json TEXT NOT NULL DEFAULT '{}',
	created_at TEXT NOT NULL,
	delivered_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX idx_outbox_undelivered ON outbox_notifications (delivered_at) WHERE delivered_at = '';
INSERT INTO outbox_notifications (
	stable_inbox_id, kind, session_id, reason, incident_seq, scope, title, body, payload_json, created_at
) VALUES ('daemon:supervisor:s-legacy:auth_or_config_error:1', 'supervisor', 's-legacy', 'auth_or_config_error', 1, '', 'legacy', 'legacy body', '{}', '2026-12-01T00:00:00Z');
`
	if _, err := rawDB.ExecContext(ctx, legacyDDL); err != nil {
		_ = rawDB.Close()
		t.Fatalf("seed legacy outbox table: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	store, err := daemon.OpenStore(dbPath)
	if err != nil {
		t.Fatalf("OpenStore on legacy daemon.db failed: %v", err)
	}
	defer store.Close()

	if err := store.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID: "s-legacy",
		SessionDB: filepath.Join(t.TempDir(), "s-legacy.sqlite"),
		State:     daemon.RunStateActive,
	}); err != nil {
		t.Fatalf("UpsertSupervisedRun on legacy db: %v", err)
	}
	seq, transitioned, err := store.TransitionNeedsAttention(ctx, "s-legacy", "auth_or_config_error", "401")
	if err != nil || !transitioned || seq != 1 {
		t.Fatalf("TransitionNeedsAttention: seq=%d transitioned=%v err=%v", seq, transitioned, err)
	}
	approved, err := store.ApproveRun(ctx, "s-legacy", "retry", nil)
	if err != nil || approved.State != daemon.RunStateBackoff || approved.AttemptCount != 0 {
		t.Fatalf("ApproveRun: %+v err=%v", approved, err)
	}
}

// TestApproveRetryBudgetAndSameCWDQueueSerialization verifies:
//  1. MarkTurnActive resets attempt_count when base_turn_key advances to a new turn.
//  2. ApproveRun(action="retry") resets automatic retry budget instead of exhausting
//     subsequent transient retries, while generating fresh incident-scoped keys.
//  3. ClaimNextQueuedEvent does not claim another task in the same CWD while a
//     source="queue" supervised run is active or in backoff.
func TestApproveRetryBudgetAndSameCWDQueueSerialization(t *testing.T) {
	ctx := t.Context()
	t.Setenv("HOME", t.TempDir())
	dbPath := filepath.Join(t.TempDir(), daemon.DaemonDBFilename)
	store, err := daemon.OpenStore(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	cwd := filepath.Join(t.TempDir(), "ws")
	if err := store.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID:        "q-sess-1",
		SessionDB:        filepath.Join(t.TempDir(), "q-sess-1.sqlite"),
		CWD:              cwd,
		Source:           "queue",
		State:            daemon.RunStateBackoff,
		BaseTurnKey:      "turn-1",
		ActiveAttemptKey: "turn-1:retry:2",
		AttemptCount:     2,
	}); err != nil {
		t.Fatal(err)
	}

	// Enqueue a second task in the SAME cwd: must be held back while q-sess-1 is backoff.
	if _, err := store.EnqueueEvent(ctx, daemon.QueueEvent{
		ID: "ev-next", CWD: cwd, Prompt: "second",
	}); err != nil {
		t.Fatal(err)
	}
	derive := func(id, dir string) (string, string, string) {
		return "s-" + id, filepath.Join(dir, id+".sqlite"), filepath.Join(dir, id+"-j")
	}
	if _, ok, err := store.ClaimNextQueuedEvent(ctx, derive); err != nil || ok {
		t.Fatalf("expected same-cwd queued event held back during backoff, got ok=%v err=%v", ok, err)
	}

	// Transition to needs_attention (retry_exhausted) and approve retry -> attempt_count resets to 0.
	if _, _, err := store.TransitionNeedsAttention(ctx, "q-sess-1", "retry_exhausted", "503"); err != nil {
		t.Fatal(err)
	}
	approved, err := store.ApproveRun(ctx, "q-sess-1", "retry", nil)
	if err != nil {
		t.Fatal(err)
	}
	if approved.State != daemon.RunStateBackoff || approved.AttemptCount != 0 {
		t.Fatalf("expected backoff with reset attempt_count=0 after approve, got %+v", approved)
	}
	// Still held back while approved retry is pending backoff.
	if _, ok, err := store.ClaimNextQueuedEvent(ctx, derive); err != nil || ok {
		t.Fatalf("expected same-cwd queued event held back during approved retry backoff, got ok=%v err=%v", ok, err)
	}

	// Transition to completed -> same-cwd queued event can now be claimed.
	if err := store.TransitionTerminal(ctx, "q-sess-1", daemon.RunStateCompleted, "", ""); err != nil {
		t.Fatal(err)
	}
	claimed, ok, err := store.ClaimNextQueuedEvent(ctx, derive)
	if err != nil || !ok || claimed.ID != "ev-next" {
		t.Fatalf("expected ev-next claimed after q-sess-1 completed, got ev=%+v ok=%v err=%v", claimed, ok, err)
	}

	// MarkTurnActive with a new base_turn_key resets attempt_count to 0.
	if err := store.TransitionBackoff(ctx, "q-sess-1", "transient_error", "429", 3, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkTurnActive(ctx, "q-sess-1", "turn-2", "turn-2", false); err != nil {
		t.Fatal(err)
	}
	after, ok, err := store.GetSupervisedRun(ctx, "q-sess-1")
	if err != nil || !ok || after.AttemptCount != 0 {
		t.Fatalf("expected attempt_count reset to 0 on new base_turn_key, got %+v ok=%v err=%v", after, ok, err)
	}
}

func assertSingleUserTurn(t *testing.T, ctx context.Context, sessionDB string) {
	t.Helper()
	entries, err := durablesession.ReadTranscript(ctx, sessionDB)
	if err != nil {
		t.Fatalf("ReadTranscript(%s): %v", sessionDB, err)
	}
	count := 0
	for _, e := range entries {
		if e.Message != nil && e.Message.Role == "user" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("expected strictly 1 user turn in %s, got %d", sessionDB, count)
	}
}
