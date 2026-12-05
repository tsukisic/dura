package daemon_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/daemon"
	"github.com/tsukisic/gopi/durablesession"
)

// E2E-4A: Queue + Outbox all 3 crash points:
//   ① Claimed before DB create
//   ② After PromptMessageWithKey before queue update
//   ③ After memory.db inbox insert before delivered_at backfill
// Plus subsequent new incident on same session creates a 2nd inbox item!
func TestE2E4_QueueAndOutboxAllThreeCrashPoints(t *testing.T) {
	ctx := context.Background()

	// --- Crash Point ①: Claimed before DB create ---
	t.Run("crash_point_1_claimed_before_db_create", func(t *testing.T) {
		root := shortTempDir(t)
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
		root := shortTempDir(t)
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

	// --- Crash Point ③: After memory.db inbox insert before delivered_at backfill + 2nd incident ---
	t.Run("crash_point_3_after_inbox_push_before_backfill_and_second_incident", func(t *testing.T) {
		root := shortTempDir(t)
		dataDir := filepath.Join(root, "data")
		memDir := filepath.Join(root, "mem")
		workDir := filepath.Join(root, "work")
		if err := os.MkdirAll(workDir, 0o700); err != nil {
			t.Fatal(err)
		}

		srv, _ := newFakeOpenAIHTTPServer(t, func(n int32) (int, string) {
			return http.StatusUnauthorized, "invalid key"
		})
		hitCP3 := make(chan daemon.OutboxNotification, 1)
		baseCfg := daemon.Config{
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
		}
		cfg1 := baseCfg
		cfg1.TestHooks.AfterInboxPushBeforeBackfill = func(n daemon.OutboxNotification) error {
			select {
			case hitCP3 <- n:
			default:
			}
			return errors.New("simulated crash after inbox push before delivered_at backfill")
		}
		d1, err := daemon.Start(ctx, cfg1)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d1.Store().EnqueueEvent(ctx, daemon.QueueEvent{
			ID: "ev-cp3", CWD: workDir, Prompt: "cp3 auth fail", ExecMode: "host",
		}); err != nil {
			t.Fatal(err)
		}
		notif := <-hitCP3
		// Verify inbox item was committed to memory.db while outbox still undelivered!
		undeliv, _ := d1.Store().CountUndeliveredOutbox(ctx)
		if undeliv != 1 {
			t.Fatalf("expected 1 undelivered outbox row before restart, got %d", undeliv)
		}
		inbox1, _ := d1.MemoryEngine().ListInbox("", 20)
		if len(inbox1) != 1 || inbox1[0].ID != notif.StableInboxID {
			t.Fatalf("expected 1 inbox item %s before restart, got %+v", notif.StableInboxID, inbox1)
		}
		_ = d1.Close()

		// Restart daemon #2 without fault hook -> Outbox replays same stable_inbox_id -> strictly 1 inbox item + backfilled!
		d2, err := daemon.Start(ctx, baseCfg)
		if err != nil {
			t.Fatal(err)
		}
		defer d2.Close()

		waitForCondition(t, 5*time.Second, "outbox delivered_at backfilled", func() bool {
			n, err := d2.Store().CountUndeliveredOutbox(ctx)
			return err == nil && n == 0
		})
		inbox2, err := d2.MemoryEngine().ListInbox("", 20)
		if err != nil || len(inbox2) != 1 {
			t.Fatalf("expected strictly 1 inbox item after outbox replay, got %d (%v)", len(inbox2), err)
		}

		// Subsequent NEW incident on the SAME session -> incident_seq increments 1 -> 2 -> creates 2nd inbox item!
		if _, err := d2.Store().ApproveRun(ctx, notif.SessionID, "retry", nil); err != nil {
			t.Fatalf("ApproveRun for 2nd incident: %v", err)
		}
		waitForCondition(t, 5*time.Second, "2nd inbox item created for new incident", func() bool {
			items, err := d2.MemoryEngine().ListInbox("", 20)
			return err == nil && len(items) == 2
		})
		inbox3, _ := d2.MemoryEngine().ListInbox("", 20)
		if inbox3[0].ID == inbox3[1].ID {
			t.Fatalf("expected two distinct stable_inbox_ids, got %+v", inbox3)
		}
	})
}

// E2E-4B: Same-cwd events are strictly serialized (max concurrency == 1) and
// default exec_mode is "sandbox"!
func TestE2E4_SameCWDSerializedAndDefaultSandboxMode(t *testing.T) {
	ctx := context.Background()
	root := shortTempDir(t)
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

	// Enqueue 2 events for the SAME cwd WITHOUT setting ExecMode -> must default to "sandbox"!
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
		if ev.ExecMode != "sandbox" {
			t.Fatalf("event %s exec_mode = %q, want default 'sandbox'", id, ev.ExecMode)
		}
		run, ok, _ := d.Store().GetSupervisedRun(ctx, ev.SessionID)
		if !ok || run.ActiveExecMode != "sandbox" {
			t.Fatalf("supervised_run for %s active_exec_mode = %q (ok=%v), want 'sandbox'", id, run.ActiveExecMode, ok)
		}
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
