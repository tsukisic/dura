package daemon

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func setupIdleDaemonBench(tb testing.TB, numRuns, numJobs, numSettledEvents int) *Daemon {
	tb.Helper()
	ctx := context.Background()
	dir := tb.TempDir()
	store, err := OpenStore(ctx, filepath.Join(dir, "daemon.db"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = store.Close() })

	for i := 0; i < numRuns; i++ {
		sid := fmt.Sprintf("hist-sess-%04d", i)
		err := store.UpsertSupervisedRun(ctx, SupervisedRun{
			SessionID:      sid,
			SessionDB:      filepath.Join(dir, sid+".sqlite"),
			CWD:            dir,
			Source:         "acp",
			State:          RunStateCompleted,
			ActiveExecMode: "workspace-write",
		})
		if err != nil {
			tb.Fatal(err)
		}
	}

	future := time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339Nano)
	for i := 0; i < numJobs; i++ {
		_, err := store.AddScheduledJob(ctx, ScheduledJob{
			ID:        fmt.Sprintf("job-%02d", i),
			Name:      fmt.Sprintf("Job %02d", i),
			Schedule:  "@every 1h",
			CWD:       dir,
			Prompt:    "check status",
			ExecMode:  "workspace-write",
			Enabled:   true,
			NextRunAt: future,
		})
		if err != nil {
			tb.Fatal(err)
		}
	}

	for i := 0; i < numSettledEvents; i++ {
		id := fmt.Sprintf("ev-%04d", i)
		_, err := store.EnqueueEvent(ctx, QueueEvent{
			ID:       id,
			CWD:      dir,
			Prompt:   "done",
			ExecMode: "workspace-write",
		})
		if err != nil {
			tb.Fatal(err)
		}
		_, _, err = store.ClaimNextQueuedEvent(ctx, func(eventID, cwd string) (string, string, string) {
			return "q-" + eventID, filepath.Join(dir, "q-"+eventID+".sqlite"), filepath.Join(dir, "j-"+eventID)
		})
		if err != nil {
			tb.Fatal(err)
		}
		_, err = store.SettleQueueEvent(ctx, id, QueueStatusCompleted, "ok", "")
		if err != nil {
			tb.Fatal(err)
		}
	}

	d := &Daemon{
		cfg:   Config{DataDir: dir},
		store: store,
	}
	d.ReconcileSupervisedRuns(ctx)
	d.TickScheduler(ctx)
	return d
}

func BenchmarkDaemonIdleReconcile300Runs(b *testing.B) {
	d := setupIdleDaemonBench(b, 300, 10, 200)
	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		d.ReconcileSupervisedRuns(ctx)
	}
}

func BenchmarkDaemonIdleTickScheduler(b *testing.B) {
	d := setupIdleDaemonBench(b, 300, 10, 200)
	ctx := context.Background()
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		d.TickScheduler(ctx)
	}
}

// Harsh-condition verification: external SQLite connection inserting directly
// into daemon.db MUST immediately bust the idle cache via PRAGMA data_version!
func Test10WH_DaemonIdleCacheDetectsExternalSQLiteWriter(t *testing.T) {
	d := setupIdleDaemonBench(t, 20, 2, 5)
	ctx := context.Background()

	// Warm steady-state idle cache
	d.ReconcileSupervisedRuns(ctx)
	d.TickScheduler(ctx)
	if !d.reconcileIdleValid || !d.store.claimEmptyOK || !d.store.jobsNextValid {
		t.Fatalf("expected idle caches warm: idle=%v claim=%v jobs=%v",
			d.reconcileIdleValid, d.store.claimEmptyOK, d.store.jobsNextValid)
	}

	// Open a completely separate SQLite connection (simulating external writer)
	sqlitePath := filepath.ToSlash(d.store.Path())
	if !strings.HasPrefix(sqlitePath, "/") {
		sqlitePath = "/" + sqlitePath
	}
	dsn := url.URL{Scheme: "file", Path: sqlitePath}
	q := dsn.Query()
	q.Add("_pragma", "busy_timeout(5000)")
	dsn.RawQuery = q.Encode()
	extDB, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = extDB.Close() }()

	now := formatTS(time.Now().UTC())
	_, err = extDB.ExecContext(ctx, `
		INSERT INTO event_queue (id, job_id, cwd, prompt, exec_mode, model, policy_json, status, created_at, updated_at)
		VALUES ('ext-ev-1', '', ?, 'from external', 'workspace-write', '', '', 'queued', ?, ?)`,
		d.cfg.DataDir, now, now)
	if err != nil {
		t.Fatal(err)
	}

	// ClaimNextQueuedEvent MUST immediately see ext-ev-1 (not serve stale empty cache!)
	ev, claimed, err := d.store.ClaimNextQueuedEvent(ctx, func(eventID, cwd string) (string, string, string) {
		return "q-" + eventID, filepath.Join(cwd, "q-"+eventID+".sqlite"), filepath.Join(cwd, "j-"+eventID)
	})
	if err != nil || !claimed || ev.ID != "ext-ev-1" {
		t.Fatalf("external queue insert missed by cache! claimed=%v ev=%+v err=%v", claimed, ev, err)
	}

	// Also verify due scheduled job inserted externally is detected immediately
	past := formatTS(time.Now().UTC().Add(-time.Minute))
	_, err = extDB.ExecContext(ctx, `
		INSERT INTO scheduled_jobs (id, name, schedule, cwd, prompt, exec_mode, model, policy_json, enabled, next_run_at, last_run_at, created_at, updated_at)
		VALUES ('ext-job-1', 'ext', '@every 1h', ?, 'run', 'workspace-write', '', '', 1, ?, '', ?, ?)`,
		d.cfg.DataDir, past, now, now)
	if err != nil {
		t.Fatal(err)
	}
	n, err := d.store.AdvanceDueJobs(ctx, time.Now().UTC(), ParseSchedule)
	if err != nil || n != 1 {
		t.Fatalf("external due job missed by cache! n=%d err=%v", n, err)
	}
}
