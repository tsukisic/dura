package daemon

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/internal/policy"
)

func TestAdvanceDueJobsDoesNotStarveOnEmptyNextRunAt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, err := OpenStore(ctx, filepath.Join(t.TempDir(), DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	emptyJob, err := store.AddScheduledJob(ctx, ScheduledJob{
		ID: "empty-normalized", Name: "normalized", Schedule: "@every 1h",
		CWD: t.TempDir(), Prompt: "normalized", Enabled: true,
	})
	if err != nil || emptyJob.NextRunAt == "" {
		t.Fatalf("AddScheduledJob normalization = %+v, err=%v", emptyJob, err)
	}
	// Simulate a pre-existing/raw row with an empty next_run_at. It is due
	// immediately and must not cause the cache fast-path to skip other due jobs.
	if _, err := store.db.ExecContext(ctx, `
		INSERT INTO scheduled_jobs (id, name, schedule, cwd, prompt, exec_mode, enabled, next_run_at, created_at, updated_at)
		VALUES ('legacy-empty', 'legacy', '@every 1h', ?, 'legacy prompt', ?, 1, '', ?, ?)`,
		t.TempDir(), string(policy.SandboxWorkspaceWrite), formatTS(now), formatTS(now)); err != nil {
		t.Fatal(err)
	}
	dueAt := now.Add(-time.Minute).Format(time.RFC3339Nano)
	if _, err := store.AddScheduledJob(ctx, ScheduledJob{
		ID: "due-job", Name: "due", Schedule: "@every 1h",
		CWD: t.TempDir(), Prompt: "due prompt", Enabled: true, NextRunAt: dueAt,
	}); err != nil {
		t.Fatal(err)
	}
	inserted, err := store.AdvanceDueJobs(ctx, now, ParseSchedule)
	if err != nil {
		t.Fatalf("AdvanceDueJobs: %v", err)
	}
	if inserted != 2 {
		t.Fatalf("inserted events = %d, want 2 (empty next_run_at plus due job)", inserted)
	}
	jobs, err := store.ListScheduledJobs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, job := range jobs {
		if job.ID == "empty-normalized" {
			continue
		}
		if job.NextRunAt == "" || job.NextRunAt <= formatTS(now) {
			t.Fatalf("job %s next_run_at not advanced: %+v", job.ID, job)
		}
	}
	events, err := store.ListQueueEvents(ctx, QueueStatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 {
		t.Fatalf("queued events = %+v, want 2", events)
	}
}
