package daemon_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
)

func TestDaemonQueueConcurrencyLimitAndDrainAfterCap(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	root := shortTempDir(t)
	homeDir := filepath.Join(root, "home")
	if err := os.MkdirAll(homeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", homeDir)
	dataDir := filepath.Join(root, "data")
	workDirs := make([]string, 5)
	for i := range workDirs {
		workDirs[i] = filepath.Join(root, fmt.Sprintf("work-%d", i))
		if err := os.MkdirAll(workDirs[i], 0o700); err != nil {
			t.Fatal(err)
		}
	}

	releaseFirst := make(chan struct{})
	releaseRest := make(chan struct{})
	var calls atomic.Int32
	var active atomic.Int32
	var maxActive atomic.Int32
	provider := &ctxScriptedProvider{fn: func(pctx context.Context, _ agent.Request) (agent.Reply, error) {
		n := calls.Add(1)
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer active.Add(-1)
		gate := releaseRest
		if n <= 2 {
			gate = releaseFirst
		}
		select {
		case <-gate:
		case <-pctx.Done():
			return agent.Reply{}, pctx.Err()
		}
		return agent.Reply{
			Content:    []agent.Block{{Type: "text", Text: "ok"}},
			StopReason: "stop",
		}, nil
	}}
	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		Provider:  provider,
		Model:     "test-model",
		AutoRetry: false,
	})
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:                   dataDir,
		HomeDir:                   homeDir,
		DefaultCWD:                workDirs[0],
		DefaultSandboxMode:        "danger-full-access",
		Model:                     "test-model",
		SessionFactory:            factory,
		TickInterval:              20 * time.Millisecond,
		MaxConcurrentQueueWorkers: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()

	for i := range workDirs {
		if _, err := d.Store().EnqueueEvent(ctx, daemon.QueueEvent{
			ID:       fmt.Sprintf("ev-cap-%d", i),
			CWD:      workDirs[i],
			Prompt:   fmt.Sprintf("task %d", i),
			ExecMode: "danger-full-access",
		}); err != nil {
			t.Fatal(err)
		}
	}

	waitForCondition(t, 5*time.Second, "two workers active at concurrency cap", func() bool {
		return active.Load() == 2 && calls.Load() == 2
	})
	// Let several scheduler ticks pass while both slots are occupied. The
	// remaining events must stay queued and no extra worker may start.
	time.Sleep(200 * time.Millisecond)
	if got := calls.Load(); got != 2 {
		t.Fatalf("provider calls while cap saturated = %d, want 2", got)
	}
	if got := maxActive.Load(); got > 2 {
		t.Fatalf("max active concurrency = %d, want <= 2", got)
	}
	queued, err := d.Store().ListQueueEvents(ctx, daemon.QueueStatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if len(queued) != 3 {
		t.Fatalf("queued events while cap saturated = %d, want 3", len(queued))
	}

	close(releaseFirst)
	waitForCondition(t, 5*time.Second, "next two workers active after release", func() bool {
		return calls.Load() == 4 && active.Load() == 2
	})
	time.Sleep(200 * time.Millisecond)
	if got := calls.Load(); got != 4 {
		t.Fatalf("provider calls after first release = %d, want 4", got)
	}
	if got := maxActive.Load(); got > 2 {
		t.Fatalf("max active concurrency after first release = %d, want <= 2", got)
	}

	close(releaseRest)
	waitForCondition(t, 8*time.Second, "all five queue events completed", func() bool {
		events, err := d.Store().ListQueueEvents(ctx)
		if err != nil || len(events) != len(workDirs) {
			return false
		}
		for _, ev := range events {
			if ev.Status != daemon.QueueStatusCompleted {
				return false
			}
		}
		return true
	})
	if got := calls.Load(); got != int32(len(workDirs)) {
		t.Fatalf("provider calls after drain = %d, want %d", got, len(workDirs))
	}
	if got := maxActive.Load(); got > 2 {
		t.Fatalf("max active concurrency after drain = %d, want <= 2", got)
	}
	if got := active.Load(); got != 0 {
		t.Fatalf("active providers after drain = %d, want 0", got)
	}
	events, err := d.Store().ListQueueEvents(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != len(workDirs) {
		t.Fatalf("queue events = %d, want %d", len(events), len(workDirs))
	}
	for _, ev := range events {
		if ev.Status != daemon.QueueStatusCompleted || ev.Error != "" {
			t.Fatalf("event %s = %+v, want completed without error", ev.ID, ev)
		}
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("test context expired: %v", ctx.Err())
	}
}
