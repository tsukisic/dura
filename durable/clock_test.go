package durable_test

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
)

type virtualTimer struct {
	deadline time.Time
	wake     func()
	stopped  chan struct{}
}

type virtualClock struct {
	mu     sync.Mutex
	now    time.Time
	timers chan virtualTimer
}

func newVirtualClock() *virtualClock {
	return &virtualClock{
		now: time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), timers: make(chan virtualTimer, 16),
	}
}

func (c *virtualClock) options() durable.Options {
	return durable.Options{
		Now: func() time.Time {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.now
		},
		SetTimer: func(deadline time.Time, wake func()) func() {
			timer := virtualTimer{deadline: deadline, wake: wake, stopped: make(chan struct{})}
			c.timers <- timer
			return func() { close(timer.stopped) }
		},
	}
}

func (c *virtualClock) advance(to time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = to
}

func (c *virtualClock) nextTimer(t *testing.T, ctx context.Context, want time.Time) virtualTimer {
	t.Helper()
	select {
	case timer := <-c.timers:
		if !timer.deadline.Equal(want) {
			t.Fatalf("timer deadline = %v, want %v", timer.deadline, want)
		}
		return timer
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return virtualTimer{}
	}
}

func timedTask() durable.TaskDefinition {
	return durable.TaskDefinition{Kind: "timed", Version: 1, InitialPhase: "sleep", Phases: map[string]durable.PhaseFunc{
		"sleep": func(ctx context.Context, task *durable.TaskContext) error {
			var deadline time.Time
			if err := json.Unmarshal(task.Task().Input, &deadline); err != nil {
				return err
			}
			return task.Commit(ctx, func(tx *durable.Tx) error {
				return tx.Sleep("finish", "saved", deadline, "event")
			})
		},
		"finish": func(ctx context.Context, task *durable.TaskContext) error {
			taskRecord := task.Task()
			if taskRecord.Wake == nil || string(taskRecord.Checkpoint) != "\"saved\"" {
				return fmt.Errorf("invalid sleep resume: %+v", taskRecord)
			}
			return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete(taskRecord.Wake.Reason) })
		},
	}}
}

func submitTimed(t *testing.T, ctx context.Context, r *durable.Runtime, deadline time.Time) durable.TaskID {
	t.Helper()
	id, err := r.Submit(ctx, durable.Submission{Kind: "timed", Version: 1, Input: deadline})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestSchedulerUsesHostClockAndTimer(t *testing.T) {
	t.Parallel()
	for _, backend := range []string{"memory", "file"} {
		t.Run(backend, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			clock := newVirtualClock()
			opts := clock.options()
			var r *durable.Runtime
			var err error
			if backend == "memory" {
				r, err = durable.OpenMemoryWithOptions(opts)
			} else {
				r, err = durable.OpenWithOptions(filepath.Join(t.TempDir(), "clock.sqlite"), opts)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			register(t, r, timedTask())
			firstDeadline := r.Now().Add(time.Hour)
			secondDeadline := firstDeadline.Add(time.Hour)
			second := submitTimed(t, ctx, r, secondDeadline)
			first := submitTimed(t, ctx, r, firstDeadline)
			if err := r.RunUntilIdle(ctx); err != nil {
				t.Fatal(err)
			}
			runDone := make(chan error, 1)
			go func() { runDone <- r.Run(ctx) }()
			early := clock.nextTimer(t, ctx, firstDeadline)
			early.wake()
			timer := clock.nextTimer(t, ctx, firstDeadline)
			receipt, err := r.GetTask(ctx, first)
			if err != nil || receipt.Status != durable.Sleeping {
				t.Fatalf("task after early timer: %+v, %v", receipt, err)
			}
			clock.advance(firstDeadline)
			timer.wake()
			receipt, err = r.Wait(ctx, first)
			if err != nil || receipt.Status != durable.Completed || string(receipt.Result) != "\"expired\"" {
				t.Fatalf("task after deadline: %+v, %v", receipt, err)
			}
			timer = clock.nextTimer(t, ctx, secondDeadline)
			if err := r.Cancel(ctx, second, "stop sleep"); err != nil {
				t.Fatal(err)
			}
			receipt, err = r.Wait(ctx, second)
			if err != nil || receipt.Status != durable.Canceled {
				t.Fatalf("cancel timed task: %+v, %v", receipt, err)
			}
			select {
			case <-timer.stopped:
			case <-ctx.Done():
				t.Fatal("host timer was not disarmed")
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			<-runDone
		})
	}
}

func TestReopenUsesHostClockForSleepAndSignals(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clock := newVirtualClock()
	path := filepath.Join(t.TempDir(), "reopen.sqlite")
	r, err := durable.OpenWithOptions(path, clock.options())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	register(t, r, timedTask())
	deadline := r.Now().Add(time.Hour)
	signaled := submitTimed(t, ctx, r, deadline)
	expired := submitTimed(t, ctx, r, deadline)
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if result, err := r.Signal(ctx, signaled, "event", "on time"); result != durable.SignalDelivered || err != nil {
		t.Fatalf("early signal on host clock: %q, %v", result, err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	clock.advance(deadline)
	r, err = durable.OpenWithOptions(path, clock.options())
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	register(t, r, timedTask())
	if result, err := r.Signal(ctx, expired, "event", "late"); result != durable.SignalClosed || err != nil {
		t.Fatalf("late signal at host deadline: %q, %v", result, err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[durable.TaskID]string{signaled: "\"signal\"", expired: "\"expired\""} {
		receipt, err := r.GetTask(ctx, id)
		if err != nil || receipt.Status != durable.Completed || string(receipt.Result) != want {
			t.Fatalf("reopened task %d: %+v, want %s, err %v", id, receipt, want, err)
		}
	}
}
