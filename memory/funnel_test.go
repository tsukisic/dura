package memory

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// The funnel tests hold the skeleton's contract: nothing collected means no
// Gate and no Act, an overlapping pass is skipped rather than stacked, and the
// counters report what happened. The activity-rule test then checks that the
// rules job really does reach the new inbox effect.

func TestFunnelEmptyCollectSkipsGateAndAct(t *testing.T) {
	var gateCalls, actCalls int
	funnel := &Funnel[int, int]{
		Name:    "test",
		Collect: func(context.Context, time.Time) ([]int, error) { return nil, nil },
		Gate: func(context.Context, time.Time, []int) ([]int, error) {
			gateCalls++
			return []int{1}, nil
		},
		Act: func(context.Context, time.Time, []int) error {
			actCalls++
			return nil
		},
	}
	run := funnel.Run(context.Background(), time.Now())
	if !run.Empty || run.Err != nil {
		t.Fatalf("run: %+v", run)
	}
	if gateCalls != 0 || actCalls != 0 {
		t.Fatalf("an empty collect reached gate=%d act=%d", gateCalls, actCalls)
	}
	stats := funnel.Stats()
	if stats.Runs != 0 || stats.EmptyRuns != 1 {
		t.Fatalf("stats: %+v", stats)
	}
}

func TestFunnelGateEmptySkipsAct(t *testing.T) {
	var actCalls int
	funnel := &Funnel[int, int]{
		Name:    "test",
		Collect: func(context.Context, time.Time) ([]int, error) { return []int{1, 2, 3}, nil },
		Gate:    func(context.Context, time.Time, []int) ([]int, error) { return nil, nil },
		Act: func(context.Context, time.Time, []int) error {
			actCalls++
			return nil
		},
	}
	run := funnel.Run(context.Background(), time.Now())
	if run.Collected != 3 || run.Matched != 0 || run.Acted != 0 || actCalls != 0 {
		t.Fatalf("run=%+v actCalls=%d", run, actCalls)
	}
	if stats := funnel.Stats(); stats.Collected != 3 || stats.Acted != 0 || stats.Runs != 1 {
		t.Fatalf("stats: %+v", stats)
	}
}

func TestFunnelCollectErrorLeavesNoEffect(t *testing.T) {
	var actCalls int
	funnel := &Funnel[int, int]{
		Name:    "test",
		Collect: func(context.Context, time.Time) ([]int, error) { return nil, errors.New("boom") },
		Gate:    func(context.Context, time.Time, []int) ([]int, error) { return []int{1}, nil },
		Act: func(context.Context, time.Time, []int) error {
			actCalls++
			return nil
		},
	}
	run := funnel.Run(context.Background(), time.Now())
	if run.Err == nil || actCalls != 0 {
		t.Fatalf("run=%+v actCalls=%d", run, actCalls)
	}
	// A failed collect counts as a run with a failure, and never as an effect.
	if stats := funnel.Stats(); stats.Failures != 1 || stats.Runs != 1 || stats.Acted != 0 {
		t.Fatalf("stats: %+v", stats)
	}
}

// TestFunnelSkipsOverlappingPass is the reentrancy guard: a slow pass must not
// stack up behind the timer that woke it.
func TestFunnelSkipsOverlappingPass(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	var mu sync.Mutex
	gateCalls := 0
	funnel := &Funnel[int, int]{
		Name: "test",
		Collect: func(context.Context, time.Time) ([]int, error) {
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
			return []int{1}, nil
		},
		Gate: func(context.Context, time.Time, []int) ([]int, error) {
			mu.Lock()
			defer mu.Unlock()
			gateCalls++
			return []int{1}, nil
		},
		Act: func(context.Context, time.Time, []int) error { return nil },
	}
	done := make(chan FunnelRun, 1)
	go func() { done <- funnel.Run(context.Background(), time.Now()) }()
	<-started
	second := funnel.Run(context.Background(), time.Now())
	if !second.Skipped || second.Err != nil {
		t.Fatalf("second pass was not skipped: %+v", second)
	}
	close(release)
	first := <-done
	if first.Skipped || first.Acted != 1 {
		t.Fatalf("first pass: %+v", first)
	}
	mu.Lock()
	defer mu.Unlock()
	if gateCalls != 1 {
		t.Fatalf("gate ran %d times", gateCalls)
	}
	if stats := funnel.Stats(); stats.SkippedRuns != 1 || stats.Acted != 1 {
		t.Fatalf("stats: %+v", stats)
	}
}
