package memory

import (
	"context"
	"errors"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

// The funnel is Control's one scheduling shape: Collect finds what is new,
// Gate keeps only what deserves an action, Act applies the action. The three
// steps stay separate so the expensive middle one is skipped whenever the
// first has nothing, and so a new source only has to implement Collect: an
// `fs` directory watcher returns changed files, `rss` returns new entries,
// `web` returns new pages, and each inherits the same Gate (rules, thresholds,
// Jev decisions) and the same Act (notify, note, agent, inbox) because both
// take the collected value rather than the source.
//
// There is deliberately no queue, topic or dispatcher here: Control is one
// process on one machine, and a goroutine per job with a reentrancy guard does
// the work a broker would do for it.
type Funnel[T any, M any] struct {
	// Name is the job name in logs and in Stats.
	Name string
	// Collect returns the new candidates. An empty result ends the pass at
	// once: Gate never runs, so no model call and no effect happens.
	Collect func(ctx context.Context, now time.Time) ([]T, error)
	// Gate keeps the candidates that deserve an action. This is where a cheap
	// rule, a deterministic check or one batch model call belongs.
	Gate func(ctx context.Context, now time.Time, candidates []T) ([]M, error)
	// Act applies the kept candidates. It is only called with at least one, and
	// returning errFunnelCancelled reports a pass that became pointless (a
	// pause, a changed preference) without counting as a failure.
	Act func(ctx context.Context, now time.Time, matched []M) error

	running atomic.Bool
	mu      sync.Mutex
	stats   FunnelStats
}

// errFunnelCancelled lets a step report "the work became pointless" without
// being logged as a failure: a pause or a preference change cancels a pass the
// same way a shutdown does.
var errFunnelCancelled = errors.New("漏斗本轮已取消")

// FunnelStats are the cumulative counters of one long-lived job. A job built
// per call still keeps them, but only the loop that owns a single instance
// accumulates history.
type FunnelStats struct {
	Runs        int
	EmptyRuns   int
	SkippedRuns int
	Failures    int
	Collected   int
	Matched     int
	Acted       int
}

// FunnelRun is what one pass did. It is returned rather than only logged so a
// caller (a CLI command, a test) can assert on the state it left behind.
type FunnelRun struct {
	Name      string
	Collected int
	Matched   int
	Acted     int
	// Empty says Collect returned nothing, so Gate and Act did not run.
	Empty bool
	// Skipped says a previous pass of the same job was still running.
	Skipped bool
	// Cancelled says the context ended between Gate and Act, so no effect ran.
	Cancelled bool
	Duration  time.Duration
	Err       error
}

// Run executes one pass. A pass already in flight makes this one return at
// once with Skipped set: a slow classifier or a model call must never stack up
// behind the timer that woke it.
func (f *Funnel[T, M]) Run(ctx context.Context, now time.Time) (run FunnelRun) {
	if f == nil || f.Collect == nil || f.Gate == nil || f.Act == nil {
		return FunnelRun{Name: "funnel", Err: errors.New("漏斗缺少 Collect、Gate 或 Act")}
	}
	run.Name = f.Name
	started := time.Now()
	defer func() {
		run.Duration = time.Since(started)
		f.record(run)
	}()
	if !f.running.CompareAndSwap(false, true) {
		run.Skipped = true
		log.Printf("funnel %s: 上一轮还在运行，跳过本轮", f.Name)
		return
	}
	defer f.running.Store(false)

	candidates, err := f.Collect(ctx, now)
	if err != nil {
		run.Err = err
		log.Printf("funnel %s: collect: %v", f.Name, err)
		return
	}
	run.Collected = len(candidates)
	if len(candidates) == 0 {
		// Nothing new is the normal case for a one-minute loop; staying silent
		// keeps the log about work that happened.
		run.Empty = true
		return
	}
	matched, err := f.Gate(ctx, now, candidates)
	if err != nil {
		run.Err = err
		log.Printf("funnel %s: gate: %v", f.Name, err)
		return
	}
	run.Matched = len(matched)
	if len(matched) == 0 {
		return
	}
	if err := ctx.Err(); err != nil {
		run.Cancelled = true
		run.Err = err
		return
	}
	if err := f.Act(ctx, now, matched); err != nil {
		if errors.Is(err, errFunnelCancelled) {
			run.Cancelled = true
			return
		}
		run.Err = err
		log.Printf("funnel %s: act: %v", f.Name, err)
		return
	}
	run.Acted = len(matched)
	log.Printf("funnel %s: collected=%d matched=%d acted=%d in %s",
		f.Name, run.Collected, run.Matched, run.Acted, run.Duration.Round(time.Millisecond))
	return
}

// Stats returns a copy, so a reader cannot race a running pass.
func (f *Funnel[T, M]) Stats() FunnelStats {
	if f == nil {
		return FunnelStats{}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stats
}

func (f *Funnel[T, M]) record(run FunnelRun) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case run.Skipped:
		f.stats.SkippedRuns++
		return
	case run.Empty:
		f.stats.EmptyRuns++
		return
	}
	f.stats.Runs++
	f.stats.Collected += run.Collected
	f.stats.Matched += run.Matched
	f.stats.Acted += run.Acted
	if run.Err != nil {
		f.stats.Failures++
	}
}
