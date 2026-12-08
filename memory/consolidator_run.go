package memory

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// The consolidator's two hosts: a manual run through the CLI/HTTP API, and a
// deterministic background loop owned by durad. Both go through the same engine
// method, so a scheduled pass and `dura memory consolidate` behave identically.
// The loop is off by default when ConsolidateHours <= 0: it calls a model, and
// a test or a fresh install must not wake one up by accident.

const (
	consolidateTick         = time.Minute
	consolidateMinPeriod    = 5 * time.Minute
	consolidateRetryBackoff = 10 * time.Minute
	consolidateRunTimeout   = 30 * time.Minute

	// watcherCheckTick is how often the fallback watcher loop checks its
	// configured WatchCheckMinutes, and watcherCheckTimeout bounds one check.
	watcherCheckTick    = time.Minute
	watcherCheckTimeout = 90 * time.Second
)

// ConsolidateInput is the CLI/JSON request for one pass.
type ConsolidateInput struct {
	ScanSessions    bool     `json:"scanSessions,omitempty"`
	IncludeExisting bool     `json:"includeExisting,omitempty"`
	RebuildSummary  bool     `json:"rebuildSummary,omitempty"`
	DryRun          bool     `json:"dryRun,omitempty"`
	Scopes          []string `json:"scopes,omitempty"`
	// QuietMinutes is a pointer so an explicit 0 (read a session the moment it
	// is written) is different from leaving the field out (use the default).
	QuietMinutes *int `json:"quietMinutes,omitempty"`
	MaxStep      int  `json:"maxStep,omitempty"`
	// OnProgress is an in-process hook to observe per-scope progress.
	OnProgress func(done, total int, scope string) `json:"-"`
}

// RunConsolidateOnce runs one consolidation pass with the given input.
func (e *MemoryEngine) RunConsolidateOnce(ctx context.Context, in ConsolidateInput) (ConsolidateReport, error) {
	return e.runConsolidate(ctx, in)
}

// runConsolidate turns a request into options on this engine's paths.
func (e *MemoryEngine) runConsolidate(ctx context.Context, in ConsolidateInput) (ConsolidateReport, error) {
	opts := ConsolidateOptions{
		ScanSessions:       in.ScanSessions,
		BaselineOnFirstRun: !in.IncludeExisting,
		FilterTransient:    true,
		TwoStage:           true,
		RebuildSummary:     in.RebuildSummary,
		DryRun:             in.DryRun,
		Scopes:             in.Scopes,
		MaxStep:            in.MaxStep,
		QuietPeriod:        sessionQuietPeriod,
		OnProgress:         in.OnProgress,
	}
	if in.QuietMinutes != nil {
		opts.QuietPeriod = max(time.Duration(*in.QuietMinutes), 0) * time.Minute
	}
	opts.OnConsolidated = e.onConsolidated
	return e.Consolidate(ctx, opts)
}

// onConsolidated fires semantic watchers for the scopes just modified by a
// consolidation pass. Watchers are strictly passive (inbox/notify/remember) and
// never execute agent runs. A failure is logged and never returned.
func (e *MemoryEngine) onConsolidated(ctx context.Context, scopes []string) {
	if e == nil || e.store == nil || len(scopes) == 0 {
		return
	}
	checkCtx, cancel := context.WithTimeout(ctx, watcherCheckTimeout)
	defer cancel()
	report, err := e.CheckWatchers(checkCtx, WatcherCheckInput{Scopes: scopes})
	if err != nil {
		log.Printf("watchers after consolidate: %v", err)
		e.emitEvent("watcher", "post_consolidate_error", "watchers check after consolidate failed", err)
		return
	}
	if report.Triggered > 0 {
		msg := fmt.Sprintf("scopes=%v triggered=%d inbox=%d", scopes, report.Triggered, len(report.Inbox))
		log.Printf("watchers after consolidate: %s", msg)
		e.emitEvent("watcher", "post_consolidate_triggered", msg, nil)
	}
}

// RunWatchCheckLoop is the deterministic periodic fallback watcher loop.
// WatchCheckMinutes == 0 keeps periodic scheduling off (the primary trigger is
// post-consolidation). Watchers are strictly passive inbox/notify evaluations
// and never execute agent runs.
func (e *MemoryEngine) RunWatchCheckLoop(ctx context.Context) {
	if e == nil {
		return
	}
	tick := e.watchCheckTickOverride
	if tick <= 0 {
		tick = watcherCheckTick
	}
	timer := time.NewTicker(tick)
	defer timer.Stop()
	var last time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-timer.C:
			cfg := e.Config()
			interval := watchCheckInterval(cfg.WatchCheckMinutes)
			if interval == 0 || (!last.IsZero() && now.Sub(last) < interval) {
				continue
			}
			last = now
			if e.store == nil {
				continue
			}
			checkCtx, cancel := context.WithTimeout(ctx, watcherCheckTimeout)
			report, err := e.CheckWatchers(checkCtx, WatcherCheckInput{})
			cancel()
			if err != nil {
				log.Printf("watch check: %v", err)
				e.emitEvent("watcher", "periodic_error", "periodic watcher check failed", err)
				continue
			}
			if report.Triggered > 0 {
				msg := fmt.Sprintf("candidates=%d judged=%d triggered=%d",
					report.Candidates, report.Judged, report.Triggered)
				log.Printf("watch check: %s", msg)
				e.emitEvent("watcher", "periodic_triggered", msg, nil)
			}
		}
	}
}

// consolidateInterval maps the configured hours to a run period. Zero means off.
func consolidateInterval(hours int) time.Duration {
	if hours <= 0 {
		return 0
	}
	return max(time.Duration(hours)*time.Hour, consolidateMinPeriod)
}

// consolidateScheduler coordinates deterministic periodic and failure-backoff
// timing across process restarts by merging in-memory completion times with the
// persisted SQLite watermark (no desktop idle dependency).
type consolidateScheduler struct {
	mu          sync.Mutex
	lastSuccess time.Time
	nextRetry   time.Time
}

func newConsolidateScheduler(initialLast time.Time) *consolidateScheduler {
	return &consolidateScheduler{lastSuccess: initialLast}
}

func (s *consolidateScheduler) due(now, persistedLast time.Time, interval time.Duration) bool {
	if interval <= 0 {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if persistedLast.After(s.lastSuccess) {
		s.lastSuccess = persistedLast
		s.nextRetry = time.Time{}
	}
	if !s.nextRetry.IsZero() && now.Before(s.nextRetry) {
		return false
	}
	if s.lastSuccess.IsZero() {
		return true
	}
	return now.Sub(s.lastSuccess) >= interval
}

func (s *consolidateScheduler) recordSuccess(now time.Time) {
	s.mu.Lock()
	if now.After(s.lastSuccess) {
		s.lastSuccess = now
	}
	s.nextRetry = time.Time{}
	s.mu.Unlock()
}

func (s *consolidateScheduler) recordFailure(now time.Time) {
	s.mu.Lock()
	s.nextRetry = now.Add(consolidateRetryBackoff)
	s.mu.Unlock()
}

// lastConsolidateRun reads the persisted timestamp of the last full
// consolidation run so restarting durad does not reset the schedule timer.
func (e *MemoryEngine) lastConsolidateRun(scanSessions bool) time.Time {
	if e == nil || e.store == nil {
		return time.Time{}
	}
	key := consolidateExplicit
	if scanSessions {
		key = consolidateLastScanRun
	}
	wm, ok, err := loadWatermark(e.store, consolidateJob, key)
	if err != nil || !ok {
		return time.Time{}
	}
	return parseSessionTime(wm.CursorTS)
}

// RunConsolidatorLoop runs the deterministic periodic consolidator loop with
// persisted SQLite watermark recovery (no desktop idle dependency). When ctx is
// canceled, it waits for any in-flight consolidation pass to finish before
// returning so durad can safely drain loops before releasing memory-writer.lock.
func (e *MemoryEngine) RunConsolidatorLoop(ctx context.Context) {
	if e == nil {
		return
	}
	tick := e.consolidateTickOverride
	if tick <= 0 {
		tick = consolidateTick
	}
	timer := time.NewTicker(tick)
	defer timer.Stop()
	initialCfg := e.Config()
	sched := newConsolidateScheduler(e.lastConsolidateRun(initialCfg.ConsolidateScanSessions))
	var running atomic.Bool
	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-timer.C:
			cfg := e.Config()
			interval := consolidateInterval(cfg.ConsolidateHours)
			if interval == 0 || running.Load() {
				continue
			}
			persistedLast := e.lastConsolidateRun(cfg.ConsolidateScanSessions)
			if !sched.due(now, persistedLast, interval) {
				continue
			}
			if !running.CompareAndSwap(false, true) {
				continue
			}
			wg.Add(1)
			go func(scan bool) {
				defer wg.Done()
				defer running.Store(false)
				ran, err := e.runScheduledConsolidate(ctx, ConsolidateInput{ScanSessions: scan})
				if err != nil {
					sched.recordFailure(e.now())
					return
				}
				if ran {
					sched.recordSuccess(e.now())
				}
			}(cfg.ConsolidateScanSessions)
		}
	}
}

func (e *MemoryEngine) runScheduledConsolidate(ctx context.Context, in ConsolidateInput) (bool, error) {
	if e == nil || e.store == nil {
		return false, nil
	}
	cfg := e.Config()
	if consolidateInterval(cfg.ConsolidateHours) == 0 {
		return false, nil
	}
	runCtx, cancel := context.WithTimeout(ctx, consolidateRunTimeout)
	defer cancel()
	report, err := e.runConsolidate(runCtx, in)
	if err != nil {
		log.Printf("consolidate: %v", err)
		e.emitEvent("consolidator", "scheduled_error", "scheduled consolidation failed", err)
		return true, err
	}
	if len(report.Scopes) > 0 {
		msg := fmt.Sprintf("scopes=%v added=%d revised=%d proposals=%d",
			report.Scopes, report.Added, report.Revised, len(report.Proposals))
		log.Printf("consolidate: %s", msg)
		e.emitEvent("consolidator", "scheduled_complete", msg, nil)
	}
	return true, nil
}

// ProposalsInput is one proposal command.
type ProposalsInput struct {
	Action string `json:"action"`
	ID     string `json:"id"`
	Status string `json:"status,omitempty"`
}

// proposals runs list/apply/reject, the confirm-and-reject surface a person and
// a UI share.
func (e *MemoryEngine) proposals(ctx context.Context, in ProposalsInput) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch strings.ToLower(strings.TrimSpace(in.Action)) {
	case "list", "":
		proposals, err := e.ListProposals(in.Status)
		if err != nil {
			return nil, err
		}
		return proposals, nil
	case "apply":
		proposal, err := e.ApplyProposal(in.ID)
		if err != nil {
			return nil, err
		}
		return proposal, nil
	case "reject":
		proposal, err := e.RejectProposal(in.ID)
		if err != nil {
			return nil, err
		}
		return proposal, nil
	case "read":
		proposal, err := e.ReadProposal(in.ID)
		if err != nil {
			return nil, err
		}
		return proposal, nil
	}
	return nil, fmt.Errorf("未知的提案动作 %q，可选 list、read、apply、reject", in.Action)
}
