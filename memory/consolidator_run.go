package memory

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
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
)

// ConsolidateInput is the CLI/JSON request for one pass.
type ConsolidateInput struct {
	ScanSessions    bool `json:"scanSessions,omitempty"`
	IncludeExisting bool `json:"includeExisting,omitempty"`
	RebuildSummary  bool `json:"rebuildSummary,omitempty"`
	DryRun          bool `json:"dryRun,omitempty"`
	// QuietMinutes is a pointer so an explicit 0 (read a session the moment it
	// is written) is different from leaving the field out (use the default).
	QuietMinutes *int `json:"quietMinutes,omitempty"`
	// OnProgress is an in-process hook to observe per-scope progress.
	OnProgress func(done, total int, scope string) `json:"-"`
}

// RunConsolidateOnce runs one consolidation pass with the given input.
func (e *MemoryEngine) RunConsolidateOnce(ctx context.Context, in ConsolidateInput) (ConsolidateReport, error) {
	opts := ConsolidateOptions{
		ScanSessions:       in.ScanSessions,
		BaselineOnFirstRun: !in.IncludeExisting,
		FilterTransient:    true,
		RebuildSummary:     in.RebuildSummary,
		DryRun:             in.DryRun,
		QuietPeriod:        sessionQuietPeriod,
		OnProgress:         in.OnProgress,
	}
	if in.QuietMinutes != nil {
		opts.QuietPeriod = max(time.Duration(*in.QuietMinutes), 0) * time.Minute
	}
	return e.Consolidate(ctx, opts)
}

// ConsolidateOptions sets the inputs for one two-stage pass.
type ConsolidateOptions struct {
	Now                time.Time
	QuietPeriod        time.Duration
	DryRun             bool
	ScanSessions       bool
	BaselineOnFirstRun bool
	FilterTransient    bool
	RebuildSummary     bool
	SessionRoots       *SessionSourceRoots
	Chat               *ChatClient
	OnProgress         func(done, total int, scope string)
}

type ConsolidateReport struct {
	SummaryFiles   []string           `json:"summaryFiles,omitempty"`
	TopicFiles     []string           `json:"topicFiles,omitempty"`
	SummaryUpdated bool               `json:"summaryUpdated,omitempty"`
	ModelCalls     int                `json:"modelCalls"`
	DryRun         bool               `json:"dryRun,omitempty"`
	Scan           *SessionScanReport `json:"scan,omitempty"`
}

const consolidateJob = "consolidate"
const consolidateExplicit = "consolidate/explicit"
const consolidateLastScanRun = "consolidate/last_scan_run"

func (e *MemoryEngine) Consolidate(ctx context.Context, opts ConsolidateOptions) (ConsolidateReport, error) {
	report := ConsolidateReport{DryRun: opts.DryRun}
	if e == nil || e.store == nil {
		return report, errors.New("记忆存储未打开")
	}
	if !e.consolidating.CompareAndSwap(false, true) {
		return report, errors.New("已有整理任务正在进行，请稍后再试")
	}
	defer e.consolidating.Store(false)
	now := opts.Now
	if now.IsZero() {
		now = e.now()
	}
	if opts.DryRun {
		return report, nil
	}
	if opts.ScanSessions {
		scan, err := e.ScanSessions(ctx, SessionScanOptions{
			QuietPeriod: opts.QuietPeriod, Now: now, Roots: opts.SessionRoots,
			BaselineOnFirstRun: opts.BaselineOnFirstRun, FilterTransient: opts.FilterTransient,
		})
		report.Scan = &scan
		if err != nil {
			return report, fmt.Errorf("扫描会话失败：%w", err)
		}
	}
	if err := e.runTwoStagePipeline(ctx, opts.Chat, now, opts.RebuildSummary, opts.QuietPeriod, opts.OnProgress, &report); err != nil {
		return report, err
	}
	key := consolidateExplicit
	if opts.ScanSessions {
		key = consolidateLastScanRun
	}
	stamp := now.UTC().Format(time.RFC3339)
	return report, saveWatermark(ctx, e.store, watermark{
		JobID: consolidateJob, Key: key, CursorTS: stamp, Status: sessionStatusOK, UpdatedAt: stamp,
	})
}

func (e *MemoryEngine) consolidateClient() *ChatClient {
	cfg := e.Config()
	base, key, model := cfg.APIBaseURL, cfg.APIKey, cfg.AgentModel
	client := newChatClient(base, key, model)
	if model == "" {
		client.Model = defaultAgentModel
	}
	client.MaxTokens = 0
	client.ReasoningEffort = ""
	return client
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
	if now.After(s.lastSuccess) {
		s.lastSuccess = now
	}
	s.nextRetry = time.Time{}
}

func (s *consolidateScheduler) recordFailure(now time.Time) {
	s.nextRetry = now.Add(consolidateRetryBackoff)
}

// lastConsolidateRun reads the persisted timestamp of the last full
// consolidation run so restarting durad does not reset the schedule timer.
func (e *MemoryEngine) lastConsolidateRun(ctx context.Context, scanSessions bool) (time.Time, error) {
	if e == nil || e.store == nil {
		return time.Time{}, nil
	}
	key := consolidateExplicit
	if scanSessions {
		key = consolidateLastScanRun
	}
	wm, ok, err := loadWatermark(ctx, e.store, consolidateJob, key)
	if err != nil {
		return time.Time{}, fmt.Errorf("读取整理水位 %s: %w", key, err)
	}
	if !ok {
		return time.Time{}, nil
	}
	return parseSessionTime(wm.CursorTS), nil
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
	sched := newConsolidateScheduler(time.Time{})

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-timer.C:
			cfg := e.Config()
			interval := consolidateInterval(cfg.ConsolidateHours)
			if interval == 0 {
				continue
			}
			persistedLast, err := e.lastConsolidateRun(ctx, cfg.ConsolidateScanSessions)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				slog.Warn("读取整理调度状态失败", "error", err)
				e.emitEvent("consolidator", "watermark_error", "读取整理调度状态失败", err)
				continue
			}
			if !sched.due(now, persistedLast, interval) {
				continue
			}
			ran, err := e.runScheduledConsolidate(ctx, ConsolidateInput{ScanSessions: cfg.ConsolidateScanSessions})
			if err != nil {
				sched.recordFailure(e.now())
			} else if ran {
				sched.recordSuccess(e.now())
			}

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
	report, err := e.RunConsolidateOnce(runCtx, in)
	if err != nil {
		log.Printf("consolidate: %v", err)
		e.emitEvent("consolidator", "scheduled_error", "scheduled consolidation failed", err)
		return true, err
	}
	if report.SummaryUpdated || len(report.SummaryFiles) > 0 {
		msg := fmt.Sprintf("summaries=%d topics=%d model_calls=%d", len(report.SummaryFiles), len(report.TopicFiles), report.ModelCalls)
		log.Printf("consolidate: %s", msg)
		e.emitEvent("consolidator", "scheduled_complete", msg, nil)
	}
	return true, nil
}
