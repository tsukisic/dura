package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/workspace"
)

type cacheClock struct {
	now   func() time.Time
	after func(time.Duration, func()) func() bool
}

var realCacheClock = cacheClock{
	now: time.Now,
	after: func(delay time.Duration, callback func()) func() bool {
		return time.AfterFunc(delay, callback).Stop
	},
}

func cacheWarmingMode(res *resources.Resources, offline bool) (string, error) {
	mode := "idle"
	if raw := res.Settings["cacheWarming"]; raw != nil {
		if err := json.Unmarshal(raw, &mode); err != nil {
			return "", fmt.Errorf("cacheWarming: %w", err)
		}
	}
	switch mode {
	case "off", "idle", "streaming":
	default:
		return "", fmt.Errorf("invalid cacheWarming mode %q", mode)
	}
	if offline {
		mode = "off"
	}
	return mode, nil
}

type cacheWarmer struct {
	clock cacheClock
	mode  string
	host  *extensions.Host
	model func() string
	jobs  sync.WaitGroup

	mu         sync.Mutex
	closed     bool
	active     bool
	compacting bool
	run        *cacheWarmRun
}

type cacheWarmRun struct {
	selector string
	start    time.Time
	ctx      context.Context
	cancel   context.CancelFunc
	stop     func() bool

	delay, ttl time.Duration
	price      *provider.TokenCost
	tokens     int64
	refresh    provider.CacheRefresh
}

func (w *cacheWarmer) clear() {
	if run := w.run; run != nil {
		run.cancel()
		if run.stop != nil && run.stop() {
			w.jobs.Done()
		}
		w.run = nil
	}
}

func (w *cacheWarmer) reset() {
	if w != nil {
		w.mu.Lock()
		w.clear()
		w.mu.Unlock()
	}
}

func (w *cacheWarmer) stop() {
	if w != nil {
		w.mu.Lock()
		w.closed = true
		w.clear()
		w.mu.Unlock()
	}
}

func (w *cacheWarmer) onEvent(event agent.Event) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	switch event.Type {
	case agent.EventAgentStart:
		w.clear()
		w.active = true
	case agent.EventAgentEnd:
		w.active = false
		if w.mode != "idle" || event.Error != "" || event.Aborted {
			w.clear()
		} else if run := w.run; run != nil && run.delay > 0 {
			w.schedule(run, run.start)
		}
	case agent.EventCompactionStart:
		w.compacting = true
		w.clear()
	case agent.EventCompactionEnd:
		w.compacting = false
	case agent.EventBranchChanged:
		w.clear()
	}
}

func (w *cacheWarmer) begin(selector string) *cacheWarmRun {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || !w.active || w.compacting {
		return nil
	}
	w.clear()
	ctx, cancel := context.WithCancel(context.Background())
	run := &cacheWarmRun{selector: selector, start: w.clock.now(), ctx: ctx, cancel: cancel}
	w.run = run
	return run
}

func (w *cacheWarmer) record(run *cacheWarmRun, client *provider.Client, request agent.Request, model provider.Model, reply agent.Reply) {
	if run == nil || model.PromptCache == nil || model.PromptCache.Short <= 10 ||
		(reply.StopReason != "stop" && reply.StopReason != "tool_use") {
		return
	}
	refresh, err := client.PrepareCacheRefresh(request)
	if err != nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.run != run {
		return
	}
	run.ttl = time.Duration(model.PromptCache.Short) * time.Second
	run.delay = min(run.ttl-run.ttl/10, run.ttl-10*time.Second)
	run.price = model.Cost
	run.tokens = reply.Usage.Input + reply.Usage.CacheRead + reply.Usage.CacheWrite
	run.refresh = refresh
	if w.mode == "streaming" {
		w.schedule(run, run.start)
	}
}

func (w *cacheWarmer) schedule(run *cacheWarmRun, sent time.Time) {
	next := sent.Add(run.delay)
	deadline := next.Add((run.ttl - run.delay) / 2)
	maxAge := 30 * time.Minute
	if w.mode == "streaming" {
		maxAge = time.Hour
	}
	deadline = minTime(deadline, run.start.Add(maxAge))
	now := w.clock.now()
	if next.After(deadline) || !now.Before(deadline) {
		w.clear()
		return
	}
	w.jobs.Add(1)
	run.stop = w.clock.after(max(0, next.Sub(now)), func() {
		defer w.jobs.Done()
		w.refresh(run, deadline)
	})
}

func (w *cacheWarmer) refresh(run *cacheWarmRun, deadline time.Time) {
	w.mu.Lock()
	if w.run != run {
		w.mu.Unlock()
		return
	}
	run.stop = nil
	if !w.current(run, deadline) {
		w.clear()
		w.mu.Unlock()
		return
	}
	w.mu.Unlock()

	decision := run.decision(w.mode)
	action := decision.Action
	if w.host != nil {
		action = w.host.DecideCacheWarming(run.ctx, decision)
	}

	w.mu.Lock()
	if w.run != run {
		w.mu.Unlock()
		return
	}
	if action != "warm" || !w.current(run, deadline) {
		w.clear()
		w.mu.Unlock()
		return
	}
	sent := w.clock.now()
	ctx, cancel := context.WithTimeout(run.ctx, deadline.Sub(sent))
	w.mu.Unlock()
	err := run.refresh.Send(ctx)
	cancel()

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.run != run {
		return
	}
	if err != nil {
		w.clear()
		return
	}
	w.schedule(run, sent)
}

func (w *cacheWarmer) current(run *cacheWarmRun, deadline time.Time) bool {
	return w.clock.now().Before(deadline) && w.model() == run.selector
}

func (run *cacheWarmRun) decision(mode string) extensions.CacheWarmingDecision {
	decision := extensions.CacheWarmingDecision{
		Model: run.selector, Phase: mode, ContinuationProbability: 1, Action: "stop",
	}
	if mode == "idle" {
		decision.ContinuationProbability = 0.15
	}
	if price := run.price; price != nil && run.tokens > 0 {
		read := float64(run.tokens) * price.CacheRead / 1e6
		missPrice := price.Input
		if price.CacheWrite > 0 {
			missPrice = price.CacheWrite
		}
		decision.WarmCost = read + float64(run.refresh.OutputTokens)*price.Output/1e6
		decision.MissCost = max(0, float64(run.tokens)*missPrice/1e6-read)
		if decision.ContinuationProbability*decision.MissCost-decision.WarmCost >= 0.05 {
			decision.Action = "warm"
		}
	}
	return decision
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// cliWorkspace cancels scheduled or in-flight refreshes on frontend abort.
type cliWorkspace struct {
	*workspace.Workspace
	routes     *modelRoutes
	prepareMCP func(context.Context) error
}

func (w cliWorkspace) Abort() {
	w.routes.warming.Load().reset()
	w.Workspace.Abort()
}

func (w cliWorkspace) PromptMessage(ctx context.Context, message agent.Message) error {
	if w.prepareMCP != nil {
		if err := w.prepareMCP(ctx); err != nil {
			return err
		}
	}
	return w.Workspace.PromptMessage(ctx, message)
}

func (w cliWorkspace) Resume(ctx context.Context) error {
	if w.prepareMCP != nil {
		if err := w.prepareMCP(ctx); err != nil {
			return err
		}
	}
	return w.Workspace.Resume(ctx)
}
