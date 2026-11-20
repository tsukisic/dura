package extensions

import (
	"context"
	"time"
)

// CacheWarmingDecision describes the scheduler's proposed action before a refresh.
type CacheWarmingDecision struct {
	Model                   string  `json:"model"`
	Phase                   string  `json:"phase"`
	WarmCost                float64 `json:"warmCost"`
	MissCost                float64 `json:"missCost"`
	ContinuationProbability float64 `json:"continuationProbability"`
	Action                  string  `json:"action"`
}

// DecideCacheWarming applies the last valid override in extension load order.
func (h *Host) DecideCacheWarming(ctx context.Context, decision CacheWarmingDecision) string {
	action := decision.Action
	targets := h.hooks[hookCacheWarmingDecision]
	if len(targets) == 0 {
		return action
	}
	if err := h.begin(); err != nil {
		return action
	}
	defer h.end()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for _, process := range targets {
		var result struct {
			Action string `json:"action"`
		}
		err := process.call(ctx, "hook/cache_warming_decision", decision, &result, nil)
		if err == nil && (result.Action == "warm" || result.Action == "stop") {
			action = result.Action
		}
	}
	return action
}
