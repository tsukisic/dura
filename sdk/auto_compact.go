package sdk

import (
	"errors"

	"github.com/tsukisic/gopi/agent"
)

// AutoCompactionConfig controls proactive compaction. ThresholdTokens is an
// estimated input token threshold. Zero disables proactive compaction.
// KeepLast is the number of recent messages to retain and defaults to 4.
// Overflow recovery retains the latest message and its complete tool group.
type AutoCompactionConfig struct {
	ThresholdTokens int
	// ModelReserveTokens enables a model-dependent threshold when positive
	// and ThresholdTokens is zero.
	ModelReserveTokens int
	// BackgroundThresholdTokens enables passive compaction in durable sessions.
	BackgroundThresholdTokens int
	KeepLast                  int
}

func (c AutoCompactionConfig) Validate() error {
	if c.ThresholdTokens < 0 || c.ModelReserveTokens < 0 || c.BackgroundThresholdTokens < 0 || c.KeepLast < 0 {
		return errors.New("auto compaction threshold and retention must be non-negative")
	}
	return nil
}

func (c AutoCompactionConfig) Retain() int {
	if c.KeepLast == 0 {
		return 4
	}
	return c.KeepLast
}

// ShouldCompact estimates text and JSON tokens at four bytes per token.
// Image payloads count separately from their base64 transport encoding.
func (c AutoCompactionConfig) ShouldCompact(request agent.Request) bool {
	return c.ThresholdTokens > 0 && agent.EstimateInputTokens(request) >= c.ThresholdTokens
}

// ShouldCompactForModel uses the provider pinned to this request, so model
// changes affect the same turn as the route change.
func (c AutoCompactionConfig) ShouldCompactForModel(request agent.Request, provider agent.Provider) bool {
	if c.ThresholdTokens > 0 || c.ModelReserveTokens == 0 {
		return c.ShouldCompact(request)
	}
	limits, ok := agent.FindProviderCapability[interface{ ModelContextWindow(string) int }](provider)
	var window int
	if ok {
		window = limits.ModelContextWindow(request.Model)
	}
	return c.ShouldCompactForWindow(request, window)
}

// ShouldCompactForWindow uses an already resolved context window. A zero or
// negative window means the limit is unknown.
func (c AutoCompactionConfig) ShouldCompactForWindow(request agent.Request, contextWindow int) bool {
	if c.ThresholdTokens > 0 || c.ModelReserveTokens == 0 {
		return c.ShouldCompact(request)
	}
	return contextWindow > 0 && agent.EstimateInputTokens(request) > contextWindow-c.ModelReserveTokens
}
