package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/tsukisic/gopi/agent"
)

// PromptCache describes the TTL of the retention tier sent by this client.
type PromptCache struct {
	Short int64 `json:"short"`
}

// TokenCost contains prices per million tokens, in USD.
type TokenCost struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	CacheRead  float64 `json:"cacheRead"`
	CacheWrite float64 `json:"cacheWrite"`
}

func (m Model) validateCacheConfig() error {
	if m.PromptCache != nil && (m.PromptCache.Short < 0 || m.PromptCache.Short > math.MaxInt64/int64(time.Second)) {
		return fmt.Errorf("%s: promptCache.short must be a duration in seconds", m.Selector())
	}
	if c := m.Cost; c != nil && min(c.Input, c.Output, c.CacheRead, c.CacheWrite) < 0 {
		return fmt.Errorf("%s: token costs must be nonnegative", m.Selector())
	}
	return nil
}

// CacheRefresh freezes one stateless HTTP request for use by the cache warmer.
type CacheRefresh struct {
	send         func(context.Context) error
	OutputTokens int
}

// Send performs one refresh without retries.
func (r CacheRefresh) Send(ctx context.Context) error {
	if r.send == nil {
		return fmt.Errorf("provider: cache refresh is not prepared")
	}
	return r.send(ctx)
}

// PrepareCacheRefresh preserves the complete prompt and caps generation at the
// API's supported minimum. The caller discards the reply and any proposed tools.
func (c *Client) PrepareCacheRefresh(req agent.Request) (CacheRefresh, error) {
	config := c.config
	var payload any
	var read func(io.Reader, emitter) (agent.Reply, error)
	switch config.API {
	case OpenAIResponses:
		config.MaxTokens = 16 // Native Responses rejects smaller caps.
		payload, read = responsesCodec(config, req)
	case OpenAIChatCompletions:
		config.MaxTokens = 1
		payload, read = chatRequest(config, req), readChat
	default:
		return CacheRefresh{}, fmt.Errorf("provider: %q does not support cache warming", config.API)
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return CacheRefresh{}, err
	}
	return CacheRefresh{OutputTokens: config.MaxTokens, send: func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := c.streamBody(ctx, req.Model, body, read, nil)
		return err
	}}, nil
}
