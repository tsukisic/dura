package provider

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/tsukisic/gopi/agent"
)

// RetryConfig bounds the number of attempts and each backoff delay.
// Zero values default to three attempts, 250ms initially and a 5s cap.
// MaxAttempts of one runs the provider once.
type RetryConfig struct {
	MaxAttempts    int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}

// Retry wraps a provider. Only recoverable errors before the first emitted
// block are retried, even when the caller supplies a nil callback.
func Retry(next agent.Provider, config RetryConfig) agent.Provider {
	if config.MaxAttempts <= 0 {
		config.MaxAttempts = 3
	}
	if config.InitialBackoff <= 0 {
		config.InitialBackoff = 250 * time.Millisecond
	}
	if config.MaxBackoff <= 0 {
		config.MaxBackoff = 5 * time.Second
	}
	wrapped := retryProvider{next: next, config: config}
	if deferred, ok := next.(agent.DeferredProvider); ok {
		return struct {
			retryProvider
			deferredOperations
		}{wrapped, deferred}
	}
	return wrapped
}

type deferredOperations interface {
	PollDeferred(context.Context, string, string, func(agent.Block) error) (agent.Reply, error)
	CancelDeferred(context.Context, string, string) error
}

type retryProvider struct {
	next   agent.Provider
	config RetryConfig
}

func (p retryProvider) ProviderBase() any { return p.next }

// IsRetryable recognizes temporary service and transport errors.
func IsRetryable(err error) bool {
	_, ok := agent.ModelRetryAdvice(err)
	return ok
}

// ModelRetryAdvice classifies HTTP and in-stream model service failures.
func (e *APIError) ModelRetryAdvice() (time.Duration, bool) {
	switch e.StatusCode {
	case http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError,
		http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout, 529:
		return e.RetryAfter, true
	case 0:
		switch strings.ToLower(e.Code) {
		case "overloaded_error", "rate_limit_error", "rate_limit", "rate_limit_exceeded", "server_error", "api_error", "internal_error", "service_unavailable", "temporarily_unavailable":
			return e.RetryAfter, true
		}
	}
	return 0, false
}

func (p retryProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	delay := min(p.config.InitialBackoff, p.config.MaxBackoff)
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return agent.Reply{}, err
		}
		emitted := false
		reply, err := p.next.Stream(ctx, req, func(block agent.Block) error {
			emitted = true
			if emit != nil {
				return emit(block)
			}
			return nil
		})
		if err == nil || emitted || attempt >= p.config.MaxAttempts {
			return reply, err
		}
		after, ok := agent.ModelRetryAdvice(err)
		if !ok {
			return reply, err
		}
		wait := min(max(after, delay), p.config.MaxBackoff)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return agent.Reply{}, ctx.Err()
		case <-timer.C:
		}
		delay += min(delay, p.config.MaxBackoff-delay)
	}
}
