package session

import (
	"errors"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/internal/providercap"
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
	return c.ThresholdTokens > 0 && EstimateInputTokens(request) >= c.ThresholdTokens
}

// ShouldCompactForModel uses the provider pinned to this request, so model
// changes and registry reloads affect the same turn as the route change.
func (c AutoCompactionConfig) ShouldCompactForModel(request agent.Request, provider agent.Provider) bool {
	if c.ThresholdTokens > 0 || c.ModelReserveTokens == 0 {
		return c.ShouldCompact(request)
	}
	limits, ok := providercap.Find[interface{ ModelContextWindow(string) int }](provider)
	if !ok {
		return false
	}
	window := limits.ModelContextWindow(request.Model)
	return window > 0 && EstimateInputTokens(request) > window-c.ModelReserveTokens
}

// EstimateInputTokens estimates the model request's input size.
func EstimateInputTokens(request agent.Request) int {
	size := len(request.System)
	for _, tool := range request.Tools {
		size += len(tool.Name) + len(tool.Description) + len(tool.Parameters)
	}
	for _, message := range request.Messages {
		size += 16
		for _, block := range message.Content {
			size += len(block.Text) + len(block.Name) + len(block.Arguments)
			if block.Type == "image" {
				size += 1024
			}
		}
	}
	return (size + 3) / 4
}

// ErrContextOverflow can be returned by custom providers to enable recovery.
var ErrContextOverflow = errors.New("model context window exceeded")

// IsContextOverflow recognizes explicit context limit errors from model providers.
func IsContextOverflow(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrContextOverflow) || ContextOverflowReason(err.Error())
}

// OverflowRecoveryFailed reports an overflow that persists after a completed
// compaction and model retry.
func OverflowRecoveryFailed(err error) agent.Event {
	message := "Context overflow recovery failed after one compact-and-retry attempt. Try reducing context or switching to a larger-context model."
	if err == nil {
		message = "Truncated response recovery failed after one compact-and-retry attempt."
	}
	return agent.Event{Type: agent.EventCompactionEnd, Reason: "overflow", Error: message}
}

func recoverableLength(reply agent.Reply) bool {
	if !truncated(reply.StopReason) {
		return false
	}
	if reply.MaxOutputTokens > 0 && reply.Usage.Output < reply.MaxOutputTokens {
		return true
	}
	input := reply.Usage.Input + reply.Usage.CacheRead
	return reply.ContextWindow > 0 && reply.Usage.Output == 0 && input >= reply.ContextWindow-reply.ContextWindow/100
}

func completedOverflow(reply agent.Reply) bool {
	switch reply.StopReason {
	case "", "stop", "end_turn", "completed", "stop_sequence":
		return reply.ContextWindow > 0 && reply.Usage.Input+reply.Usage.CacheRead > reply.ContextWindow
	default:
		return false
	}
}

// ContextOverflowReason recognizes context limit stop reasons and error messages.
func ContextOverflowReason(reason string) bool {
	text := strings.ToLower(reason)
	for _, fragment := range []string{
		"context_length_exceeded", "context_window_exceeded", "context_limit_exceeded",
		"maximum context length", "context window exceeded", "exceeds the context window",
		"exceeds the model's context window", "input is too long", "prompt is too long",
		"request exceeds the maximum context", "input token count exceeds",
	} {
		if strings.Contains(text, fragment) {
			return true
		}
	}
	return false
}
