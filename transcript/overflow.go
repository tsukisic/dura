package transcript

import "github.com/tsukisic/gopi/agent"

// ErrContextOverflow can be returned by custom providers to enable recovery.
var ErrContextOverflow = agent.ErrContextOverflow

// EstimateInputTokens estimates the model request's input size.
func EstimateInputTokens(request agent.Request) int { return agent.EstimateInputTokens(request) }

// IsContextOverflow recognizes explicit context limit errors from model providers.
func IsContextOverflow(err error) bool { return agent.IsContextOverflow(err) }

// ContextOverflowReason recognizes context limit stop reasons and error messages.
func ContextOverflowReason(reason string) bool { return agent.ContextOverflowReason(reason) }

// OverflowRecoveryFailed reports an overflow that persists after a completed
// compaction and model retry.
func OverflowRecoveryFailed(err error) agent.Event {
	message := "Context overflow recovery failed after one compact-and-retry attempt. Try reducing context or switching to a larger-context model."
	if err == nil {
		message = "Truncated response recovery failed after one compact-and-retry attempt."
	}
	return agent.Event{Type: agent.EventCompactionEnd, Reason: "overflow", Error: message}
}

// RecoverableLength reports a truncation consistent with context exhaustion.
func RecoverableLength(reply agent.Reply) bool {
	if !TruncatedReply(reply.StopReason) {
		return false
	}
	if reply.MaxOutputTokens > 0 && reply.Usage.Output < reply.MaxOutputTokens {
		return true
	}
	input := reply.Usage.Input + reply.Usage.CacheRead
	return reply.ContextWindow > 0 && reply.Usage.Output == 0 && input >= reply.ContextWindow-reply.ContextWindow/100
}

// CompletedOverflow reports a successful reply that exceeded its context window.
func CompletedOverflow(reply agent.Reply) bool {
	switch reply.StopReason {
	case "", "stop", "end_turn", "completed", "stop_sequence":
		return reply.ContextWindow > 0 && reply.Usage.Input+reply.Usage.CacheRead > reply.ContextWindow
	default:
		return false
	}
}

// TruncatedReply identifies the stop reasons used for output truncation.
func TruncatedReply(reason string) bool {
	switch reason {
	case "length", "max_tokens", "max_output_tokens":
		return true
	default:
		return false
	}
}

// FailedReply identifies the stop reasons used for an unsuccessful reply.
func FailedReply(reason string) bool {
	switch reason {
	case "error", "aborted", "cancelled", "canceled":
		return true
	default:
		return false
	}
}
