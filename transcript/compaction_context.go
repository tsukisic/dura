package transcript

import "context"

// CompactionOptions captures the context values needed to replay Compact.
func CompactionOptions(ctx context.Context) (reason, instructions string) {
	return compactionReason(ctx), compactionInstructions(ctx)
}

type compactionReasonKey struct{}

// WithCompactionReason labels the operation that initiated compaction.
func WithCompactionReason(ctx context.Context, reason string) context.Context {
	return context.WithValue(ctx, compactionReasonKey{}, reason)
}

func compactionReason(ctx context.Context) string {
	if reason, ok := ctx.Value(compactionReasonKey{}).(string); ok {
		return reason
	}
	return "manual"
}

type compactionInstructionsKey struct{}

// WithCompactionInstructions sets the focus of a compaction summary.
func WithCompactionInstructions(ctx context.Context, instructions string) context.Context {
	return context.WithValue(ctx, compactionInstructionsKey{}, instructions)
}

func compactionInstructions(ctx context.Context) string {
	instructions, _ := ctx.Value(compactionInstructionsKey{}).(string)
	return instructions
}
