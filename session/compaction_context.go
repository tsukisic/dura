package session

import "context"

// CompactionOptions captures the context values needed to replay Compact.
func CompactionOptions(ctx context.Context) (reason, instructions string) {
	return compactionReason(ctx), compactionInstructions(ctx)
}
