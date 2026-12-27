package sdk

import "context"

type rootIDKey struct{}

// WithRootID binds the root session identifier to ctx so nested tool and
// process work can be attributed to the root conversation.
func WithRootID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, rootIDKey{}, id)
}

// RootIDFromContext returns the root session identifier bound to ctx.
func RootIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(rootIDKey{}).(string)
	return id
}
