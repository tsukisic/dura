package procmanager

import "context"

type rootIDKey struct{}

func WithRootID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, rootIDKey{}, id)
}

func RootIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(rootIDKey{}).(string)
	return id
}
