package procmanager

import (
	"context"

	"github.com/tsukisic/dura/sdk"
)

func WithRootID(ctx context.Context, id string) context.Context {
	return sdk.WithRootID(ctx, id)
}

func RootIDFromContext(ctx context.Context) string {
	return sdk.RootIDFromContext(ctx)
}
