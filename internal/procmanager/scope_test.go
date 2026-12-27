package procmanager

import (
	"context"
	"testing"

	"github.com/tsukisic/dura/sdk"
)

func TestRootIDScopeSharedWithSDK(t *testing.T) {
	ctx := WithRootID(context.Background(), "root-1")
	if got := sdk.RootIDFromContext(ctx); got != "root-1" {
		t.Fatalf("sdk.RootIDFromContext(procmanager.WithRootID) = %q", got)
	}
	ctx = sdk.WithRootID(context.Background(), "root-2")
	if got := RootIDFromContext(ctx); got != "root-2" {
		t.Fatalf("procmanager.RootIDFromContext(sdk.WithRootID) = %q", got)
	}
}
