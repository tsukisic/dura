package sdk

import (
	"context"
	"testing"
)

func TestRootIDRoundTripsContext(t *testing.T) {
	ctx := WithRootID(context.Background(), "root-1")
	if got := RootIDFromContext(ctx); got != "root-1" {
		t.Fatalf("RootIDFromContext = %q, want root-1", got)
	}
	if got := RootIDFromContext(context.Background()); got != "" {
		t.Fatalf("RootIDFromContext without value = %q", got)
	}
}
