package agent

import (
	"context"
	"testing"
)

func TestIdentityDerivationClearsParentIntent(t *testing.T) {
	base := WithIdentity(context.Background(), RequestIdentity{
		TraceID:    "trace-1",
		AgentID:    "root",
		ToolCallID: "call-parent",
		IntentID:   "intent-parent",
	})

	toolCtx := WithToolIdentity(base, "call-2", "intent-2")
	got := IdentityFromContext(toolCtx)
	if got.TraceID != "trace-1" || got.AgentID != "root" || got.ToolCallID != "call-2" || got.IntentID != "intent-2" {
		t.Fatalf("unexpected tool identity: %+v", got)
	}

	childCtx := WithChildAgentIdentity(base, "worker-1")
	child := IdentityFromContext(childCtx)
	if child.TraceID != "trace-1" || child.AgentID != "worker-1" || child.ParentAgentID != "root" {
		t.Fatalf("unexpected child lineage: %+v", child)
	}
	if child.ToolCallID != "" || child.IntentID != "" {
		t.Fatalf("expected child tool/intent IDs cleared, got %+v", child)
	}
}
