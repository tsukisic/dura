package memory

import (
	"context"
	"errors"
	"testing"
	"time"
)

// SessionStart must honor the caller's deadline even if the sole DB connection
// is occupied while it tries to record the admitted cards.
func TestContextForSessionPropagatesCancellationToRouteState(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	engine, store, _ := testEngine(t)
	conn, err := store.db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	if _, err := engine.ContextForSessionWithContext(ctx, ContextInput{SessionID: "blocked", Scope: "global"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SessionStart under contended pool: %v", err)
	}
}
