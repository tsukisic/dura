package memory

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestContextForSessionPropagatesCancellationToDBReads verifies that
// ContextWithContext, projectHead, and memoryIndex propagate ctx into
// underlying SQLite QueryContext reads instead of hanging on uncancelable
// db.Query calls.
func TestContextForSessionPropagatesCancellationToDBReads(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "memory")
	t.Setenv("HOME", filepath.Join(root, "home"))
	t.Setenv(dataDirEnv, dataDir)
	t.Setenv(duraMemoryEnv, memDir)

	eng, err := Open(Config{DataDir: dataDir, MemoryDir: memDir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = eng.Close() }()

	const scope = "project:test/ctx-cancel"
	added, err := eng.AddMemory(ctx, MemoryAddInput{
		Text:  "remember database context propagation",
		Scope: scope,
		Kind:  "fact",
	})
	if err != nil {
		t.Fatalf("AddMemory: %v", err)
	}
	// Remove projected Markdown caches so projectHead and memoryIndex must hit SQLite.
	_ = os.Remove(filepath.Join(memDir, memoryProjectDir, memorySlug(scope)+".md"))
	_ = os.Remove(filepath.Join(memDir, memoryIndexFile))

	// Pre-canceled context must abort projectHead, memoryIndex, and ContextWithContext.
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	if _, _, _, err := eng.projectHead(canceledCtx, scope); !errors.Is(err, context.Canceled) {
		t.Fatalf("projectHead(canceled) = %v, want context.Canceled", err)
	}
	if _, err := eng.memoryIndex(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("memoryIndex(canceled) = %v, want context.Canceled", err)
	}
	if _, err := eng.ContextWithContext(canceledCtx, "", scope); !errors.Is(err, context.Canceled) {
		t.Fatalf("ContextWithContext(canceled) = %v, want context.Canceled", err)
	}

	// Hold the sole SQLite pool connection (MaxOpenConns=1): any DB read that
	// forgot QueryContext would hang indefinitely, while QueryContext aborts
	// promptly when the caller's deadline expires.
	conn, err := eng.store.db.Conn(ctx)
	if err != nil {
		t.Fatalf("acquire sole db conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	for _, tc := range []struct {
		name string
		call func(context.Context) error
	}{
		{
			name: "projectHead",
			call: func(c context.Context) error {
				_, _, _, err := eng.projectHead(c, scope)
				return err
			},
		},
		{
			name: "memoryIndex",
			call: func(c context.Context) error {
				_, err := eng.memoryIndex(c)
				return err
			},
		},
		{
			name: "ContextWithContext",
			call: func(c context.Context) error {
				_, err := eng.ContextWithContext(c, "", scope)
				return err
			},
		},
		{
			name: "ReadWithContext_scope",
			call: func(c context.Context) error {
				_, err := eng.ReadWithContext(c, scope)
				return err
			},
		},
		{
			name: "Trace",
			call: func(c context.Context) error {
				_, err := eng.Trace(c, added.ID)
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			timeoutCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
			defer cancel()
			start := time.Now()
			callErr := tc.call(timeoutCtx)
			if !errors.Is(callErr, context.DeadlineExceeded) {
				t.Fatalf("%s under contended pool = %v, want context.DeadlineExceeded", tc.name, callErr)
			}
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Fatalf("%s took too long (%v) to honor context deadline", tc.name, elapsed)
			}
		})
	}
}
