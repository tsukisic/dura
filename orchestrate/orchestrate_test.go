package orchestrate

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/trace"
)

type providerFunc func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (f providerFunc) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return f(ctx, req, emit)
}

func TestPoolDefaultsCeilingAndTrace(t *testing.T) {
	t.Parallel()
	p := NewPool(PoolConfig{})
	if cap(p.sem) != 4 {
		t.Fatalf("default semaphore cap = %d, want 4", cap(p.sem))
	}
	if p.allowedMode != codingtools.ModeReadOnly {
		t.Fatalf("default allowedMode = %q, want %q", p.allowedMode, codingtools.ModeReadOnly)
	}
	if p.Trace() != nil {
		t.Fatalf("expected nil initial trace recorder")
	}

	tracePath := filepath.Join(t.TempDir(), "pool-trace.jsonl")
	rec, err := trace.OpenRecorder(tracePath)
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Close()

	p2 := NewPool(PoolConfig{
		MaxConcurrency: 2,
		AllowedMode:    codingtools.ModeExecute,
		Trace:          rec,
	})
	if cap(p2.sem) != 2 || p2.allowedMode != codingtools.ModeExecute || p2.Trace() != rec {
		t.Fatalf("unexpected custom pool: cap=%d mode=%q trace=%v", cap(p2.sem), p2.allowedMode, p2.Trace())
	}
	p.SetTrace(rec)
	if p.Trace() != rec {
		t.Fatalf("SetTrace did not update pool trace recorder")
	}
}
