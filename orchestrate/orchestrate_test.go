package orchestrate

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
)

type providerFunc func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (f providerFunc) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return f(ctx, req, emit)
}

func TestPoolSupportsBothEnginesPolicyCeilingAndChildIdentityIsolation(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "note.txt"), []byte("hello from workspace\n"), 0o644)
	tracePath := filepath.Join(t.TempDir(), "trace.jsonl")
	rec, err := trace.OpenRecorder(tracePath)
	if err != nil {
		t.Fatal(err)
	}

	pool := NewPool(PoolConfig{
		MaxConcurrency: 2,
		AllowedMode:    codingtools.ModeReadOnly,
		MaxOutputBytes: 1024,
		Trace:          rec,
	})

	// Host ceiling must reject privilege escalation to ModeExecute.
	if _, _, err := pool.OpenAgent(context.Background(), AgentSpec{
		Provider: providerFunc(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) { return agent.Reply{}, nil }),
		Model:    "m",
		Mode:     codingtools.ModeExecute,
		WorkDir:  dir,
	}); err == nil {
		t.Fatal("expected policy ceiling error for ModeExecute")
	}

	// Durable engine works seamlessly through Pool (both in-memory and on-disk).
	var mu sync.Mutex
	var seenIDs []agent.RequestIdentity
	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		mu.Lock()
		seenIDs = append(seenIDs, agent.IdentityFromContext(ctx))
		mu.Unlock()
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "answer"}}}, nil
	})

	parentCtx := agent.WithIdentity(context.Background(), agent.RequestIdentity{
		TraceID:    "tr-orch-1",
		AgentID:    "root",
		ToolCallID: "parent-call",
		IntentID:   "parent-intent-must-not-leak",
	})

	for _, tc := range []struct {
		name string
		path string
	}{
		{name: "memory", path: ""},
		{name: "sqlite", path: filepath.Join(t.TempDir(), "worker.sqlite")},
	} {
		res, err := pool.RunAgent(parentCtx, AgentSpec{
			AgentID:     "worker-" + tc.name,
			Engine:      EngineDurable,
			SessionPath: tc.path,
			Provider:    prov,
			Model:       "test-model",
			Mode:        codingtools.ModeReadOnly,
			WorkDir:     dir,
		}, "inspect")
		if err != nil {
			t.Fatalf("mode %s RunAgent: %v", tc.name, err)
		}
		if res.Output != "answer" || res.ParentAgentID != "root" || res.Engine != EngineDurable {
			t.Fatalf("unexpected result for %s: %+v", tc.name, res)
		}
	}
	_ = rec.Close()

	for _, id := range seenIDs {
		if id.TraceID != "tr-orch-1" || id.ParentAgentID != "root" {
			t.Fatalf("broken lineage: %+v", id)
		}
		if id.IntentID != "" || id.ToolCallID != "" {
			t.Fatalf("parent IntentID/ToolCallID leaked to child: %+v", id)
		}
	}
	events, err := trace.ReadFile(tracePath, trace.Filter{TraceID: "tr-orch-1"})
	if err != nil || len(events) < 4 {
		t.Fatalf("expected >=4 trace events, got %d err=%v", len(events), err)
	}
}

func TestForkJoinThreeStateCascadingCancelZeroLeak(t *testing.T) {
	// Concurrency=2 with 3 tasks:
	// - task 1 blocks inside a running tool (State 3: tool/container running)
	// - task 2 blocks inside SSE model stream (State 2: streaming SSE)
	// - task 3 blocks waiting for a pool semaphore slot (State 1: queued)
	toolEntered := make(chan struct{})
	sseEntered := make(chan struct{})
	var toolCanceled, sseCanceled atomic.Bool

	blockingTool := fakeBlockingTool{
		entered:  toolEntered,
		canceled: &toolCanceled,
	}

	var calls atomic.Int32
	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		n := calls.Add(1)
		if n == 1 {
			return agent.Reply{
				StopReason: "tool_use",
				Content:    []agent.Block{{Type: "tool_call", ID: "tc-block", Name: "block_tool", Arguments: json.RawMessage(`{}`)}},
			}, nil
		}
		close(sseEntered)
		<-ctx.Done()
		sseCanceled.Store(true)
		return agent.Reply{}, ctx.Err()
	})

	pool := NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeReadOnly})
	fj := NewForkJoinTool(pool, AgentSpec{
		Engine:     EngineDurable,
		Provider:   prov,
		Model:      "m",
		ExtraTools: []agent.Tool{blockingTool},
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := fj.Execute(ctx, json.RawMessage(`{"tasks":[{"id":"w1","prompt":"p1"},{"id":"w2","prompt":"p2"},{"id":"w3","prompt":"p3"}]}`), nil)
		done <- err
	}()

	select {
	case <-toolEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("worker 1 never entered tool")
	}
	select {
	case <-sseEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("worker 2 never entered SSE stream")
	}
	// Give worker 3 a moment to queue on semaphore.
	time.Sleep(30 * time.Millisecond)

	cancelStart := time.Now()
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if elapsed := time.Since(cancelStart); elapsed > 2*time.Second {
			t.Fatalf("cascading cancel took too long: %v", elapsed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("fork-join did not drain after cancel")
	}
	if !toolCanceled.Load() || !sseCanceled.Load() {
		t.Fatalf("expected both tool and SSE workers canceled: tool=%v sse=%v", toolCanceled.Load(), sseCanceled.Load())
	}
}

func TestForkJoinDurableParentInterruptDoesNotRebillCompletedChildren(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "parent.sqlite")
	var childRuns atomic.Int32
	child3Started := make(chan struct{})
	childProv := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		n := childRuns.Add(1)
		if n == 3 {
			close(child3Started)
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		}
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "child-ok"}}}, nil
	})

	pool := NewPool(PoolConfig{MaxConcurrency: 3, AllowedMode: codingtools.ModeReadOnly})
	fj := NewForkJoinTool(pool, AgentSpec{Engine: EngineDurable, Provider: childProv, Model: "m"})

	var parentTurn atomic.Int32
	var toolResultSeen string
	parentProv := providerFunc(func(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		if parentTurn.Add(1) == 1 {
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "fj-1",
					Name:      "spawn_subagents",
					Arguments: json.RawMessage(`{"tasks":[{"id":"c1","prompt":"a"},{"id":"c2","prompt":"b"},{"id":"c3","prompt":"c"}]}`),
				}},
			}, nil
		}
		for _, m := range req.Messages {
			if m.Role == "tool" && len(m.Content) > 0 {
				toolResultSeen = m.Content[0].Text
			}
		}
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "acknowledged"}}}, nil
	})

	cfg := sdk.Config{Provider: parentProv, Model: "m", Tools: []agent.Tool{fj}}
	s1, err := durablesession.Open(context.Background(), dbPath, cfg)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancelParent := context.WithCancel(context.Background())
	promptDone := make(chan error, 1)
	go func() {
		promptDone <- s1.Prompt(runCtx, "fan out")
	}()
	select {
	case <-child3Started:
	case <-time.After(5 * time.Second):
		t.Fatal("child 3 never started")
	}
	cancelParent()
	<-promptDone
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	runsBeforeResume := childRuns.Load()
	s2, err := durablesession.Open(context.Background(), dbPath, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if err := s2.Resume(context.Background()); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	// ReplayUnsafe must NOT silently re-run children on resume!
	if got := childRuns.Load(); got != runsBeforeResume {
		t.Fatalf("ReplayUnsafe fork-join re-ran children on resume: before=%d after=%d", runsBeforeResume, got)
	}
	if !strings.Contains(toolResultSeen, "unknown") {
		t.Fatalf("expected unknown/interrupted tool feedback on resume, got %q", toolResultSeen)
	}
}

type fakeBlockingTool struct {
	entered  chan struct{}
	canceled *atomic.Bool
}

func (f fakeBlockingTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: "block_tool", Description: "blocks", Parameters: json.RawMessage(`{"type":"object"}`)}
}

func (f fakeBlockingTool) Execute(ctx context.Context, _ json.RawMessage, _ func(string)) ([]agent.Block, error) {
	close(f.entered)
	<-ctx.Done()
	f.canceled.Store(true)
	return nil, ctx.Err()
}
