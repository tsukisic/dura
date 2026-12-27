package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

func TestPromptWithKeyIdempotentResumeAndConflict(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "child.sqlite")

	var modelCalls atomic.Int32
	prov := &scriptedProvider{
		handler: func(req agent.Request) (agent.Reply, []agent.Block) {
			n := modelCalls.Add(1)
			return textReply("reply-" + string(rune('0'+n)))
		},
	}

	s, err := durablesession.Open(ctx, dbPath, sdk.Config{Provider: prov, Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	out1, err := s.PromptWithKey(ctx, "subagent:a:turn:1", "hello turn 1")
	if err != nil {
		t.Fatalf("PromptWithKey 1: %v", err)
	}
	if out1.Status != "completed" || out1.Summary != "reply-1" {
		t.Fatalf("unexpected outcome 1: %+v", out1)
	}
	if modelCalls.Load() != 1 {
		t.Fatalf("expected 1 model call, got %d", modelCalls.Load())
	}

	// Same key + same prompt: zero extra entries, zero extra model calls.
	out2, err := s.PromptWithKey(ctx, "subagent:a:turn:1", "hello turn 1")
	if err != nil {
		t.Fatalf("PromptWithKey replay: %v", err)
	}
	if out2 != out1 {
		t.Fatalf("replay outcome mismatch: got %+v want %+v", out2, out1)
	}
	if modelCalls.Load() != 1 {
		t.Fatalf("expected still 1 model call after replay, got %d", modelCalls.Load())
	}

	// Same key + different prompt must fail with durable.ErrConflict.
	if _, err := s.PromptWithKey(ctx, "subagent:a:turn:1", "different prompt"); !errors.Is(err, durable.ErrConflict) {
		t.Fatalf("expected durable.ErrConflict, got %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and replay: still zero model calls, and exactly 1 user entry persisted.
	s2, err := durablesession.Open(ctx, dbPath, sdk.Config{Provider: prov, Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	out3, err := s2.PromptWithKey(ctx, "subagent:a:turn:1", "hello turn 1")
	if err != nil {
		t.Fatalf("PromptWithKey after reopen: %v", err)
	}
	if out3 != out1 || modelCalls.Load() != 1 {
		t.Fatalf("reopen replay failed: out=%+v calls=%d", out3, modelCalls.Load())
	}
	userEntries := 0
	for _, e := range s2.Entries() {
		if e.Message != nil && e.Message.Role == "user" {
			userEntries++
		}
	}
	if userEntries != 1 {
		t.Fatalf("expected 1 user entry, got %d", userEntries)
	}
}

type ctxProviderFunc func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (f ctxProviderFunc) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return f(ctx, req, emit)
}

func TestPromptWithKeyResumesInterruptedGenerationWithoutDuplicateUserEntry(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "interrupted.sqlite")

	started := make(chan struct{})
	var calls atomic.Int32
	prov := ctxProviderFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		if calls.Add(1) == 1 {
			close(started)
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		}
		reply, _ := textReply("resumed-ok")
		return reply, nil
	})

	s1, err := durablesession.Open(ctx, dbPath, sdk.Config{Provider: prov, Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := s1.PromptWithKey(runCtx, "subagent:b:turn:1", "do work")
		done <- err
	}()
	<-started
	cancel()
	if err := <-done; err == nil {
		t.Fatal("expected canceled error from interrupted PromptWithKey")
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and call PromptWithKey with same key: resumes original generation without duplicating user entry.
	s2, err := durablesession.Open(ctx, dbPath, sdk.Config{Provider: prov, Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	out, err := s2.PromptWithKey(ctx, "subagent:b:turn:1", "do work")
	if err != nil {
		t.Fatalf("PromptWithKey resume: %v", err)
	}
	if out.Status != "completed" || out.Summary != "resumed-ok" {
		t.Fatalf("unexpected resumed outcome: %+v", out)
	}
	userEntries := 0
	for _, e := range s2.Entries() {
		if e.Message != nil && e.Message.Role == "user" {
			userEntries++
		}
	}
	if userEntries != 1 {
		t.Fatalf("expected exactly 1 user entry after resume, got %d", userEntries)
	}
}

func TestBackgroundChildAutoWakeAndExternalParkSemanticsPreserved(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "bg-wake.sqlite")

	var root *durablesession.Session
	childRelease := make(chan struct{})

	spawnTool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:       "spawn_subagent",
			Parameters: json.RawMessage(`{"type":"object"}`),
		},
		Replay: durable.ReplaySafe,
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if inv.Wake != nil {
				return durabletool.ToolExecution{
					Result: &durabletool.ToolResult{
						Output: []agent.Block{{Type: "text", Text: "woken-from-bg"}},
					},
				}, nil
			}
			sigKey := "sub:demo:turn-1"
			if err := root.Transaction(ctx, func(tx *durable.Tx) error {
				_, err := root.SubmitChildTurnTx(tx, durablesession.ChildTurnRequest{
					ConversationID: "demo",
					OwnerTaskID:    inv.TaskID,
					TurnKey:        "subagent:demo:turn:1",
					Prompt:         "child work",
					NotifyTaskID:   inv.TaskID,
					NotifyKey:      sigKey,
				})
				return err
			}); err != nil {
				return durabletool.ToolExecution{}, err
			}
			root.EnsureBackgroundScheduler()
			return durabletool.ToolExecution{
				Park: &durabletool.ToolPark{
					Signals: []string{sigKey},
				},
			}, nil
		},
	}

	// Signal tool with no subscribed background submission must STILL return ErrSessionParked.
	humanSignalTool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:       "ask_human",
			Parameters: json.RawMessage(`{"type":"object"}`),
		},
		Replay: durable.ReplaySafe,
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if inv.Wake != nil {
				return durabletool.ToolExecution{
					Result: &durabletool.ToolResult{Output: []agent.Block{{Type: "text", Text: "approved"}}},
				}, nil
			}
			return durabletool.ToolExecution{
				Park: &durabletool.ToolPark{Signals: []string{"approval"}},
			}, nil
		},
	}

	var step atomic.Int32
	prov := &scriptedProvider{
		handler: func(req agent.Request) (agent.Reply, []agent.Block) {
			switch step.Add(1) {
			case 1:
				return toolReply("c1", "spawn_subagent", `{}`)
			case 2:
				return toolReply("c2", "ask_human", `{}`)
			default:
				return textReply("all-done")
			}
		},
	}

	childProv := ctxProviderFunc(func(ctx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		select {
		case <-childRelease:
		case <-ctx.Done():
			return agent.Reply{}, ctx.Err()
		}
		reply, _ := textReply("child-done")
		return reply, nil
	})

	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "m",
		Tools:    []agent.Tool{spawnTool, humanSignalTool},
	}, durablesession.Options{
		OnOpen: func(sess *durablesession.Session) error {
			root = sess
			return nil
		},
		ChildResolver: func(_ context.Context, _ *durablesession.Session, _ string) (durablesession.ChildSpec, error) {
			return durablesession.ChildSpec{
				Config: sdk.Config{Provider: childProv, Model: "m"},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	go func() {
		time.Sleep(40 * time.Millisecond)
		close(childRelease)
	}()

	err = s.Prompt(ctx, "go")
	if !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("expected ErrSessionParked on ask_human, got %v", err)
	}
	if step.Load() != 2 {
		t.Fatalf("expected parent to auto-wake past spawn_subagent into step 2, got step=%d", step.Load())
	}
}
