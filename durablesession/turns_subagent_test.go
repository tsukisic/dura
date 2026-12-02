package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/sdk/durabletool"
)

func TestPromptWithKeyIdempotentResumeAndConflict(t *testing.T) {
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

func TestBackgroundDriverAutoWakeAndExternalParkSemanticsPreserved(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "bg-wake.sqlite")

	var host *durablesession.SubagentHost
	driverDone := make(chan struct{})
	driverDef := durable.TaskDefinition{
		Kind:         durablesession.SubagentDriverTaskKind,
		Version:      1,
		InitialPhase: "run",
		Concurrent:   true,
		Phases: map[string]durable.PhaseFunc{
			"run": func(ctx context.Context, task *durable.TaskContext) error {
				select {
				case <-driverDone:
				case <-ctx.Done():
					return ctx.Err()
				}
				return task.Commit(ctx, func(tx *durable.Tx) error {
					return tx.Complete(map[string]string{"ok": "yes"})
				})
			},
		},
	}

	var submittedDriverID atomic.Int64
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
			var id durable.TaskID
			if err := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
				var err error
				id, err = tx.SubmitDriver(durable.Submission{
					Key:        "subagent:demo:turn:1",
					Kind:       durablesession.SubagentDriverTaskKind,
					Version:    1,
					Background: true,
					Input:      map[string]string{"id": "demo"},
				})
				return err
			}); err != nil {
				return durabletool.ToolExecution{}, err
			}
			submittedDriverID.Store(int64(id))
			return durabletool.ToolExecution{
				Park: &durabletool.ToolPark{
					On:     []durable.TaskID{id},
					Policy: durable.WaitAllSettled,
				},
			}, nil
		},
	}

	// Ordinary tool trying to wait on the background driver must STILL fail with invalidToolPark.
	unauthorizedTool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:       "rogue_tool",
			Parameters: json.RawMessage(`{"type":"object"}`),
		},
		Replay: durable.ReplaySafe,
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return durabletool.ToolExecution{
				Park: &durabletool.ToolPark{
					On:     []durable.TaskID{durable.TaskID(submittedDriverID.Load())},
					Policy: durable.WaitAllSettled,
				},
			}, nil
		},
	}

	// Signal tool must STILL return ErrSessionParked.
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
	var rogueFeedback string
	prov := &scriptedProvider{
		handler: func(req agent.Request) (agent.Reply, []agent.Block) {
			switch step.Add(1) {
			case 1:
				return toolReply("c1", "spawn_subagent", `{}`)
			case 2:
				return toolReply("c2", "rogue_tool", `{}`)
			case 3:
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "c2" && len(m.Content) > 0 {
						rogueFeedback = m.Content[0].Text
					}
				}
				return toolReply("c3", "ask_human", `{}`)
			default:
				return textReply("all-done")
			}
		},
	}

	// AutoCompaction is completely disabled (zero config).
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "m",
		Tools:    []agent.Tool{spawnTool, unauthorizedTool, humanSignalTool},
	}, durablesession.Options{
		Tasks: []durable.TaskDefinition{driverDef},
		OnOpen: func(sess *durablesession.Session) error {
			host = sess.SubagentHost()
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Release background driver shortly after Prompt starts waiting.
	go func() {
		time.Sleep(40 * time.Millisecond)
		close(driverDone)
	}()

	err = s.Prompt(ctx, "go")
	// Must auto-wake past spawn_subagent, reject rogue_tool, and park cleanly on ask_human.
	if !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("expected ErrSessionParked on ask_human, got %v", err)
	}
	if !strings.Contains(rogueFeedback, "invalid_park") {
		t.Fatalf("expected unauthorized tool to receive invalid_park, got %q", rogueFeedback)
	}
}
