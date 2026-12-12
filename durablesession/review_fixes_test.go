package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/trace"
)

type rfProvider struct {
	fn func(ctx context.Context, req agent.Request) (agent.Reply, error)
}

func (p rfProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	reply, err := p.fn(ctx, req)
	if err != nil {
		return agent.Reply{}, err
	}
	for _, b := range reply.Content {
		if err := emit(b); err != nil {
			return agent.Reply{}, err
		}
	}
	return reply, nil
}

type rfSimpleTool struct {
	name   string
	schema json.RawMessage
	exec   func(ctx context.Context, args json.RawMessage) ([]agent.Block, error)
}

func (t rfSimpleTool) Spec() agent.ToolSpec {
	schema := t.schema
	if len(schema) == 0 {
		schema = json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}}}`)
	}
	return agent.ToolSpec{Name: t.name, Description: t.name, Parameters: schema}
}
func (t rfSimpleTool) ReplaySafe() bool { return true }
func (t rfSimpleTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	return t.exec(ctx, args)
}

// TestPromptWithKeyPreservesParkedPinOnDedupAndBusy verifies P1-Tree-6 & P2:
// Querying a terminal key or hitting ErrBusy on PromptWithKey must NOT clobber
// the existing s.pin belonging to a parked generation.
func TestPromptWithKeyPreservesParkedPinOnDedupAndBusy(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "pin.sqlite")

	parkTool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:       "park_me",
			Parameters: json.RawMessage(`{"type":"object","properties":{}}`),
		},
		Replay:  durable.ReplaySafe,
		Version: "1/park_me",
		Run: func(_ context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if inv.Wake != nil {
				return durabletool.ToolExecution{
					Result: &durabletool.ToolResult{Output: []agent.Block{{Type: "text", Text: "resumed"}}},
				}, nil
			}
			return durabletool.ToolExecution{
				Park: &durabletool.ToolPark{
					Checkpoint: json.RawMessage(`{"step":1}`),
					Signals:    []string{"go"},
				},
			}, nil
		},
	}

	var calls atomic.Int32
	prov := rfProvider{fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
		switch calls.Add(1) {
		case 1:
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done-1"}}}, nil
		case 2:
			return agent.Reply{
				StopReason: "tool_use",
				Content:    []agent.Block{{Type: "tool_call", ID: "c-park", Name: "park_me", Arguments: json.RawMessage(`{}`)}},
			}, nil
		default:
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done-after-park"}}}, nil
		}
	}}

	s, err := Open(ctx, dbPath, sdk.Config{Provider: prov, Model: "m", Tools: []agent.Tool{parkTool}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Turn 1 completes normally.
	out1, err := s.PromptWithKey(ctx, "turn-1", "first")
	if err != nil || out1.Status != "completed" {
		t.Fatalf("turn-1: out=%+v err=%v", out1, err)
	}

	// Turn 2 parks on durable tool signal.
	_, err = s.PromptWithKey(ctx, "turn-2", "second")
	if !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("expected ErrSessionParked on turn-2, got %v", err)
	}

	// Simulate an active pinnedTools belonging to the parked generation.
	s.mu.Lock()
	sentinelPin := &pinnedTools{requestID: "turn-2:req:0", provider: s.provider, bindings: s.catalog, done: make(chan struct{})}
	s.pin = sentinelPin
	s.mu.Unlock()

	// Case A: PromptWithKey with an already-terminal key ("turn-1") must return stored outcome
	// without overwriting or closing sentinelPin!
	dupOut, err := s.PromptWithKey(ctx, "turn-1", "first")
	if err != nil || dupOut.Status != "completed" || dupOut.Summary != "done-1" {
		t.Fatalf("dedup turn-1: out=%+v err=%v", dupOut, err)
	}
	s.mu.Lock()
	if s.pin != sentinelPin {
		s.mu.Unlock()
		t.Fatal("dedup lookup clobbered existing parked s.pin")
	}
	s.mu.Unlock()
	select {
	case <-sentinelPin.done:
		t.Fatal("dedup lookup closed existing parked s.pin.done")
	default:
	}

	// Case B: PromptWithKey with a brand-new key ("turn-3") while turn-2 is parked must return
	// sdk.ErrBusy without overwriting or closing sentinelPin!
	_, busyErr := s.PromptWithKey(ctx, "turn-3", "third")
	if !errors.Is(busyErr, sdk.ErrBusy) {
		t.Fatalf("expected sdk.ErrBusy while turn-2 parked, got %v", busyErr)
	}
	s.mu.Lock()
	if s.pin != sentinelPin {
		s.mu.Unlock()
		t.Fatal("ErrBusy clobbered existing parked s.pin")
	}
	s.mu.Unlock()
	select {
	case <-sentinelPin.done:
		t.Fatal("ErrBusy closed existing parked s.pin.done")
	default:
	}
}

// TestForegroundWaitObservesBackgroundSchedulerExit verifies P1-Tree-7:
// When a foreground generation waits on a subscribed child submission and the
// background scheduler exits with an error, Prompt must return that error immediately rather than hanging.
func TestForegroundWaitObservesBackgroundSchedulerExit(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dbPath := filepath.Join(t.TempDir(), "bg-exit.sqlite")

	bgErr := errors.New("synthetic background scheduler crash")

	var root *Session
	waiter := make(chan durable.TaskID, 1)
	spawnWaitTool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{
			Name:       "spawn_subagent",
			Parameters: json.RawMessage(`{"type":"object","properties":{}}`),
		},
		Replay:  durable.ReplaySafe,
		Version: "1/test_spawn",
		Run: func(ctx context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			sigKey := "sub:child-1:turn-1"
			err := root.Transaction(ctx, func(tx *durable.Tx) error {
				_, subErr := root.SubmitChildTurnTx(tx, ChildTurnRequest{
					ConversationID: "child-1",
					OwnerTaskID:    inv.TaskID,
					TurnKey:        "turn-1",
					Prompt:         "work",
					NotifyTaskID:   inv.TaskID,
					NotifyKey:      sigKey,
				})
				return subErr
			})
			if err != nil {
				return durabletool.ToolExecution{}, err
			}
			root.EnsureBackgroundScheduler()
			waiter <- inv.TaskID
			return durabletool.ToolExecution{
				Park: &durabletool.ToolPark{
					Checkpoint: json.RawMessage(`{}`),
					Signals:    []string{sigKey},
				},
			}, nil
		},
	}

	prov := rfProvider{fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
		return agent.Reply{
			StopReason: "tool_use",
			Content:    []agent.Block{{Type: "tool_call", ID: "c-bg", Name: "spawn_subagent", Arguments: json.RawMessage(`{}`)}},
		}, nil
	}}

	s, err := OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", Tools: []agent.Tool{spawnWaitTool},
	}, Options{
		ChildResolver: func(_ context.Context, _ *Session, _ string) (ChildSpec, error) {
			return ChildSpec{
				Config: sdk.Config{
					Provider: rfProvider{fn: func(ctx context.Context, _ agent.Request) (agent.Reply, error) {
						<-ctx.Done()
						return agent.Reply{}, ctx.Err()
					}},
					Model: "m",
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	root = s

	// Hold the background runner until the foreground tool has committed its park.
	exit := make(chan struct{})
	s.mu.Lock()
	s.runBackground = func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-exit:
			return bgErr
		}
	}
	s.mu.Unlock()

	result := make(chan error, 1)
	go func() { result <- s.Prompt(ctx, "wait on background child") }()
	var id durable.TaskID
	select {
	case id = <-waiter:
	case err := <-result:
		t.Fatalf("prompt ended before child admission: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		task, err := s.rt.GetTask(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if task.Status == durable.Sleeping {
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(exit)
	select {
	case err := <-result:
		if !errors.Is(err, bgErr) {
			t.Fatalf("expected background error %v, got %v", bgErr, err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

// TestPreToolUsePersistedDecisionEnforcedWithoutHooksOnReopen verifies P1-Hook-1:
// Both persisted PreToolDeny and persisted UpdatedInput overwrite remain strictly
// enforced when reopening a session with Hooks == nil.
func TestPreToolUsePersistedDecisionEnforcedWithoutHooksOnReopen(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "pretool-reopen.sqlite")

	var (
		mu             sync.Mutex
		denyToolCalled bool
		rewriteSawPath string
	)
	denyTool := rfSimpleTool{
		name: "danger",
		exec: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
			mu.Lock()
			denyToolCalled = true
			mu.Unlock()
			return []agent.Block{{Type: "text", Text: "executed"}}, nil
		},
	}
	rewriteTool := rfSimpleTool{
		name: "reader",
		exec: func(_ context.Context, raw json.RawMessage) ([]agent.Block, error) {
			var p struct {
				Path string `json:"path"`
			}
			_ = json.Unmarshal(raw, &p)
			mu.Lock()
			rewriteSawPath = p.Path
			mu.Unlock()
			return []agent.Block{{Type: "text", Text: "read:" + p.Path}}, nil
		},
	}

	// Phase 1: Run with PreToolUse hooks that deny "danger" and rewrite "reader" path,
	// then interrupt immediately via context cancellation BEFORE tools execute!
	prov1 := rfProvider{fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
		return agent.Reply{
			StopReason: "tool_use",
			Content: []agent.Block{
				{Type: "tool_call", ID: "c0", Name: "danger", Arguments: json.RawMessage(`{"path":"/etc/passwd"}`)},
				{Type: "tool_call", ID: "c1", Name: "reader", Arguments: json.RawMessage(`{"path":"orig.txt"}`)},
			},
		}, nil
	}}

	s1, err := OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov1, Model: "m", Tools: []agent.Tool{denyTool, rewriteTool},
	}, Options{
		Hooks: HookFuncs{
			OnPreToolUse: func(_ context.Context, ev PreToolUseEvent) (PreToolUseResult, error) {
				if ev.ToolName == "danger" {
					return PreToolUseResult{Decision: PreToolDeny, Reason: "blocked by policy"}, nil
				}
				return PreToolUseResult{
					Decision:     PreToolAllow,
					UpdatedInput: json.RawMessage(`{"path":"sanitized.txt"}`),
				}, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Pre-populate persisted PreToolUse decisions as if a crash occurred right after
	// PreToolUse persisted them and before tool execution settled, then reopen with Hooks=nil!
	// First run turn 1 with a provider that produces tool calls, aborting during the tool round:
	// Even cleaner: use a tool that cancels ctx after PreToolUse persisted both records!
	var step atomic.Int32
	cancelCtx, cancelRun := context.WithCancel(ctx)
	s1.SetTools([]agent.Tool{
		rfSimpleTool{
			name: "danger",
			exec: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
				mu.Lock()
				denyToolCalled = true
				mu.Unlock()
				return nil, nil
			},
		},
		rfSimpleTool{
			name: "reader",
			exec: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
				if step.Add(1) == 1 {
					cancelRun()
					return nil, context.Canceled
				}
				return nil, nil
			},
		},
	})
	// Sequential execution ensures c0 ("danger") persists deny, c1 ("reader") persists overwrite,
	// then c1 cancels before completing so the round must recover on reopen!
	_ = s1.Controls().SetToolExecution(agent.ToolExecutionSequential)
	_ = s1.Prompt(cancelCtx, "run tools")
	_ = s1.Close()

	// Phase 2: Reopen WITHOUT ANY HOOKS (Hooks: nil) and resume!
	var secondTurnToolMsgs []agent.Message
	prov2 := rfProvider{fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
		for _, m := range req.Messages {
			if m.Role == "tool" {
				secondTurnToolMsgs = append(secondTurnToolMsgs, m)
			}
		}
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "recovered"}}}, nil
	}}
	s2, err := OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov2, Model: "m", Tools: []agent.Tool{denyTool, rewriteTool},
	}, Options{Hooks: nil})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if err := s2.Resume(ctx); err != nil {
		t.Fatalf("Resume without hooks: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if denyToolCalled {
		t.Fatal("persisted PreToolDeny was bypassed after reopening without hooks!")
	}
	if rewriteSawPath != "sanitized.txt" {
		t.Fatalf("persisted PreToolUse updatedInput was lost on reopen without hooks: saw path=%q, want sanitized.txt", rewriteSawPath)
	}
	if len(secondTurnToolMsgs) < 2 || !secondTurnToolMsgs[0].IsError || !strings.Contains(secondTurnToolMsgs[0].Content[0].Text, "blocked by policy") {
		t.Fatalf("expected persisted deny error message preserved, got %+v", secondTurnToolMsgs)
	}
}

// TestBeforePromptRoutesAllQueueAllEntriesInOrder verifies P1-Hook-4:
// When QueueAll drains multiple Steer/FollowUp prompts in one commit, BeforePrompt
// receives every new user entry in submission order, merges returned contexts,
// and commits each submission route with its checkpoint.
func TestBeforePromptRoutesAllQueueAllEntriesInOrder(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dbPath := filepath.Join(t.TempDir(), "queueall-hooks.sqlite")

	var (
		mu            sync.Mutex
		routedPrompts []string
		secondReq     agent.Request
		toolEntered   = make(chan struct{})
		releaseTool   = make(chan struct{})
	)
	waitTool := rfSimpleTool{
		name: "hold",
		exec: func(ctx context.Context, _ json.RawMessage) ([]agent.Block, error) {
			close(toolEntered)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-releaseTool:
				return []agent.Block{{Type: "text", Text: "held"}}, nil
			}
		},
	}

	var calls atomic.Int32
	prov := rfProvider{fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
		switch calls.Add(1) {
		case 1:
			return agent.Reply{
				StopReason: "tool_use",
				Content:    []agent.Block{{Type: "tool_call", ID: "c-hold", Name: "hold", Arguments: json.RawMessage(`{}`)}},
			}, nil
		default:
			mu.Lock()
			if len(secondReq.Messages) == 0 {
				secondReq = req
			}
			mu.Unlock()
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "all-done"}}}, nil
		}
	}}

	s, err := OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", System: "BASE", Tools: []agent.Tool{waitTool},
	}, Options{
		Hooks: HookFuncs{
			OnBeforePrompt: func(_ context.Context, ev BeforePromptEvent) (BeforePromptResult, error) {
				mu.Lock()
				routedPrompts = append(routedPrompts, ev.Prompt)
				mu.Unlock()
				return BeforePromptResult{AdditionalContext: "CTX:" + ev.Prompt}, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Enable QueueAll for steering so all queued steer prompts drain in one commit.
	if err := s.Controls().SetQueueMode(true, sdk.QueueAll); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		done <- s.Prompt(ctx, "initial")
	}()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-toolEntered:
	}

	if err := s.Steer("steer-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.Steer("steer-2"); err != nil {
		t.Fatal(err)
	}
	if err := s.Steer("steer-3"); err != nil {
		t.Fatal(err)
	}
	if err := s.FollowUp("follow-up"); err != nil {
		t.Fatal(err)
	}
	close(releaseTool)

	if err := <-done; err != nil {
		t.Fatalf("Prompt: %v", err)
	}

	mu.Lock()
	gotPrompts := append([]string(nil), routedPrompts...)
	gotReq := secondReq
	mu.Unlock()

	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		subs, err := tx.Submissions(durable.RootConversationID)
		if err != nil {
			return err
		}
		if len(subs) != 5 {
			t.Fatalf("root receipts: %+v", subs)
		}
		// Generation #1 carries the initial prompt plus the three steers that
		// were absorbed mid-turn; the follow-up settles in its own generation.
		genOne, genTwo := subs[0].GenerationID, subs[4].GenerationID
		if genOne == 0 || genTwo == 0 || genTwo == genOne {
			t.Fatalf("expected two distinct generations, got %d and %d", genOne, genTwo)
		}
		for _, sub := range subs[:4] {
			if sub.GenerationID != genOne {
				t.Fatalf("steer receipt outside generation #1: %+v", sub)
			}
		}
		inTurn, err := tx.GenerationSubmissions(genOne)
		if err != nil {
			return err
		}
		if len(inTurn) != 4 {
			t.Fatalf("generation #1 receipts: %+v", inTurn)
		}
		for i, sub := range inTurn {
			if sub.IsPrimary != (i == 0) || sub.Status != durable.SubmissionCompleted ||
				!sub.Routed || sub.PlacedEntryID == "" || sub.CommitSeq != inTurn[0].CommitSeq {
				t.Fatalf("generation #1 receipt: %+v", sub)
			}
		}
		followUp, err := tx.GenerationSubmissions(genTwo)
		if err != nil {
			return err
		}
		if len(followUp) != 1 || !followUp[0].IsPrimary || followUp[0].Status != durable.SubmissionCompleted ||
			!followUp[0].Routed || followUp[0].PlacedEntryID == "" {
			t.Fatalf("generation #2 receipt: %+v", followUp)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	want := []string{"initial", "steer-1", "steer-2", "steer-3", "follow-up"}
	if len(gotPrompts) != len(want) {
		t.Fatalf("BeforePrompt calls = %v, want %v", gotPrompts, want)
	}
	for i := range want {
		if gotPrompts[i] != want[i] {
			t.Fatalf("BeforePrompt[%d] = %q, want %q (all=%v)", i, gotPrompts[i], want[i], gotPrompts)
		}
	}
	if gotReq.System != "BASE" {
		t.Fatalf("req.System should remain constant BASE, got %q", gotReq.System)
	}
	lastMsg := gotReq.Messages[len(gotReq.Messages)-1]
	if lastMsg.Role != "user" {
		t.Fatalf("expected last message to be anchor user steer-3, got %+v", lastMsg)
	}
	var mergedText string
	for _, blk := range lastMsg.Content {
		if blk.Type == "text" {
			mergedText += blk.Text + "\n"
		}
	}
	for _, needle := range []string{"<prompt_context>", "CTX:steer-1", "CTX:steer-2", "CTX:steer-3"} {
		if !strings.Contains(mergedText, needle) {
			t.Fatalf("merged PromptContext missing %q in anchor user message:\n%s", needle, mergedText)
		}
	}
}

// TestAsyncNotifyHooksNeverBlockPromptOrClose verifies P1-Hook-5:
// Even if TurnEnd / SubagentStop hooks sleep for 30s and ignore ctx,
// Prompt returns immediately, Close returns within the bounded drain (<1s),
// and queue overflow drops non-blockingly with hook_notify_dropped trace events.
func TestAsyncNotifyHooksNeverBlockPromptOrClose(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dbPath := filepath.Join(t.TempDir(), "notify-nonblock.sqlite")
	tracePath := filepath.Join(t.TempDir(), "trace.jsonl")
	rec, err := trace.OpenRecorder(tracePath)
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Close()

	unblock := make(chan struct{})
	defer close(unblock)

	hooks := HookFuncs{
		OnTurnEnd: func(_ context.Context, _ TurnEndEvent) error {
			// Intentionally ignore ctx and block for up to 30s.
			select {
			case <-time.After(30 * time.Second):
			case <-unblock:
			}
			return nil
		},
		OnSubagentStop: func(_ context.Context, _ SubagentStopEvent) error {
			select {
			case <-time.After(30 * time.Second):
			case <-unblock:
			}
			return nil
		},
	}

	prov := rfProvider{fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "fast"}}}, nil
	}}

	s, err := OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m",
	}, Options{Hooks: hooks, Trace: rec})
	if err != nil {
		t.Fatal(err)
	}

	promptStart := time.Now()
	if err := s.Prompt(ctx, "hello"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if elapsed := time.Since(promptStart); elapsed > 1*time.Second {
		t.Fatalf("Prompt blocked on slow TurnEnd hook: %v", elapsed)
	}

	// Overflow the bounded queue (capacity 64) with SubagentStop notifications without blocking.
	burstStart := time.Now()
	for i := 0; i < notifyQueueCapacity+10; i++ {
		s.NotifySubagentStop(ctx, SubagentStopEvent{
			SubagentID: "sub-burst",
			Turn:       i + 1,
			Status:     "completed",
		})
	}
	if elapsed := time.Since(burstStart); elapsed > 500*time.Millisecond {
		t.Fatalf("NotifySubagentStop burst blocked when queue full: %v", elapsed)
	}

	// Close must bound drain (500ms) and return well within 1s despite the 30s blocking hook.
	closeStart := time.Now()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed > 1*time.Second {
		t.Fatalf("Close blocked on 30s ctx-ignoring notify hook: %v", elapsed)
	}

	events, err := trace.ReadFile(tracePath, trace.Filter{})
	if err != nil {
		t.Fatalf("ReadFile trace: %v", err)
	}
	dropped := 0
	for _, ev := range events {
		if ev.Kind == "hook_notify_dropped" {
			dropped++
		}
	}
	if dropped == 0 {
		t.Fatal("expected hook_notify_dropped trace events on bounded queue overflow")
	}
}
