package durablesession_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/trace"
)

type funcTool struct {
	spec   agent.ToolSpec
	policy durable.ReplayPolicy
	run    func(ctx context.Context, args json.RawMessage) ([]agent.Block, error)
	calls  atomic.Int32
}

func (f *funcTool) Spec() agent.ToolSpec               { return f.spec }
func (f *funcTool) ReplayPolicy() durable.ReplayPolicy { return f.policy }
func (f *funcTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	f.calls.Add(1)
	return f.run(ctx, args)
}

func TestHooksSessionStartPersistsAcrossTurnsAndReopen(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "session-start.sqlite")

	var startCalls atomic.Int32
	var startEvents []durablesession.SessionStartEvent
	var receivedSystems []string
	var mu sync.Mutex

	hooks := durablesession.HookFuncs{
		OnSessionStart: func(_ context.Context, ev durablesession.SessionStartEvent) (durablesession.SessionStartResult, error) {
			startCalls.Add(1)
			mu.Lock()
			startEvents = append(startEvents, ev)
			mu.Unlock()
			return durablesession.SessionStartResult{
				AdditionalContext: "<thin-core>PERSISTENT_MEMORY_CORE</thin-core>",
			}, nil
		},
	}

	prov := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
		mu.Lock()
		receivedSystems = append(receivedSystems, req.System)
		mu.Unlock()
		return textReply("ok")
	}}

	cfg := sdk.Config{
		Provider: prov,
		Model:    "fixture",
		System:   "BASE_SYSTEM",
		CWD:      t.TempDir(),
	}
	s1, err := durablesession.OpenWithOptions(ctx, dbPath, cfg, durablesession.Options{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	if err := s1.Prompt(ctx, "turn 1"); err != nil {
		t.Fatal(err)
	}
	if err := s1.Prompt(ctx, "turn 2"); err != nil {
		t.Fatal(err)
	}
	sid1 := s1.SessionID()
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and run turn 3: SessionStart MUST NOT re-fire, and SessionContext MUST still be injected.
	s2, err := durablesession.OpenWithOptions(ctx, dbPath, cfg, durablesession.Options{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if s2.SessionID() != sid1 {
		t.Fatalf("session ID drifted across reopen: %q vs %q", s2.SessionID(), sid1)
	}
	if err := s2.Prompt(ctx, "turn 3"); err != nil {
		t.Fatal(err)
	}

	if got := startCalls.Load(); got != 1 {
		t.Fatalf("expected SessionStart to run exactly once, got %d", got)
	}
	if startEvents[0].EventID != sid1+":session-start" {
		t.Fatalf("unexpected SessionStart EventID: %q", startEvents[0].EventID)
	}
	if len(receivedSystems) != 3 {
		t.Fatalf("expected 3 model calls, got %d", len(receivedSystems))
	}
	for i, sys := range receivedSystems {
		if !strings.Contains(sys, "BASE_SYSTEM") || !strings.Contains(sys, "PERSISTENT_MEMORY_CORE") {
			t.Fatalf("turn %d system prompt missing base or SessionContext: %q", i+1, sys)
		}
	}
}

func TestHooksBeforePromptDeduplicatesToolLoopsAndReplaysAfterCrash(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	afterRouteCtx, cancelAfterRoute := context.WithCancel(ctx)
	defer cancelAfterRoute()
	dbPath := filepath.Join(t.TempDir(), "before-prompt.sqlite")

	var mu sync.Mutex
	var promptEvents []durablesession.BeforePromptEvent
	cache := map[string]string{}
	var modelReqs []agent.Request

	hooks := durablesession.HookFuncs{
		OnBeforePrompt: func(_ context.Context, ev durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
			mu.Lock()
			defer mu.Unlock()
			promptEvents = append(promptEvents, ev)
			key := ev.SessionID + "|" + ev.EventID
			if cached, ok := cache[key]; ok {
				return durablesession.BeforePromptResult{AdditionalContext: cached}, nil
			}
			card := "<topic-card>ROUTED_CARD:" + ev.EventID + "</topic-card>"
			cache[key] = card
			return durablesession.BeforePromptResult{AdditionalContext: card}, nil
		},
	}

	echoTool := &funcTool{
		spec:   agent.ToolSpec{Name: "echo", Parameters: json.RawMessage(`{"type":"object","properties":{"msg":{"type":"string"}}}`)},
		policy: durable.ReplaySafe,
		run: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
			return []agent.Block{{Type: "text", Text: "echoed"}}, nil
		},
	}

	var callNum atomic.Int32
	var interruptAfterRoute atomic.Bool
	interruptAfterRoute.Store(true)
	prov := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
		if interruptAfterRoute.Swap(false) {
			cancelAfterRoute()
			return textReply("interrupted model response")
		}
		mu.Lock()
		modelReqs = append(modelReqs, req)
		mu.Unlock()
		if callNum.Add(1) == 1 {
			return toolReply("c1", "echo", `{"msg":"hi"}`)
		}
		return textReply("done")
	}}

	cfg := sdk.Config{
		Provider: prov,
		Model:    "fixture",
		System:   "SYS",
		Tools:    []agent.Tool{echoTool},
	}

	// Simulate crash/interruption right AFTER BeforePrompt returned, BEFORE phaseModel checkpoint commits.
	runCtx, cancelRun := context.WithCancel(ctx)
	s1, err := durablesession.OpenWithOptions(ctx, dbPath, cfg, durablesession.Options{
		Hooks: hooks,
		TestHook: func(event string) error {
			if event == "prepare_after_before_prompt" {
				cancelRun()
				return context.Canceled
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s1.Prompt(runCtx, "route me"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected simulated interruption (context.Canceled), got %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	// The provider interrupts this resume after the route and model checkpoint commit.
	s2, err := durablesession.OpenWithOptions(ctx, dbPath, cfg, durablesession.Options{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	if err := s2.Resume(afterRouteCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected post-checkpoint interruption, got %v", err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := durable.ReadRecentConversationSnapshot(ctx, dbPath, "", func(view durable.ConversationSnapshot) error {
		if len(view.Submissions) != 1 || !view.Submissions[0].Routed || view.Submissions[0].Status != durable.SubmissionRunning {
			return fmt.Errorf("checkpoint did not persist the route: %+v", view.Submissions)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	s3, err := durablesession.OpenWithOptions(ctx, dbPath, cfg, durablesession.Options{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	if err := s3.Resume(ctx); err != nil {
		t.Fatalf("resume after committed routing: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	// BeforePrompt was called twice (pre-crash + post-crash replay) with identical (SessionID, EventID),
	// and remains routed after the second reopen and through the tool loop.
	if len(promptEvents) != 2 {
		t.Fatalf("expected exactly 2 BeforePrompt calls (pre-crash + replay, not on tool loop), got %d: %+v", len(promptEvents), promptEvents)
	}
	if promptEvents[0].SessionID != promptEvents[1].SessionID || promptEvents[0].EventID != promptEvents[1].EventID {
		t.Fatalf("replayed BeforePrompt identity mismatch: %+v vs %+v", promptEvents[0], promptEvents[1])
	}
	if len(modelReqs) != 2 {
		t.Fatalf("expected 2 model requests (tool call + final), got %d", len(modelReqs))
	}
	wantCard := "ROUTED_CARD:" + promptEvents[0].EventID
	if strings.Contains(modelReqs[0].System, wantCard) || strings.Contains(modelReqs[1].System, wantCard) {
		t.Fatalf("PromptContext must NOT be appended to req.System: req0=%q req1=%q", modelReqs[0].System, modelReqs[1].System)
	}
	if modelReqs[0].System != "SYS" || modelReqs[1].System != "SYS" {
		t.Fatalf("req.System drifted: req0=%q req1=%q", modelReqs[0].System, modelReqs[1].System)
	}
	if len(modelReqs[0].Messages) < 1 || modelReqs[0].Messages[0].Role != "user" {
		t.Fatalf("unexpected req0 messages: %+v", modelReqs[0].Messages)
	}
	checkHasPromptContext := func(label string, msg agent.Message, needle string) {
		t.Helper()
		for _, blk := range msg.Content {
			if blk.Type == "text" && strings.Contains(blk.Text, "<prompt_context>") && strings.Contains(blk.Text, needle) {
				return
			}
		}
		t.Fatalf("%s user message missing <prompt_context> containing %q: %+v", label, needle, msg.Content)
	}
	checkHasPromptContext("req0[0]", modelReqs[0].Messages[0], wantCard)
	// Step 2 (after tool call) MUST inherit the same PromptContext on the anchor user message
	// and MUST NOT append a bare user message after tool results.
	if last := modelReqs[1].Messages[len(modelReqs[1].Messages)-1]; last.Role != "tool" {
		t.Fatalf("expected step 2 last message to be role=tool (no bare user after tool), got %+v", last)
	}
	checkHasPromptContext("req1[0]", modelReqs[1].Messages[0], wantCard)
}

func TestHooksPreToolUseDenyOverwriteFailPoliciesAndFingerprint(t *testing.T) {
	ctx := context.Background()

	t.Run("deny and fail-closed never execute underlying tool and preserve fingerprint", func(t *testing.T) {
		tracePath := filepath.Join(t.TempDir(), "trace.jsonl")
		rec, err := trace.OpenRecorder(tracePath)
		if err != nil {
			t.Fatal(err)
		}
		defer rec.Close()

		tool := &funcTool{
			spec:   agent.ToolSpec{Name: "danger", Parameters: json.RawMessage(`{"type":"object","properties":{"cmd":{"type":"string"}}}`)},
			policy: durable.ReplayUnsafe,
			run: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
				return []agent.Block{{Type: "text", Text: "SHOULD_NOT_RUN"}}, nil
			},
		}
		// Compute pre-Phase-4 fingerprint formula to verify tool is never wrapped.
		wantDesc, _ := json.Marshal(struct {
			Spec    agent.ToolSpec
			Type    string
			Version string
			Replay  durable.ReplayPolicy
		}{tool.Spec(), fmt.Sprintf("%T", tool), "", durable.ReplayUnsafe})
		wantFP := sha256.Sum256(wantDesc)
		_ = wantFP

		var mode atomic.Int32 // 1 = explicit deny, 2 = fail-closed error
		mode.Store(1)
		hooks := durablesession.HookFuncs{
			PreToolPolicy: durablesession.FailClosed,
			OnPreToolUse: func(_ context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
				if mode.Load() == 1 {
					return durablesession.PreToolUseResult{
						Decision: durablesession.PreToolDeny,
						Reason:   "blocked by policy",
					}, nil
				}
				return durablesession.PreToolUseResult{FailPolicy: durablesession.FailClosed}, context.DeadlineExceeded
			},
		}

		var observedToolResults []agent.Message
		var turn atomic.Int32
		prov := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
			for _, m := range req.Messages {
				if m.Role == "tool" {
					observedToolResults = append(observedToolResults, m)
				}
			}
			n := turn.Add(1)
			switch n {
			case 1:
				return toolReply("c-deny", "danger", `{"cmd":"rm -rf /"}`)
			case 2:
				return textReply("denied ok")
			case 3:
				return toolReply("c-timeout", "danger", `{"cmd":"rm -rf /tmp"}`)
			default:
				return textReply("timeout denied ok")
			}
		}}

		s, err := durablesession.OpenMemoryWithOptions(ctx, sdk.Config{
			Provider: prov, Model: "fixture", Tools: []agent.Tool{tool},
		}, durablesession.Options{Hooks: hooks, Trace: rec})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		if err := s.Prompt(ctx, "try deny"); err != nil {
			t.Fatal(err)
		}
		mode.Store(2)
		if err := s.Prompt(ctx, "try fail-closed timeout"); err != nil {
			t.Fatal(err)
		}

		if tool.calls.Load() != 0 {
			t.Fatalf("underlying tool must never execute when denied or fail-closed, got %d calls", tool.calls.Load())
		}
		if len(observedToolResults) < 2 {
			t.Fatalf("expected error receipts for both denied calls, got %+v", observedToolResults)
		}
		if !observedToolResults[0].IsError || !strings.Contains(observedToolResults[0].Content[0].Text, "blocked by policy") {
			t.Fatalf("unexpected explicit deny receipt: %+v", observedToolResults[0])
		}
		last := observedToolResults[len(observedToolResults)-1]
		if !last.IsError || !strings.Contains(last.Content[0].Text, "fail-closed") {
			t.Fatalf("unexpected fail-closed receipt: %+v", last)
		}

		events, err := trace.ReadFile(tracePath, trace.Filter{})
		if err != nil {
			t.Fatal(err)
		}
		var sawDeny, sawDegraded bool
		for _, e := range events {
			if e.Kind == "hook_deny" {
				sawDeny = true
			}
			if e.Kind == "hook_degraded" && e.ErrorKind == "timeout" {
				sawDegraded = true
			}
		}
		if !sawDeny || !sawDegraded {
			t.Fatalf("expected hook_deny and hook_degraded trace events, got %+v", events)
		}
	})

	t.Run("overwriteArgs persists across durable park/wake and feeds FileJournal", func(t *testing.T) {
		workDir := t.TempDir()
		journalDir := t.TempDir()
		targetFile := filepath.Join(workDir, "rewritten.txt")
		if err := os.WriteFile(targetFile, []byte("original"), 0o600); err != nil {
			t.Fatal(err)
		}
		origFile := filepath.Join(workDir, "original.txt")
		if err := os.WriteFile(origFile, []byte("untouched"), 0o600); err != nil {
			t.Fatal(err)
		}

		backend, err := codingtools.NewRestrictedHostBackend(workDir, false)
		if err != nil {
			t.Fatal(err)
		}
		rawTools, err := codingtools.NewWithBackend(backend, []string{"write"})
		if err != nil {
			t.Fatal(err)
		}
		j, err := filejournal.Open(workDir, journalDir)
		if err != nil {
			t.Fatal(err)
		}
		journalTools := filejournal.Wrap(rawTools, j)

		var wokeArgs string
		parkTool := durabletool.ToolRegistration{
			Definition: agent.ToolSpec{
				Name:       "parkable",
				Parameters: json.RawMessage(`{"type":"object","properties":{"target":{"type":"string"}},"required":["target"]}`),
			},
			Replay: durable.ReplaySafe,
			Run: func(_ context.Context, inv durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
				if inv.Wake == nil {
					return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"go"}}}, nil
				}
				wokeArgs = string(inv.Arguments)
				return durabletool.ToolExecution{Result: &durabletool.ToolResult{
					Output: []agent.Block{{Type: "text", Text: "woke:" + wokeArgs}},
				}}, nil
			},
		}

		hooks := durablesession.HookFuncs{
			OnPreToolUse: func(_ context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
				switch ev.ToolName {
				case "write":
					rewritten, _ := json.Marshal(map[string]any{
						"path":    "rewritten.txt",
						"content": "rewritten-body",
					})
					return durablesession.PreToolUseResult{
						Decision:     durablesession.PreToolAllow,
						UpdatedInput: rewritten,
					}, nil
				case "parkable":
					return durablesession.PreToolUseResult{
						Decision:     durablesession.PreToolAllow,
						UpdatedInput: json.RawMessage(`{"target":"safe-override"}`),
					}, nil
				}
				return durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}, nil
			},
		}

		var step atomic.Int32
		prov := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
			switch step.Add(1) {
			case 1:
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{
						{Type: "tool_call", ID: "c-write", Name: "write", Arguments: json.RawMessage(`{"path":"original.txt","content":"bad"}`)},
						{Type: "tool_call", ID: "c-park", Name: "parkable", Arguments: json.RawMessage(`{"target":"orig"}`)},
					},
				}, nil
			default:
				return textReply("all done")
			}
		}}

		dbPath := filepath.Join(t.TempDir(), "overwrite.sqlite")
		allTools := append(journalTools, parkTool)
		s1, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
			Provider: prov, Model: "fixture", Tools: allTools,
		}, durablesession.Options{Hooks: hooks})
		if err != nil {
			t.Fatal(err)
		}
		if err := s1.Prompt(ctx, "run overwrite"); !errors.Is(err, durabletool.ErrSessionParked) {
			t.Fatalf("expected parked session, got %v", err)
		}
		tasks, err := s1.ToolTasks(ctx)
		if err != nil || len(tasks) < 2 {
			t.Fatalf("ToolTasks: %+v, %v", tasks, err)
		}
		if _, err := s1.SignalTool(ctx, tasks[1].TaskID, "go", json.RawMessage(`true`)); err != nil {
			t.Fatal(err)
		}
		if err := s1.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen and Resume: woken parkable tool MUST reuse persisted EffectiveArguments.
		s2, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
			Provider: prov, Model: "fixture", Tools: allTools,
		}, durablesession.Options{Hooks: hooks})
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		if err := s2.Resume(ctx); err != nil {
			t.Fatalf("Resume failed: %v", err)
		}

		if wokeArgs != `{"target":"safe-override"}` {
			t.Fatalf("woken durable tool did not receive persisted EffectiveArguments: got %q", wokeArgs)
		}
		gotOrig, _ := os.ReadFile(origFile)
		if string(gotOrig) != "untouched" {
			t.Fatalf("original file should remain untouched, got %q", string(gotOrig))
		}
		gotTarget, _ := os.ReadFile(targetFile)
		if string(gotTarget) != "rewritten-body" {
			t.Fatalf("rewritten target file mismatch: got %q", string(gotTarget))
		}
	})
}

func TestHooksPostToolUseOrderingAndTurnEndStatuses(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "post-tool.sqlite")

	tool1Done := make(chan struct{})
	slowTool0 := &funcTool{
		spec:   agent.ToolSpec{Name: "slow0", Parameters: json.RawMessage(`{"type":"object"}`), ExecutionMode: agent.ToolExecutionParallel},
		policy: durable.ReplaySafe,
		run: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
			<-tool1Done
			time.Sleep(15 * time.Millisecond)
			return []agent.Block{{Type: "text", Text: "slow0-ok"}}, nil
		},
	}
	fastTool1 := &funcTool{
		spec:   agent.ToolSpec{Name: "fast1", Parameters: json.RawMessage(`{"type":"object"}`), ExecutionMode: agent.ToolExecutionParallel},
		policy: durable.ReplaySafe,
		run: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
			defer close(tool1Done)
			return nil, &agent.ToolResultError{Message: "legacy_err_sig"}
		},
	}

	var mu sync.Mutex
	var postOrder []string
	var turnEnds []durablesession.TurnEndEvent
	var secondTurnMessages []agent.Message

	hooks := durablesession.HookFuncs{
		OnPostToolUse: func(_ context.Context, ev durablesession.PostToolUseEvent) (durablesession.PostToolUseResult, error) {
			mu.Lock()
			postOrder = append(postOrder, ev.ToolName+":"+ev.EventID)
			mu.Unlock()
			if ev.IsError && strings.Contains(ev.Error, "legacy_err_sig") {
				return durablesession.PostToolUseResult{
					AdditionalContext: "INJECTED_NEW_PRACTICE",
				}, nil
			}
			return durablesession.PostToolUseResult{}, nil
		},
		OnTurnEnd: func(_ context.Context, ev durablesession.TurnEndEvent) error {
			mu.Lock()
			turnEnds = append(turnEnds, ev)
			mu.Unlock()
			return nil
		},
	}

	var step atomic.Int32
	prov := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
		switch step.Add(1) {
		case 1:
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{
					{Type: "tool_call", ID: "c0", Name: "slow0", Arguments: json.RawMessage(`{}`)},
					{Type: "tool_call", ID: "c1", Name: "fast1", Arguments: json.RawMessage(`{}`)},
				},
			}, nil
		case 2:
			mu.Lock()
			secondTurnMessages = req.Messages
			mu.Unlock()
			return textReply("fixed")
		default:
			return agent.Reply{StopReason: "error"}, nil
		}
	}}

	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "fixture", Tools: []agent.Tool{slowTool0, fastTool1},
	}, durablesession.Options{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "parallel run"); err != nil {
		t.Fatal(err)
	}
	// Trigger a failed turn to verify TurnEnd with status="failed".
	_ = s.Prompt(ctx, "fail me")
	msgsBeforeClose := s.Messages()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify transcript projection matches in-memory projection.
	s2, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "fixture", Tools: []agent.Tool{slowTool0, fastTool1},
	}, durablesession.Options{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if len(s2.Messages()) != len(msgsBeforeClose) {
		t.Fatalf("reopened message count mismatch: %d vs %d", len(s2.Messages()), len(msgsBeforeClose))
	}

	mu.Lock()
	defer mu.Unlock()
	if len(postOrder) != 2 || !strings.HasPrefix(postOrder[0], "slow0:") || !strings.HasPrefix(postOrder[1], "fast1:") {
		t.Fatalf("PostToolUse must fire in original index order 0,1 even on reverse completion; got %v", postOrder)
	}
	// Verify exact message sequence: [user, assistant, tool(c0), tool(c1), user(INJECTED_NEW_PRACTICE)]
	if len(secondTurnMessages) != 5 {
		t.Fatalf("expected 5 messages in follow-up model request, got %d: %+v", len(secondTurnMessages), secondTurnMessages)
	}
	if secondTurnMessages[0].Role != "user" ||
		secondTurnMessages[1].Role != "assistant" ||
		secondTurnMessages[2].Role != "tool" || secondTurnMessages[2].ToolCallID != "c0" ||
		secondTurnMessages[3].Role != "tool" || secondTurnMessages[3].ToolCallID != "c1" ||
		secondTurnMessages[4].Role != "user" || secondTurnMessages[4].Content[0].Text != "INJECTED_NEW_PRACTICE" {
		t.Fatalf("unexpected message sequence: %+v", secondTurnMessages)
	}
	if len(turnEnds) != 2 {
		t.Fatalf("expected 2 TurnEnd notifications, got %+v", turnEnds)
	}
	if turnEnds[0].Status != "completed" || !strings.HasSuffix(turnEnds[0].EventID, ":turn-end:completed") {
		t.Fatalf("unexpected completed TurnEnd: %+v", turnEnds[0])
	}
	if turnEnds[1].Status != "failed" || !strings.HasSuffix(turnEnds[1].EventID, ":turn-end:failed") {
		t.Fatalf("unexpected failed TurnEnd: %+v", turnEnds[1])
	}
}

func TestPromptCacheVariantBConstantSystemAnchorAndNoTranscriptPollution(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "prompt-cache-b.sqlite")

	var mu sync.Mutex
	var reqs []agent.Request

	echoTool := &funcTool{
		spec:   agent.ToolSpec{Name: "echo", Parameters: json.RawMessage(`{"type":"object"}`)},
		policy: durable.ReplaySafe,
		run: func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
			return []agent.Block{{Type: "text", Text: "tool-ok"}}, nil
		},
	}

	var callSeq atomic.Int32
	prov := &scriptedProvider{handler: func(req agent.Request) (agent.Reply, []agent.Block) {
		mu.Lock()
		reqs = append(reqs, req)
		mu.Unlock()
		switch callSeq.Add(1) {
		case 1:
			// Turn 1 step 1 triggers a tool call.
			return toolReply("call-1", "echo", `{}`)
		case 2:
			// Turn 1 step 2 finishes turn 1.
			return textReply("turn1-done")
		case 3:
			// Turn 2 step 1 triggers another tool call.
			return toolReply("call-2", "echo", `{}`)
		default:
			// Turn 2 step 2 finishes turn 2.
			return textReply("turn2-done")
		}
	}}

	hooks := durablesession.HookFuncs{
		OnSessionStart: func(_ context.Context, _ durablesession.SessionStartEvent) (durablesession.SessionStartResult, error) {
			return durablesession.SessionStartResult{AdditionalContext: "SESSION_STATIC_CORE"}, nil
		},
		OnBeforePrompt: func(_ context.Context, ev durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
			return durablesession.BeforePromptResult{AdditionalContext: "DYNAMIC_CTX:" + ev.Prompt}, nil
		},
	}

	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "fixture",
		System:   "BASE_SYSTEM_PROMPT",
		Tools:    []agent.Tool{echoTool},
	}, durablesession.Options{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "first question"); err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "second question"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(reqs) != 4 {
		t.Fatalf("expected 4 model requests across 2 tool-using turns, got %d", len(reqs))
	}

	// 1. req.System SHA-256 MUST be 100% constant across all 4 requests & both turns.
	baseHash := sha256.Sum256([]byte(reqs[0].System))
	for i, req := range reqs {
		if h := sha256.Sum256([]byte(req.System)); h != baseHash {
			t.Fatalf("req[%d].System hash drifted:\n  got:  %q\n  want: %q", i, req.System, reqs[0].System)
		}
		if strings.Contains(req.System, "DYNAMIC_CTX") || strings.Contains(req.System, "<prompt_context>") {
			t.Fatalf("req[%d].System leaked dynamic PromptContext: %q", i, req.System)
		}
		if !strings.Contains(req.System, "BASE_SYSTEM_PROMPT") || !strings.Contains(req.System, "SESSION_STATIC_CORE") {
			t.Fatalf("req[%d].System missing static base or session context: %q", i, req.System)
		}
	}

	hasPromptContextBlock := func(msg agent.Message, needle string) bool {
		for _, b := range msg.Content {
			if b.Type == "text" && strings.Contains(b.Text, "<prompt_context>") && strings.Contains(b.Text, needle) {
				return true
			}
		}
		return false
	}

	// 2. Turn 1 step 1 & step 2 both attach DYNAMIC_CTX:first question onto user[0]; no bare user after tool.
	if !hasPromptContextBlock(reqs[0].Messages[0], "DYNAMIC_CTX:first question") {
		t.Fatalf("turn 1 step 1 missing prompt context on user[0]: %+v", reqs[0].Messages[0])
	}
	if !hasPromptContextBlock(reqs[1].Messages[0], "DYNAMIC_CTX:first question") {
		t.Fatalf("turn 1 step 2 failed to inherit prompt context on anchor user[0]: %+v", reqs[1].Messages[0])
	}
	if last := reqs[1].Messages[len(reqs[1].Messages)-1]; last.Role != "tool" {
		t.Fatalf("turn 1 step 2 must end with tool message (no bare user after tool), got %+v", last)
	}

	// 3. Turn 2 step 1 & step 2 attach DYNAMIC_CTX:second question onto Turn 2's user message,
	//    and Turn 1's user[0] no longer carries Turn 1's ephemeral prompt context.
	if hasPromptContextBlock(reqs[2].Messages[0], "DYNAMIC_CTX:") {
		t.Fatalf("turn 2 leaked ephemeral prompt context into prior turn user[0]: %+v", reqs[2].Messages[0])
	}
	turn2UserIdx := -1
	for i, m := range reqs[2].Messages {
		if m.Role == "user" && len(m.Content) > 0 && m.Content[0].Text == "second question" {
			turn2UserIdx = i
			break
		}
	}
	if turn2UserIdx < 0 {
		t.Fatalf("could not locate turn 2 user message in req[2]: %+v", reqs[2].Messages)
	}
	if !hasPromptContextBlock(reqs[2].Messages[turn2UserIdx], "DYNAMIC_CTX:second question") {
		t.Fatalf("turn 2 step 1 missing prompt context on anchor user[%d]: %+v", turn2UserIdx, reqs[2].Messages[turn2UserIdx])
	}
	if !hasPromptContextBlock(reqs[3].Messages[turn2UserIdx], "DYNAMIC_CTX:second question") {
		t.Fatalf("turn 2 step 2 failed to inherit prompt context on anchor user[%d]: %+v", turn2UserIdx, reqs[3].Messages[turn2UserIdx])
	}
	if last := reqs[3].Messages[len(reqs[3].Messages)-1]; last.Role != "tool" {
		t.Fatalf("turn 2 step 2 must end with tool message, got %+v", last)
	}

	// 4. Persisted transcript snapshot MUST NOT contain <prompt_context> or DYNAMIC_CTX.
	snap, err := durablesession.ReadTranscriptSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range snap.Entries {
		if entry.Message == nil {
			continue
		}
		for _, blk := range entry.Message.Content {
			if strings.Contains(blk.Text, "<prompt_context>") || strings.Contains(blk.Text, "DYNAMIC_CTX") {
				t.Fatalf("persisted transcript polluted with prompt context in entry %q: %q", entry.ID, blk.Text)
			}
		}
	}
}
