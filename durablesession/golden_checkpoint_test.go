package durablesession

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

func TestGoldenCheckpointBytes(t *testing.T) {
	fixedTime := time.Date(2026, 12, 4, 14, 0, 0, 0, time.UTC)
	retryTime := fixedTime.Add(5 * time.Second)
	var fp [sha256.Size]byte
	for i := range fp {
		fp[i] = byte(i + 1)
	}

	req := requestState{
		ToolExecution:     agent.ToolExecutionParallel,
		ID:                "req-1",
		Model:             "test-model",
		System:            "sys",
		PromptContext:     "ctx",
		ProviderVersion:   "pv1",
		ModelRouteVersion: "rv1",
		ProviderPinned:    true,
		PreflightDone:     true,
		OverflowRetried:   false,
		Tools: []declaredTool{
			{
				Spec: agent.ToolSpec{
					Name:        "read",
					Description: "read file",
					Parameters:  json.RawMessage(`{"type":"object"}`),
				},
				Replay:      durable.ReplaySafe,
				Fingerprint: fp,
			},
		},
	}

	cases := []struct {
		name  string
		value any
		want  string
	}{
		{
			name:  "phasePrepare_bool",
			value: true,
			want:  `true`,
		},
		{
			name:  "phaseModel_requestState",
			value: req,
			want:  `{"toolExecution":"parallel","id":"req-1","model":"test-model","system":"sys","promptContext":"ctx","tools":[{"spec":{"name":"read","description":"read file","parameters":{"type":"object"}},"replay":"safe","fingerprint":[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32]}],"providerVersion":"pv1","modelRouteVersion":"rv1","providerPinned":true,"preflightDone":true}`,
		},
		{
			name: "phaseTools_turnState_modern",
			value: turnState{
				Request:        req,
				AssistantIndex: 2,
				StopReason:     "tool_use",
				Usage:          agent.Usage{Input: 10, Output: 20},
				Calls: []agent.ModelToolCall{
					{Block: agent.Block{Type: "tool_call", ID: "c1", Name: "read", Arguments: json.RawMessage(`{"path":"a.txt"}`)}},
				},
				ToolMode:        agent.ToolExecutionParallel,
				NextTool:        0,
				ToolTasks:       []durable.TaskID{11},
				PostToolContext: []string{"note"},
			},
			want: `{"request":{"toolExecution":"parallel","id":"req-1","model":"test-model","system":"sys","promptContext":"ctx","tools":[{"spec":{"name":"read","description":"read file","parameters":{"type":"object"}},"replay":"safe","fingerprint":[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32]}],"providerVersion":"pv1","modelRouteVersion":"rv1","providerPinned":true,"preflightDone":true},"assistantId":2,"stopReason":"tool_use","usage":{"Input":10,"Output":20,"CacheRead":0,"CacheWrite":0},"calls":[{"block":{"type":"tool_call","id":"c1","name":"read","arguments":{"path":"a.txt"}}}],"toolMode":"parallel","toolTasks":[11],"postToolContext":["note"]}`,
		},
		{
			name: "phaseTools_turnState_legacy_nextTool",
			value: turnState{
				Request:        requestState{ID: "req-legacy", Model: "m1"},
				AssistantIndex: 2,
				StopReason:     "tool_use",
				Calls: []agent.ModelToolCall{
					{Block: agent.Block{Type: "tool_call", ID: "c0", Name: "step", Arguments: json.RawMessage(`{"n":0}`)}},
					{Block: agent.Block{Type: "tool_call", ID: "c1", Name: "step", Arguments: json.RawMessage(`{"n":1}`)}},
				},
				NextTool: 1,
			},
			want: `{"request":{"id":"req-legacy","model":"m1"},"assistantId":2,"stopReason":"tool_use","usage":{"Input":0,"Output":0,"CacheRead":0,"CacheWrite":0},"calls":[{"block":{"type":"tool_call","id":"c0","name":"step","arguments":{"n":0}}},{"block":{"type":"tool_call","id":"c1","name":"step","arguments":{"n":1}}}],"nextTool":1}`,
		},
		{
			name: "phaseDeferred_deferredModel",
			value: deferredModel{
				Request:    requestState{ID: "req-def", Model: "m-def"},
				Token:      "tok-42",
				PollAt:     fixedTime,
				RetryAt:    &retryTime,
				RetryCount: 1,
				RetryError: "transient",
			},
			want: `{"request":{"id":"req-def","model":"m-def"},"token":"tok-42","pollAt":"2026-12-04T14:00:00Z","retryAt":"2026-12-04T14:00:05Z","retryCount":1,"retryError":"transient"}`,
		},
		{
			name: "phaseCompaction_compactionWait",
			value: compactionWait{
				Request:       requestState{ID: "req-cmp", Model: "m-cmp", OverflowRetried: true},
				TaskID:        7,
				OverflowError: "context overflow",
			},
			want: `{"request":{"id":"req-cmp","model":"m-cmp","overflowRetried":true},"taskId":7,"overflowError":"context overflow"}`,
		},
		{
			name: "toolTask_toolCheckpoint",
			value: toolCheckpoint{
				IntentID:           "intent-1",
				Replay:             durable.ReplayContained,
				Park:               json.RawMessage(`{"cursor":2}`),
				Wake:               &durable.Wake{Reason: durable.WakeSignal, Signal: "sig-1"},
				EffectiveArguments: json.RawMessage(`{"path":"b.txt"}`),
				PreToolDecision:    PreToolAllow,
				PreToolReason:      "ok",
				PreToolOrigSummary: "orig",
			},
			want: `{"intentId":"intent-1","replay":"contained","park":{"cursor":2},"wake":{"reason":"signal","signal":"sig-1"},"effectiveArguments":{"path":"b.txt"},"preToolDecision":"allow","preToolReason":"ok","preToolOrigSummary":"orig"}`,
		},
		{
			name: "compaction_summaryRequest",
			value: summaryRequest{
				FirstKept: "entry-9",
				Attempt:   2,
				Until:     fixedTime,
				Failure:   "rate limited",
			},
			want: `{"firstKept":"entry-9","attempt":2,"until":"2026-12-04T14:00:00Z","failure":"rate limited"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := json.Marshal(tc.value)
			if err != nil {
				t.Fatalf("marshal %s: %v", tc.name, err)
			}
			if string(got) != tc.want {
				t.Errorf("%s JSON bytes drifted:\n  got:  %s\n  want: %s", tc.name, string(got), tc.want)
			}
		})
	}

	// Historical pendingTaskModel decoding forms:
	// 1) root {"model": ...} (phaseModel)
	// 2) nested {"request":{"model": ...}} (phaseTools / phaseDeferred / phaseCompaction)
	// 3) phasePrepare bool checkpoint falling back to generationStart input
	t.Run("historical_pendingTaskModel", func(t *testing.T) {
		m1, err := pendingTaskModel(durable.Task{
			Kind:       generationKind,
			Phase:      phaseModel,
			Checkpoint: json.RawMessage(`{"id":"r1","model":"root-model"}`),
		})
		if err != nil || m1 != "root-model" {
			t.Fatalf("root model = %q, err = %v", m1, err)
		}
		m2, err := pendingTaskModel(durable.Task{
			Kind:       generationKind,
			Phase:      phaseTools,
			Checkpoint: json.RawMessage(`{"request":{"id":"r2","model":"nested-model"}}`),
		})
		if err != nil || m2 != "nested-model" {
			t.Fatalf("nested model = %q, err = %v", m2, err)
		}
		m3, err := pendingTaskModel(durable.Task{
			Kind:       generationKind,
			Phase:      phasePrepare,
			Checkpoint: json.RawMessage(`true`),
			Input:      json.RawMessage(`{"request":{"id":"r3","model":"prepare-fallback-model"}}`),
		})
		if err != nil || m3 != "prepare-fallback-model" {
			t.Fatalf("prepare fallback model = %q, err = %v", m3, err)
		}
	})
}

type goldenStepTool struct {
	mu    sync.Mutex
	calls []string
}

func (g *goldenStepTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        "step",
		Description: "record step",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"n":{"type":"number"}}}`),
	}
}

func (g *goldenStepTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplaySafe }
func (g *goldenStepTool) DurableToolVersion() string         { return "golden-step/1" }

func (g *goldenStepTool) Execute(_ context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	tag := string(args)
	g.mu.Lock()
	g.calls = append(g.calls, tag)
	g.mu.Unlock()
	return []agent.Block{{Type: "text", Text: "ok:" + tag}}, nil
}

type goldenDeferredProvider struct {
	mu          sync.Mutex
	deferredCh  chan struct{}
	polledToken string
	complete    bool
}

func (p *goldenDeferredProvider) Stream(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	if p.deferredCh != nil {
		select {
		case <-p.deferredCh:
		default:
			close(p.deferredCh)
		}
	}
	return agent.Reply{
		StopReason: "deferred",
		Deferred: &agent.DeferredResponse{
			Token:     "golden-def-tok",
			PollAfter: 120 * time.Millisecond,
		},
	}, nil
}

func (p *goldenDeferredProvider) PollDeferred(_ context.Context, _, token string, _ func(agent.Block) error) (agent.Reply, error) {
	p.mu.Lock()
	p.polledToken = token
	complete := p.complete
	p.mu.Unlock()
	if !complete {
		return agent.Reply{
			StopReason: "deferred",
			Deferred: &agent.DeferredResponse{
				Token:     token,
				PollAfter: 10 * time.Second,
			},
		}, nil
	}
	return agent.Reply{
		StopReason: "stop",
		Content:    []agent.Block{{Type: "text", Text: "deferred-final-answer"}},
	}, nil
}

func (p *goldenDeferredProvider) CancelDeferred(_ context.Context, _, _ string) error { return nil }

func TestGoldenBe31570ReopenRecovery(t *testing.T) {
	t.Run("partial_legacy_nextTool_reopen", func(t *testing.T) {
		ctx := t.Context()
		path := filepath.Join(t.TempDir(), "legacy-tools.sqlite")
		tool := &goldenStepTool{}
		binding, err := bindTool(tool)
		if err != nil {
			t.Fatal(err)
		}

		// Seed a be31570 DB paused mid-round in legacy phaseTools with NextTool=1:
		// tool 0 already completed & appended; tools 1 and 2 must execute serially using original indexes 1 and 2.
		rt, err := durable.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		req := requestState{
			ID:    "req-be31570",
			Model: "test-model",
			Tools: []declaredTool{binding.declaration},
		}
		calls := []agent.ModelToolCall{
			{Block: agent.Block{Type: "tool_call", ID: "call-0", Name: "step", Arguments: json.RawMessage(`{"n":0}`)}},
			{Block: agent.Block{Type: "tool_call", ID: "call-1", Name: "step", Arguments: json.RawMessage(`{"n":1}`)}},
			{Block: agent.Block{Type: "tool_call", ID: "call-2", Name: "step", Arguments: json.RawMessage(`{"n":2}`)}},
		}
		stepCtx, cancelStep := context.WithCancel(ctx)
		if err := rt.Register(durable.TaskDefinition{
			Kind: generationKind, Version: schemaVersion, InitialPhase: phasePrepare,
			Phases: map[string]durable.PhaseFunc{
				phasePrepare: func(ctx context.Context, task *durable.TaskContext) error {
					return task.Commit(ctx, func(tx *durable.Tx) error {
						return tx.Checkpoint(phaseTools, turnState{
							Request:        req,
							AssistantIndex: 2,
							StopReason:     "tool_use",
							Calls:          calls,
							NextTool:       1,
						})
					})
				},
				phaseTools: func(ctx context.Context, _ *durable.TaskContext) error {
					cancelStep()
					return context.Canceled
				},
			},
		}); err != nil {
			t.Fatal(err)
		}
		err = rt.Transaction(ctx, func(tx *durable.Tx) error {
			var state persistedState
			userEntry := transcript.MessageEntry(textMessage("user", "run steps"))
			userEntry.ID = "u1"
			if err := appendEntry(tx, &state, &userEntry); err != nil {
				return err
			}
			asstEntry := transcript.MessageEntry(agent.Message{
				Role: "assistant",
				Content: []agent.Block{
					calls[0].Block, calls[1].Block, calls[2].Block,
				},
			})
			asstEntry.ID = "req-be31570-assistant"
			asstEntry.ParentID = state.head()
			if err := appendEntry(tx, &state, &asstEntry); err != nil {
				return err
			}
			t0Entry := transcript.MessageEntry(agent.Message{
				Role:       "tool",
				ToolCallID: "call-0",
				Content:    []agent.Block{{Type: "text", Text: `ok:{"n":0}`}},
			})
			t0Entry.ID = "req-be31570-tool-0"
			t0Entry.ParentID = state.head()
			if err := appendEntry(tx, &state, &t0Entry); err != nil {
				return err
			}
			genID, err := tx.Submit(durable.Submission{
				Key:     "req-be31570",
				Kind:    generationKind,
				Version: schemaVersion,
				Input:   generationStart{Request: req},
			})
			if err != nil {
				return err
			}
			state.Active = genID
			return tx.PutDocument(stateDocument, state)
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = rt.RunUntilIdle(stepCtx)
		if err := rt.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen with real durablesession.Open and verify remaining calls execute in order 1 -> 2 and final history completes.
		var modelCalls int
		s, err := Open(ctx, path, sdk.Config{
			Model: "test-model",
			Tools: []agent.Tool{tool},
			Provider: historyProvider(func(_ context.Context, r agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				modelCalls++
				return historyReply("all-steps-done"), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if err := s.Resume(ctx); err != nil {
			t.Fatal(err)
		}

		tool.mu.Lock()
		gotCalls := append([]string(nil), tool.calls...)
		tool.mu.Unlock()
		wantCalls := []string{`{"n":1}`, `{"n":2}`}
		if !reflect.DeepEqual(gotCalls, wantCalls) {
			t.Fatalf("remaining tool calls = %v, want %v", gotCalls, wantCalls)
		}
		if modelCalls != 1 {
			t.Fatalf("model calls after tool recovery = %d, want 1", modelCalls)
		}
		entries := s.Entries()
		// user + assistant + tool0 + tool1 + tool2 + final assistant = 6
		if len(entries) != 6 {
			t.Fatalf("final entries len = %d, want 6", len(entries))
		}
		if entries[3].ID != "req-be31570-tool-1" || entries[4].ID != "req-be31570-tool-2" {
			t.Fatalf("tool entry IDs = %q, %q; want req-be31570-tool-1, req-be31570-tool-2", entries[3].ID, entries[4].ID)
		}
		if got := entries[5].Message.Content[0].Text; got != "all-steps-done" {
			t.Fatalf("final assistant text = %q, want all-steps-done", got)
		}
	})

	t.Run("deferred_parked_reopen", func(t *testing.T) {
		ctx := t.Context()
		path := filepath.Join(t.TempDir(), "deferred-paused.sqlite")

		p1 := &goldenDeferredProvider{deferredCh: make(chan struct{}), complete: false}
		s1, err := Open(ctx, path, sdk.Config{Model: "def-model", Provider: p1})
		if err != nil {
			t.Fatal(err)
		}
		parkedCh := make(chan struct{})
		var parkOnce sync.Once
		unsub := s1.Subscribe(func(ev agent.Event) {
			if ev.Type == agent.EventDeferredPoll {
				parkOnce.Do(func() { close(parkedCh) })
			}
		})
		promptCtx, cancelPrompt := context.WithCancel(ctx)
		errCh := make(chan error, 1)
		go func() {
			errCh <- s1.Prompt(promptCtx, "slow job")
		}()
		select {
		case <-parkedCh:
		case err1 := <-errCh:
			t.Fatalf("s1.Prompt exited before EventDeferredPoll: %v", err1)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for EventDeferredPoll")
		}
		cancelPrompt()
		<-errCh
		unsub()
		snap, err := InspectSnapshot(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		if snap.ActivePhase != phaseDeferred {
			t.Fatalf("paused phase = %q, want %q", snap.ActivePhase, phaseDeferred)
		}
		if err := s1.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen with a completing deferred provider; verify it polls the saved token and finishes.
		p2 := &goldenDeferredProvider{complete: true}
		s2, err := Open(ctx, path, sdk.Config{Model: "def-model", Provider: p2})
		if err != nil {
			t.Fatal(err)
		}
		defer s2.Close()
		if err := s2.Resume(ctx); err != nil {
			t.Fatal(err)
		}
		p2.mu.Lock()
		polled := p2.polledToken
		p2.mu.Unlock()
		if polled != "golden-def-tok" {
			t.Fatalf("polled token = %q, want golden-def-tok", polled)
		}
		if got, want := historyTexts(s2.Messages()), []string{"user:slow job", "assistant:deferred-final-answer"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("deferred final history = %v, want %v", got, want)
		}
	})

	t.Run("legacy_linear_transcript_reopen", func(t *testing.T) {
		ctx := t.Context()
		path := filepath.Join(t.TempDir(), "legacy-linear.sqlite")
		seedLinearHistory(t, ctx, path, []agent.Message{
			textMessage("user", "linear q1"),
			textMessage("assistant", "linear a1"),
		})

		entries, err := ReadTranscript(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 2 || entries[0].ID != "1" || entries[1].ID != "2" || entries[1].ParentID != "1" {
			t.Fatalf("legacy linear ReadTranscript = %+v", entries)
		}

		s, err := Open(ctx, path, sdk.Config{
			Model: "test-model",
			Provider: historyProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				return historyReply("linear a2"), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if err := s.Prompt(ctx, "linear q2"); err != nil {
			t.Fatal(err)
		}
		if got, want := historyTexts(s.Messages()), []string{
			"user:linear q1", "assistant:linear a1", "user:linear q2", "assistant:linear a2",
		}; !reflect.DeepEqual(got, want) {
			t.Fatalf("final history = %v, want %v", got, want)
		}
	})
}

func materializeSQLFixture(t *testing.T, fixtureName string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", fixtureName))
	if err != nil {
		t.Fatalf("read fixture %s: %v", fixtureName, err)
	}
	path := filepath.Join(t.TempDir(), fixtureName+".sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite %s: %v", path, err)
	}
	if _, err := db.Exec(string(raw)); err != nil {
		_ = db.Close()
		t.Fatalf("exec fixture %s: %v", fixtureName, err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close fixture %s: %v", fixtureName, err)
	}
	return path
}

type be31570StepTool struct {
	mu    sync.Mutex
	calls []string
}

func (t *be31570StepTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        "step",
		Description: "step",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer"}}}`),
	}
}
func (t *be31570StepTool) DurableToolVersion() string         { return "golden-step/v1" }
func (t *be31570StepTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplaySafe }
func (t *be31570StepTool) Execute(_ context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	t.mu.Lock()
	t.calls = append(t.calls, string(args))
	t.mu.Unlock()
	return []agent.Block{{Type: "text", Text: "ok:" + string(args)}}, nil
}

type be31570BlockTool struct {
	mu    sync.Mutex
	calls int
}

func (t *be31570BlockTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        "block",
		Description: "blocks",
		Parameters:  json.RawMessage(`{"type":"object"}`),
	}
}
func (t *be31570BlockTool) DurableToolVersion() string         { return "golden-block/v1" }
func (t *be31570BlockTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplaySafe }
func (t *be31570BlockTool) Execute(_ context.Context, _ json.RawMessage, _ func(string)) ([]agent.Block, error) {
	t.mu.Lock()
	t.calls++
	t.mu.Unlock()
	return []agent.Block{{Type: "text", Text: "block-done"}}, nil
}

// TestGoldenBe31570CommittedFixtures reopens and resumes authentic SQLite state
// dumped directly from baseline commit be31570 (zero circular construction from
// current code).
func TestGoldenBe31570CommittedFixtures(t *testing.T) {
	t.Run("deferred", func(t *testing.T) {
		ctx := t.Context()
		path := materializeSQLFixture(t, "be31570_deferred.sql")
		p := &goldenDeferredProvider{complete: true}
		s, err := Open(ctx, path, sdk.Config{Model: "def-model", Provider: p})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if err := s.Resume(ctx); err != nil {
			t.Fatal(err)
		}
		p.mu.Lock()
		polled := p.polledToken
		p.mu.Unlock()
		if polled != "golden-def-tok" {
			t.Fatalf("polled token = %q, want golden-def-tok", polled)
		}
		if got, want := historyTexts(s.Messages()), []string{"user:slow job", "assistant:deferred-final-answer"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("deferred history = %v, want %v", got, want)
		}
	})

	t.Run("legacy_next_tool", func(t *testing.T) {
		ctx := t.Context()
		path := materializeSQLFixture(t, "be31570_legacy_next_tool.sql")
		tool := &be31570StepTool{}
		s, err := Open(ctx, path, sdk.Config{
			Model: "test-model",
			Tools: []agent.Tool{tool},
			Provider: historyProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				return historyReply("legacy-fixture-done"), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if err := s.Resume(ctx); err != nil {
			t.Fatal(err)
		}
		tool.mu.Lock()
		gotCalls := append([]string(nil), tool.calls...)
		tool.mu.Unlock()
		if want := []string{`{"n":1}`, `{"n":2}`}; !reflect.DeepEqual(gotCalls, want) {
			t.Fatalf("remaining tool calls = %v, want %v", gotCalls, want)
		}
		entries := s.Entries()
		if len(entries) != 6 || entries[3].ID != "req-be31570-tool-1" || entries[4].ID != "req-be31570-tool-2" || entries[5].Message.Content[0].Text != "legacy-fixture-done" {
			t.Fatalf("unexpected resumed legacy entries (len=%d)", len(entries))
		}
	})

	t.Run("modern_tool_tasks_partial", func(t *testing.T) {
		ctx := t.Context()
		path := materializeSQLFixture(t, "be31570_modern_tool_tasks.sql")
		step := &be31570StepTool{}
		block := &be31570BlockTool{}
		s, err := Open(ctx, path, sdk.Config{
			Model: "test-model",
			Tools: []agent.Tool{step, block},
			Provider: historyProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				return historyReply("modern-fixture-done"), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if err := s.Resume(ctx); err != nil {
			t.Fatal(err)
		}
		block.mu.Lock()
		blockCalls := block.calls
		block.mu.Unlock()
		if blockCalls != 1 {
			t.Fatalf("block tool calls = %d, want 1", blockCalls)
		}
		msgs := s.Messages()
		if last := msgs[len(msgs)-1].Content[0].Text; last != "modern-fixture-done" {
			t.Fatalf("final assistant = %q, want modern-fixture-done", last)
		}
	})
}
