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
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type acceptanceEchoTool struct {
	onExec func(ctx context.Context, args json.RawMessage) (string, error)
}

func (t acceptanceEchoTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        "acc_echo",
		Description: "Acceptance test echo tool",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"tag":{"type":"string"}},"required":["tag"]}`),
	}
}

func (t acceptanceEchoTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplaySafe }

func (t acceptanceEchoTool) Execute(ctx context.Context, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	if t.onExec != nil {
		out, err := t.onExec(ctx, raw)
		if err != nil {
			return nil, err
		}
		return []agent.Block{{Type: "text", Text: out}}, nil
	}
	return []agent.Block{{Type: "text", Text: "echo:" + string(raw)}}, nil
}

// TestPR3a_ThreeConcurrentSubagentsWithToolsWaitAnyAndAllSettled verifies:
// 3 concurrent subagents running tools -> wait_subagents(any) wakes on the first
// completion, and wait_subagents(all_settled) wakes when all remaining settle.
func TestPR3a_ThreeConcurrentSubagentsWithToolsWaitAnyAndAllSettled(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "three-concurrent.sqlite")

	releaseB := make(chan struct{})
	releaseC := make(chan struct{})
	var bInTool, cInTool atomic.Bool
	var stepA, stepB, stepC, rootStep atomic.Int32
	var waitAnyRaw, waitAllRaw string

	echoTool := acceptanceEchoTool{
		onExec: func(ctx context.Context, raw json.RawMessage) (string, error) {
			var in struct {
				Tag string `json:"tag"`
			}
			_ = json.Unmarshal(raw, &in)
			switch in.Tag {
			case "B":
				bInTool.Store(true)
				select {
				case <-releaseB:
				case <-ctx.Done():
					return "", ctx.Err()
				}
			case "C":
				cInTool.Store(true)
				select {
				case <-releaseC:
				case <-ctx.Done():
					return "", ctx.Err()
				}
			}
			return "tool-ok:" + in.Tag, nil
		},
	}

	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		switch agent.IdentityFromContext(ctx).AgentID {
		case "sub-a":
			if stepA.Add(1) == 1 {
				return toolCallReply(makeToolBlock("ta", "acc_echo", `{"tag":"A"}`)), nil
			}
			return stopTextReply("A-done"), nil
		case "sub-b":
			if stepB.Add(1) == 1 {
				return toolCallReply(makeToolBlock("tb", "acc_echo", `{"tag":"B"}`)), nil
			}
			return stopTextReply("B-done"), nil
		case "sub-c":
			if stepC.Add(1) == 1 {
				return toolCallReply(makeToolBlock("tc", "acc_echo", `{"tag":"C"}`)), nil
			}
			return stopTextReply("C-done"), nil
		default:
			switch rootStep.Add(1) {
			case 1:
				return toolCallReply(
					makeToolBlock("sp-a", "spawn_subagent", `{"id":"sub-a","prompt":"run A","wait":false}`),
					makeToolBlock("sp-b", "spawn_subagent", `{"id":"sub-b","prompt":"run B","wait":false}`),
					makeToolBlock("sp-c", "spawn_subagent", `{"id":"sub-c","prompt":"run C","wait":false}`),
				), nil
			case 2:
				return toolCallReply(makeToolBlock("w-any", "wait_subagents", `{"ids":["sub-a","sub-b","sub-c"],"policy":"any"}`)), nil
			case 3:
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "w-any" && len(m.Content) > 0 {
						waitAnyRaw = m.Content[0].Text
					}
				}
				close(releaseB)
				close(releaseC)
				return toolCallReply(makeToolBlock("w-all", "wait_subagents", `{"ids":["sub-a","sub-b","sub-c"],"policy":"all_settled"}`)), nil
			default:
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "w-all" && len(m.Content) > 0 {
						waitAllRaw = m.Content[0].Text
					}
				}
				return stopTextReply("all-3-settled"), nil
			}
		}
	})

	mgr := NewTreeManager(TreeConfig{
		Pool:            NewPool(PoolConfig{MaxConcurrency: 4, AllowedMode: codingtools.ModeReadOnly}),
		Provider:        prov,
		Model:           "m",
		WorkDir:         workDir,
		ParentMode:      "readonly",
		MaxDepth:        1,
		ExtraChildTools: []agent.Tool{echoTool},
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	runCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := s.Prompt(runCtx, "run 3 concurrent subagents"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}

	var anyResp struct {
		Policy     string                `json:"policy"`
		Results    []subagentOutcomeItem `json:"results"`
		PendingIDs []string              `json:"pending_ids"`
	}
	if err := json.Unmarshal([]byte(waitAnyRaw), &anyResp); err != nil {
		t.Fatalf("decode wait_any %q: %v", waitAnyRaw, err)
	}
	if anyResp.Policy != "any" || len(anyResp.Results) != 1 || anyResp.Results[0].SubagentID != "sub-a" {
		t.Fatalf("expected sub-a first on wait_any, got %+v", anyResp)
	}
	if len(anyResp.PendingIDs) != 2 {
		t.Fatalf("expected 2 pending subagents on wait_any, got %+v", anyResp.PendingIDs)
	}

	var allResp struct {
		Policy  string                `json:"policy"`
		Results []subagentOutcomeItem `json:"results"`
	}
	if err := json.Unmarshal([]byte(waitAllRaw), &allResp); err != nil {
		t.Fatalf("decode wait_all %q: %v", waitAllRaw, err)
	}
	if allResp.Policy != "all_settled" || len(allResp.Results) != 3 {
		t.Fatalf("expected 3 settled results on all_settled, got %+v", allResp)
	}
	for _, r := range allResp.Results {
		if r.Status != "completed" {
			t.Fatalf("expected completed status for %s, got %+v", r.SubagentID, r)
		}
	}
	if !bInTool.Load() || !cInTool.Load() {
		t.Fatalf("expected sub-b and sub-c to execute tools: b=%v c=%v", bInTool.Load(), cInTool.Load())
	}
}

// TestPR3a_SubagentBeforeToolParkReleasesPoolSlot verifies W2 #5 regression:
// On a 1-slot Pool, a host subagent whose tool parks on beforeTool (both signal
// and timed sleep) does not fail, releases its Pool slot while parked so another
// subagent can run and complete on the same 1-slot Pool, and then wakes cleanly.
func TestPR3a_SubagentBeforeToolParkReleasesPoolSlot(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "beforetool-park.sqlite")

	var (
		mu             sync.Mutex
		parkedTaskID   durable.TaskID
		parkedReady    = make(chan struct{})
		parkedOnce     sync.Once
		timedSleeps    atomic.Int32
		stepSig, stepT atomic.Int32
		rootStep       atomic.Int32
	)

	hooks := durablesession.HookFuncs{
		OnPreToolUse: func(_ context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
			if ev.ToolName != "write" {
				return durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}, nil
			}
			// Signal park for sig.txt; timed park for timed.txt.
			if strings.Contains(string(ev.Arguments), "sig.txt") {
				if _, ok, _ := ev.ReadSignal("approve"); ok {
					return durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}, nil
				}
				mu.Lock()
				parkedTaskID = ev.TaskID
				mu.Unlock()
				parkedOnce.Do(func() { close(parkedReady) })
				return durablesession.PreToolUseResult{
					Sleep: &durablesession.PreToolSleep{
						Signals: []string{"approve"},
						Reason:  "awaiting approval",
					},
				}, nil
			}
			if strings.Contains(string(ev.Arguments), "timed.txt") {
				if timedSleeps.Add(1) == 1 {
					return durablesession.PreToolUseResult{
						Sleep: &durablesession.PreToolSleep{
							Duration: 40 * time.Millisecond,
							Reason:   "rate-limit backoff",
						},
					}, nil
				}
			}
			return durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}, nil
		},
	}

	prov := providerFunc(func(ctx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		switch agent.IdentityFromContext(ctx).AgentID {
		case "sig-child":
			if stepSig.Add(1) == 1 {
				return toolCallReply(makeToolBlock("w-sig", "write", `{"path":"sig.txt","content":"approved-content"}`)), nil
			}
			return stopTextReply("sig-child-done"), nil
		case "timed-child":
			if stepT.Add(1) == 1 {
				return toolCallReply(makeToolBlock("w-timed", "write", `{"path":"timed.txt","content":"timed-content"}`)), nil
			}
			return stopTextReply("timed-child-done"), nil
		case "other-child":
			return stopTextReply("other-child-ran-on-1-slot"), nil
		default:
			switch rootStep.Add(1) {
			case 1:
				return toolCallReply(
					makeToolBlock("sp-sig", "spawn_subagent", `{"id":"sig-child","mode":"host","work_dir":"d1","prompt":"write sig","wait":false}`),
				), nil
			case 2:
				return stopTextReply("spawned-sig"), nil
			case 3:
				return toolCallReply(
					makeToolBlock("sp-other", "spawn_subagent", `{"id":"other-child","mode":"readonly","prompt":"prove 1-slot free","wait":true}`),
				), nil
			case 4:
				return stopTextReply("other-finished"), nil
			case 5:
				return toolCallReply(
					makeToolBlock("sp-timed", "spawn_subagent", `{"id":"timed-child","mode":"host","work_dir":"d2","prompt":"write timed","wait":true}`),
				), nil
			default:
				return stopTextReply("timed-finished"), nil
			}
		}
	})

	if err := os.MkdirAll(filepath.Join(workDir, "d1"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(workDir, "d2"), 0o755); err != nil {
		t.Fatal(err)
	}

	mgr := NewTreeManager(TreeConfig{
		Pool:       NewPool(PoolConfig{MaxConcurrency: 1, AllowedMode: codingtools.ModeExecute}),
		Provider:   prov,
		Model:      "m",
		WorkDir:    workDir,
		ParentMode: "host",
		MaxDepth:   1,
		Hooks:      hooks,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// 1. Spawn sig-child (background) and wait until its write tool parks on beforeTool signal.
	if err := s.Prompt(ctx, "spawn sig-child"); err != nil {
		t.Fatalf("Prompt 1: %v", err)
	}
	select {
	case <-parkedReady:
	case <-time.After(5 * time.Second):
		t.Fatal("sig-child never reached beforeTool signal park")
	}

	// 2. While sig-child is parked on beforeTool, run other-child on the SAME 1-slot Pool!
	// If sig-child leaked the Pool slot while parked, this would deadlock.
	otherCtx, cancelOther := context.WithTimeout(ctx, 5*time.Second)
	defer cancelOther()
	if err := s.Prompt(otherCtx, "run other-child while sig-child parked"); err != nil {
		t.Fatalf("Prompt 2 (other-child on 1-slot pool): %v", err)
	}

	// 3. Deliver approval signal to sig-child's parked tool task -> completes cleanly!
	mu.Lock()
	tid := parkedTaskID
	mu.Unlock()
	if _, err := s.SignalTask(ctx, int64(tid), "approve", json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatalf("SignalTask approve: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		info, err := mgr.Inspect(ctx, "sig-child")
		if err == nil && len(info) == 1 && !info[0].Running && info[0].LastStatus == "completed" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	info, err := mgr.Inspect(ctx, "sig-child")
	if err != nil || len(info) != 1 || info[0].LastStatus != "completed" {
		t.Fatalf("expected sig-child completed after beforeTool signal wake, got %+v err=%v", info, err)
	}
	if got, err := os.ReadFile(filepath.Join(workDir, "d1", "sig.txt")); err != nil || string(got) != "approved-content" {
		t.Fatalf("sig.txt mismatch: %q err=%v", string(got), err)
	}

	// 4. Verify timed beforeTool sleep also completes without failing.
	timedCtx, cancelTimed := context.WithTimeout(ctx, 5*time.Second)
	defer cancelTimed()
	if err := s.Prompt(timedCtx, "run timed-child"); err != nil {
		t.Fatalf("Prompt 3 (timed beforeTool park): %v", err)
	}
	if timedSleeps.Load() < 2 {
		t.Fatalf("expected timed beforeTool hook to sleep once then allow, got %d calls", timedSleeps.Load())
	}
	if got, err := os.ReadFile(filepath.Join(workDir, "d2", "timed.txt")); err != nil || string(got) != "timed-content" {
		t.Fatalf("timed.txt mismatch: %q err=%v", string(got), err)
	}
}

// TestPR3a_ParentAbortCancelsForegroundKeepsBackgroundAndCancelAllCancelsAll verifies:
// (A) Parent Abort() recursively cancels foreground (wait:true) subagent while
//
//	background (wait:false) subagent keeps running, completes, and injects
//	[subagent_result ...] into parent's FollowUpKeep queue.
//
// (B) TreeManager.CancelAllActive cancels BOTH foreground and background subagents.
func TestPR3a_ParentAbortCancelsForegroundKeepsBackgroundAndCancelAllCancelsAll(t *testing.T) {
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "abort-vs-cancelall.sqlite")

	fgStarted := make(chan struct{})
	bgStarted := make(chan struct{})
	releaseBG := make(chan struct{})
	var fgOnce, bgOnce sync.Once
	var rootStep atomic.Int32
	var sawInjectedFollowUp atomic.Bool

	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		switch agent.IdentityFromContext(ctx).AgentID {
		case "fg-sub":
			fgOnce.Do(func() { close(fgStarted) })
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		case "bg-sub":
			bgOnce.Do(func() { close(bgStarted) })
			select {
			case <-releaseBG:
				return stopTextReply("BG-SURVIVED-RESULT"), nil
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
		case "bg-all":
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		default:
			for _, m := range req.Messages {
				if m.Role == "user" {
					for _, b := range m.Content {
						if strings.Contains(b.Text, "[subagent_result id=bg-sub") && strings.Contains(b.Text, "BG-SURVIVED-RESULT") {
							sawInjectedFollowUp.Store(true)
						}
					}
				}
			}
			switch rootStep.Add(1) {
			case 1:
				return toolCallReply(
					makeToolBlock("sp-bg", "spawn_subagent", `{"id":"bg-sub","prompt":"run in bg","wait":false}`),
					makeToolBlock("sp-fg", "spawn_subagent", `{"id":"fg-sub","prompt":"run in fg","wait":true}`),
				), nil
			default:
				return stopTextReply("parent-consumed-bg-result"), nil
			}
		}
	})

	mgr := NewTreeManager(TreeConfig{
		Pool:       NewPool(PoolConfig{MaxConcurrency: 4, AllowedMode: codingtools.ModeReadOnly}),
		Provider:   prov,
		Model:      "m",
		WorkDir:    workDir,
		ParentMode: "readonly",
		MaxDepth:   1,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Part A: Parent spawns bg-sub (wait:false) and fg-sub (wait:true), then Aborts!
	promptDone := make(chan error, 1)
	go func() {
		promptDone <- s.Prompt(ctx, "spawn fg and bg")
	}()
	<-fgStarted
	<-bgStarted

	s.Abort()
	if err := <-promptDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from parent Abort, got %v", err)
	}

	// fg-sub must be canceled; bg-sub must still be running!
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		fgInfo, err := mgr.Inspect(ctx, "fg-sub")
		if err == nil && len(fgInfo) == 1 && !fgInfo[0].Running && fgInfo[0].Cancelled {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	fgInfo, err := mgr.Inspect(ctx, "fg-sub")
	if err != nil || len(fgInfo) != 1 || !fgInfo[0].Cancelled || fgInfo[0].Running {
		t.Fatalf("expected fg-sub canceled on parent Abort, got %+v err=%v", fgInfo, err)
	}
	bgInfo, err := mgr.Inspect(ctx, "bg-sub")
	if err != nil || len(bgInfo) != 1 || !bgInfo[0].Running || bgInfo[0].Cancelled {
		t.Fatalf("expected bg-sub still running after parent Abort, got %+v err=%v", bgInfo, err)
	}

	// Release bg-sub -> completes and injects [subagent_result ...] into parent FollowUpKeep!
	close(releaseBG)
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		bgInfo, err = mgr.Inspect(ctx, "bg-sub")
		if err == nil && len(bgInfo) == 1 && !bgInfo[0].Running && bgInfo[0].LastStatus == "completed" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if bgInfo[0].LastStatus != "completed" || bgInfo[0].LastSummary != "BG-SURVIVED-RESULT" {
		t.Fatalf("expected bg-sub completed after parent Abort, got %+v", bgInfo[0])
	}

	// Resume parent -> consumes the FollowUpKeep [subagent_result ...] notification!
	if err := s.Resume(ctx); err != nil {
		t.Fatalf("Resume parent to consume bg-sub follow-up: %v", err)
	}
	if !sawInjectedFollowUp.Load() {
		t.Fatal("expected parent next turn to receive [subagent_result id=bg-sub ...] via FollowUpKeep")
	}

	// Part B: CancelAllActive cancels background subagent too!
	spawnTool := mgr.spawnTool(callerScope{})
	if _, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    901,
		Arguments: json.RawMessage(`{"id":"bg-all","prompt":"block","wait":false}`),
	}); err != nil {
		t.Fatalf("spawn bg-all: %v", err)
	}
	if err := mgr.CancelAllActive(ctx, "full shutdown"); err != nil {
		t.Fatalf("CancelAllActive: %v", err)
	}
	allInfo, err := mgr.Inspect(ctx, "bg-all")
	if err != nil || len(allInfo) != 1 || allInfo[0].Running || !allInfo[0].Cancelled {
		t.Fatalf("expected bg-all canceled by CancelAllActive, got %+v err=%v", allInfo, err)
	}
}
