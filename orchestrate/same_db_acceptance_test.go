package orchestrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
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
	"github.com/tsukisic/dura/transcript"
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
	t.Setenv("HOME", t.TempDir())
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
		Pool:              NewPool(PoolConfig{MaxConcurrency: 4, AllowedMode: codingtools.ModeReadOnly}),
		Provider:          prov,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "read-only",
		MaxDepth:          1,
		ExtraChildTools:   []agent.Tool{echoTool},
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
// On a 1-slot Pool, a writable subagent whose tool parks on beforeTool (both signal
// and timed sleep) does not fail, releases its Pool slot while parked so another
// subagent can run and complete on the same 1-slot Pool, and then wakes cleanly.
func TestPR3a_SubagentBeforeToolParkReleasesPoolSlot(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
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
			if ev.ToolName != "edit" {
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
				return toolCallReply(makeToolBlock("w-sig", "edit", `{"path":"sig.txt","content":"approved-content"}`)), nil
			}
			return stopTextReply("sig-child-done"), nil
		case "timed-child":
			if stepT.Add(1) == 1 {
				return toolCallReply(makeToolBlock("w-timed", "edit", `{"path":"timed.txt","content":"timed-content"}`)), nil
			}
			return stopTextReply("timed-child-done"), nil
		case "other-child":
			return stopTextReply("other-child-ran-on-1-slot"), nil
		default:
			switch rootStep.Add(1) {
			case 1:
				return toolCallReply(
					makeToolBlock("sp-sig", "spawn_subagent", `{"id":"sig-child","sandbox":"workspace-write","work_dir":"d1","prompt":"write sig","wait":false}`),
				), nil
			case 2:
				return stopTextReply("spawned-sig"), nil
			case 3:
				return toolCallReply(
					makeToolBlock("sp-other", "spawn_subagent", `{"id":"other-child","prompt":"prove 1-slot free","wait":true}`),
				), nil
			case 4:
				return stopTextReply("other-finished"), nil
			case 5:
				return toolCallReply(
					makeToolBlock("sp-timed", "spawn_subagent", `{"id":"timed-child","sandbox":"workspace-write","work_dir":"d2","prompt":"write timed","wait":true}`),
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
		Pool:              NewPool(PoolConfig{MaxConcurrency: 1, AllowedMode: codingtools.ModeExecute}),
		Provider:          prov,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
		Hooks:             hooks,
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
// (A) Parent Abort() recursively cancels depth=2 foreground (wait:true) subtree
//
//	(fg-sub -> fg-grand) while background (wait:false) subagent keeps running,
//	completes, and injects [subagent_result ...] into parent's FollowUpKeep queue.
//
// (B) TreeManager.CancelAllActive cancels BOTH foreground and background subagents.
func TestPR3a_ParentAbortCancelsForegroundKeepsBackgroundAndCancelAllCancelsAll(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "abort-vs-cancelall.sqlite")

	fgGrandStarted := make(chan struct{})
	bgStarted := make(chan struct{})
	releaseBG := make(chan struct{})
	var fgGrandOnce, bgOnce sync.Once
	var fgSubStep, rootStep atomic.Int32
	var sawInjectedFollowUp atomic.Bool

	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		switch agent.IdentityFromContext(ctx).AgentID {
		case "fg-sub":
			if fgSubStep.Add(1) == 1 {
				return toolCallReply(
					makeToolBlock("sp-fg-grand", "spawn_subagent", `{"id":"fg-grand","prompt":"run grandchild in fg","wait":true}`),
				), nil
			}
			return stopTextReply("fg-sub-done"), nil
		case "fg-grand":
			fgGrandOnce.Do(func() { close(fgGrandStarted) })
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
		Pool:              NewPool(PoolConfig{MaxConcurrency: 4, AllowedMode: codingtools.ModeReadOnly}),
		Provider:          prov,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "read-only",
		MaxDepth:          2,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Part A: Parent spawns bg-sub (wait:false) and fg-sub (wait:true) -> fg-grand (wait:true), then Aborts!
	promptDone := make(chan error, 1)
	go func() {
		promptDone <- s.Prompt(ctx, "spawn fg chain and bg")
	}()
	<-fgGrandStarted
	<-bgStarted

	s.Abort()
	if err := <-promptDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from parent Abort, got %v", err)
	}

	// Both fg-sub and depth=2 fg-grand must be canceled; bg-sub must still be running!
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		fgInfo, err1 := mgr.Inspect(ctx, "fg-sub")
		grandInfo, err2 := mgr.Inspect(ctx, "fg-grand")
		if err1 == nil && len(fgInfo) == 1 && !fgInfo[0].Running && fgInfo[0].Cancelled &&
			err2 == nil && len(grandInfo) == 1 && !grandInfo[0].Running && grandInfo[0].Cancelled {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	fgInfo, err := mgr.Inspect(ctx, "fg-sub")
	if err != nil || len(fgInfo) != 1 || !fgInfo[0].Cancelled || fgInfo[0].Running {
		t.Fatalf("expected fg-sub canceled on parent Abort, got %+v err=%v", fgInfo, err)
	}
	grandInfo, err := mgr.Inspect(ctx, "fg-grand")
	if err != nil || len(grandInfo) != 1 || !grandInfo[0].Cancelled || grandInfo[0].Running {
		t.Fatalf("expected depth=2 fg-grand canceled on parent Abort, got %+v err=%v", grandInfo, err)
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

// TestPR3a_R1_F1_ChildFaultWithoutProviderSettlesWithoutDeadlock verifies F1:
// When a child conversation faults (e.g. TreeManager has nil Provider while
// spawning with wait:true), the generation terminal callback settles inside the
// existing transaction without opening a nested transaction or deadlocking.
func TestPR3a_R1_F1_ChildFaultWithoutProviderSettlesWithoutDeadlock(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "r1-f1-fault.sqlite")

	var rootStep atomic.Int32
	var spawnResultRaw string
	rootProv := providerFunc(func(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		if rootStep.Add(1) == 1 {
			return toolCallReply(
				makeToolBlock("sp-fault", "spawn_subagent", `{"id":"fault-sub","prompt":"will fault","wait":true}`),
			), nil
		}
		for _, m := range req.Messages {
			if m.Role == "tool" && m.ToolCallID == "sp-fault" && len(m.Content) > 0 {
				spawnResultRaw = m.Content[0].Text
			}
		}
		return stopTextReply("root-survived-child-fault"), nil
	})

	// Intentionally omit Provider on TreeConfig so resolveChild fails and faults the child task.
	mgr := NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeReadOnly}),
		Provider:          nil,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "read-only",
		MaxDepth:          1,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: rootProv, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.Prompt(runCtx, "spawn failing child"); err != nil {
		t.Fatalf("Prompt should complete without deadlock when child faults: %v", err)
	}
	var item subagentOutcomeItem
	if err := json.Unmarshal([]byte(spawnResultRaw), &item); err != nil {
		t.Fatalf("decode spawn result %q: %v", spawnResultRaw, err)
	}
	if item.Status != "failed" {
		t.Fatalf("expected failed status from faulted child, got %+v", item)
	}
	// Root session progress must NOT have a RunFailure polluted by child fault.
	prog, err := s.Progress(ctx)
	if err != nil {
		t.Fatalf("Progress: %v", err)
	}
	if prog.RunFailure != nil {
		t.Fatalf("root RunFailure must remain nil after child fault, got %+v", prog.RunFailure)
	}
}

// TestPR3a_R1_F2_ConcurrentWaiterConflictAndDirectChildOnly verifies F2:
// (1) SubscribeSubmission returns durable.ErrConflict when another live waiter is already subscribed.
// (2) wait_subagents rejects waiting on a non-direct child (e.g. grandchild from root).
func TestPR3a_R1_F2_ConcurrentWaiterConflictAndDirectChildOnly(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "r1-f2-waiter.sqlite")

	grandStarted := make(chan struct{})
	releaseGrand := make(chan struct{})
	var grandOnce sync.Once
	var childStep, rootStep atomic.Int32
	var waitGrandErrText string

	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		switch agent.IdentityFromContext(ctx).AgentID {
		case "c1":
			if childStep.Add(1) == 1 {
				return toolCallReply(
					makeToolBlock("sp-g1", "spawn_subagent", `{"id":"g1","prompt":"block","wait":false}`),
				), nil
			}
			return stopTextReply("c1-done"), nil
		case "g1":
			grandOnce.Do(func() { close(grandStarted) })
			select {
			case <-releaseGrand:
				return stopTextReply("g1-done"), nil
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
		default:
			switch rootStep.Add(1) {
			case 1:
				return toolCallReply(
					makeToolBlock("sp-c1", "spawn_subagent", `{"id":"c1","prompt":"spawn g1","wait":true}`),
				), nil
			case 2:
				return toolCallReply(
					makeToolBlock("w-g1", "wait_subagents", `{"ids":["g1"],"policy":"all_settled"}`),
				), nil
			default:
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "w-g1" && len(m.Content) > 0 {
						waitGrandErrText = m.Content[0].Text
					}
				}
				return stopTextReply("done"), nil
			}
		}
	})

	mgr := NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 4, AllowedMode: codingtools.ModeReadOnly}),
		Provider:          prov,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "read-only",
		MaxDepth:          2,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		close(releaseGrand)
		_ = s.Close()
	}()

	runCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := s.Prompt(runCtx, "spawn c1 then try waiting on g1"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	<-grandStarted
	if !strings.Contains(waitGrandErrText, "not a direct child") {
		t.Fatalf("expected direct-child rejection for wait_subagents on grandchild, got %q", waitGrandErrText)
	}

	// Verify SubscribeSubmission rejects a second live waiter with durable.ErrConflict.
	rt, err := durable.OpenMemory()
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	if err := rt.Register(durable.TaskDefinition{
		Kind: "dummy", Version: 1, InitialPhase: "run",
		Phases: map[string]durable.PhaseFunc{"run": func(context.Context, *durable.TaskContext) error { return nil }},
	}); err != nil {
		t.Fatal(err)
	}
	err = rt.Transaction(ctx, func(tx *durable.Tx) error {
		if err := tx.EnsureConversation(durable.Conversation{ID: "c-sub", ParentID: durable.RootConversationID, Kind: "subagent", Status: "active"}); err != nil {
			return err
		}
		genID, err := tx.Submit(durable.Submission{Key: "g", Kind: "dummy", Version: 1, ConversationID: "c-sub", Background: true})
		if err != nil {
			return err
		}
		if _, err := tx.PutSubmission(durable.TurnSubmission{ConversationID: "c-sub", TurnKey: "t1", GenerationID: genID, Status: durable.SubmissionRunning}); err != nil {
			return err
		}
		w1, err := tx.Submit(durable.Submission{Key: "w1", Kind: "dummy", Version: 1})
		if err != nil {
			return err
		}
		w2, err := tx.Submit(durable.Submission{Key: "w2", Kind: "dummy", Version: 1})
		if err != nil {
			return err
		}
		if _, err := tx.SubscribeSubmission("c-sub", "t1", w1, "k1"); err != nil {
			return err
		}
		_, err = tx.SubscribeSubmission("c-sub", "t1", w2, "k2")
		if !errors.Is(err, durable.ErrConflict) {
			return errors.New("expected durable.ErrConflict for second live waiter, got: " + errString(err))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func errString(err error) string {
	if err == nil {
		return "<nil>"
	}
	return err.Error()
}

// TestPR3a_R1_F3_WaitAnyRemainingSubagentSurvivesAbortAndInjectsResult verifies F3:
// After wait_subagents(policy:"any") completes early on fast-sub, slow-sub's stale
// notify_task_id points to a terminal task. Therefore:
// (1) A subsequent parent Abort() does NOT cancel slow-sub.
// (2) When slow-sub completes, its [subagent_result ...] IS injected into parent FollowUpKeep.
func TestPR3a_R1_F3_WaitAnyRemainingSubagentSurvivesAbortAndInjectsResult(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "r1-f3-wait-any.sqlite")

	slowStarted := make(chan struct{})
	releaseFast := make(chan struct{})
	releaseSlow := make(chan struct{})
	abortReady := make(chan struct{})
	var slowOnce, fastReleaseOnce, abortOnce sync.Once
	var rootStep atomic.Int32
	var sawSlowInjected atomic.Bool

	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		switch agent.IdentityFromContext(ctx).AgentID {
		case "fast-sub":
			select {
			case <-releaseFast:
				return stopTextReply("FAST-OK"), nil
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
		case "slow-sub":
			slowOnce.Do(func() { close(slowStarted) })
			select {
			case <-releaseSlow:
				return stopTextReply("SLOW-BG-RESULT"), nil
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
		default:
			var lastUser string
			for _, m := range req.Messages {
				if m.Role == "user" {
					for _, b := range m.Content {
						lastUser = b.Text
						if strings.Contains(b.Text, "[subagent_result id=slow-sub") && strings.Contains(b.Text, "SLOW-BG-RESULT") {
							sawSlowInjected.Store(true)
						}
					}
				}
			}
			if lastUser == "abortable parent turn" {
				abortOnce.Do(func() { close(abortReady) })
				<-ctx.Done()
				return agent.Reply{}, ctx.Err()
			}
			switch rootStep.Add(1) {
			case 1:
				return toolCallReply(
					makeToolBlock("sp-fast", "spawn_subagent", `{"id":"fast-sub","prompt":"fast","wait":false}`),
					makeToolBlock("sp-slow", "spawn_subagent", `{"id":"slow-sub","prompt":"slow","wait":false}`),
				), nil
			case 2:
				go func() {
					time.Sleep(30 * time.Millisecond)
					fastReleaseOnce.Do(func() { close(releaseFast) })
				}()
				return toolCallReply(
					makeToolBlock("w-any", "wait_subagents", `{"ids":["fast-sub","slow-sub"],"policy":"any"}`),
				), nil
			case 3:
				return stopTextReply("wait-any-returned"), nil
			default:
				return stopTextReply("consumed-slow-bg"), nil
			}
		}
	})

	mgr := NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 4, AllowedMode: codingtools.ModeReadOnly}),
		Provider:          prov,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "read-only",
		MaxDepth:          1,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Turn 1: spawn fast-sub & slow-sub, wait_subagents(any) finishes on fast-sub.
	if err := s.Prompt(ctx, "spawn and wait any"); err != nil {
		t.Fatalf("Prompt 1: %v", err)
	}
	<-slowStarted

	// Turn 2: start a new parent turn and Abort() it while slow-sub is still running.
	abortDone := make(chan error, 1)
	go func() {
		abortDone <- s.Prompt(ctx, "abortable parent turn")
	}()
	<-abortReady
	s.Abort()
	if err := <-abortDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from parent Abort, got %v", err)
	}

	// slow-sub must still be running (NOT canceled by parent Abort)!
	info, err := mgr.Inspect(ctx, "slow-sub")
	if err != nil || len(info) != 1 || !info[0].Running || info[0].Cancelled {
		t.Fatalf("expected slow-sub to survive parent Abort after wait_any ended, got %+v err=%v", info, err)
	}

	// Release slow-sub -> completes and injects [subagent_result id=slow-sub ...] into parent FollowUpKeep.
	close(releaseSlow)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		info, err = mgr.Inspect(ctx, "slow-sub")
		if err == nil && len(info) == 1 && !info[0].Running && info[0].LastStatus == "completed" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if info[0].LastStatus != "completed" {
		t.Fatalf("expected slow-sub completed, got %+v", info[0])
	}

	if err := s.Resume(ctx); err != nil {
		t.Fatalf("Resume parent to consume slow-sub follow-up: %v", err)
	}
	if !sawSlowInjected.Load() {
		t.Fatal("expected slow-sub result to be injected into parent FollowUpKeep after wait_any ended")
	}
}

func TestPR3a_R1_F4_ChildContextOverflowDoesNotAutoCompactRoot(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "r1-f4-overflow.sqlite")
	const childID, turnKey = "overflow-sub", "subagent:overflow-sub:turn:2"

	var rootCalls, childCalls, summaries atomic.Int32
	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		if req.System == "You summarize conversation history for continuity." {
			summaries.Add(1)
			if agent.IdentityFromContext(ctx).AgentID != childID {
				return agent.Reply{}, errors.New("summary ran against the wrong conversation")
			}
			reply := stopTextReply("child summary")
			reply.Usage = agent.Usage{Input: 12, Output: 4}
			return reply, nil
		}
		if agent.IdentityFromContext(ctx).AgentID == childID {
			switch childCalls.Add(1) {
			case 1:
				return stopTextReply("first child answer"), nil
			case 2:
				return agent.Reply{}, agent.ErrContextOverflow
			default:
				return stopTextReply("recovered child answer"), nil
			}
		}
		if rootCalls.Add(1) == 1 {
			return toolCallReply(makeToolBlock("sp-ovf", "spawn_subagent",
				`{"id":"overflow-sub","prompt":"first child turn","wait":true}`)), nil
		}
		return stopTextReply("root answer"), nil
	})
	mgr := NewTreeManager(TreeConfig{
		Pool:     NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeReadOnly}),
		Provider: prov, Model: "m", WorkDir: workDir, ParentSandboxMode: "read-only", MaxDepth: 1,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", CWD: workDir, Tools: mgr.Tools(),
		AutoCompaction: sdk.AutoCompactionConfig{KeepLast: 1},
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := s.Prompt(ctx, "create child history"); err != nil {
		t.Fatal(err)
	}
	head, messages := s.Head(), s.Messages()
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		_, err := s.SubmitChildTurnTx(tx, durablesession.ChildTurnRequest{
			ConversationID: childID, TurnKey: turnKey, Prompt: "second child turn",
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		turn, active, _, err := durablesession.ReadTurn(ctx, dbPath, childID, turnKey)
		if err != nil {
			t.Fatal(err)
		}
		if active == 0 {
			if turn.Status != "completed" || turn.Summary != "recovered child answer" {
				t.Fatalf("child turn = %+v", turn)
			}
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	err = durable.ReadConversationSnapshot(ctx, dbPath, childID, func(view durable.ConversationSnapshot) error {
		if len(view.Entries) != 5 || view.Entries[3].Type != string(transcript.EntryCompaction) {
			return fmt.Errorf("expected a child compaction before the recovered answer: %+v", view.Entries)
		}
		doc, err := view.Document(durable.DocumentDefinition{Key: "dura.conversation.compaction.usage", Version: 1})
		if err != nil {
			return err
		}
		var usage map[string]agent.Usage
		if err := json.Unmarshal(doc.Value, &usage); err != nil {
			return err
		}
		if usage["m"] != (agent.Usage{Input: 12, Output: 4}) {
			return fmt.Errorf("child summary usage = %+v", usage)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	usage, err := s.CompactionUsage(ctx)
	if err != nil || len(usage) != 0 || s.Head() != head || !reflect.DeepEqual(s.Messages(), messages) {
		t.Fatalf("root changed during child compaction: head=%q usage=%+v err=%v", s.Head(), usage, err)
	}
	if childCalls.Load() != 3 || summaries.Load() != 1 || rootCalls.Load() != 2 {
		t.Fatalf("provider calls root=%d child=%d summary=%d", rootCalls.Load(), childCalls.Load(), summaries.Load())
	}
}
