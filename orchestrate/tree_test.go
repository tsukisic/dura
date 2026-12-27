package orchestrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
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
	"github.com/tsukisic/dura/internal/inspect"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/trace"
)

func toolCallReply(calls ...agent.Block) agent.Reply {
	return agent.Reply{
		StopReason: "tool_use",
		Content:    calls,
	}
}

func stopTextReply(text string) agent.Reply {
	return agent.Reply{
		StopReason: "stop",
		Content:    []agent.Block{{Type: "text", Text: text}},
	}
}

func makeToolBlock(id, name, args string) agent.Block {
	return agent.Block{
		Type:      "tool_call",
		ID:        id,
		Name:      name,
		Arguments: json.RawMessage(args),
	}
}

type fakeReadOnlyMCPTool struct {
	name     string
	readOnly bool
}

func (f fakeReadOnlyMCPTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: f.name, Description: "mcp", Parameters: json.RawMessage(`{"type":"object"}`)}
}
func (f fakeReadOnlyMCPTool) IsReadOnly() bool { return f.readOnly }
func (f fakeReadOnlyMCPTool) ReplaySafe() bool { return f.readOnly }
func (f fakeReadOnlyMCPTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return []agent.Block{{Type: "text", Text: "mcp-ok:" + f.name}}, nil
}

func TestSendSubagentMultiTurnMemoryAndWaitAny(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "root.sqlite")
	tracePath := filepath.Join(t.TempDir(), "trace.jsonl")
	rec, err := trace.OpenRecorder(tracePath)
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Close()

	slowRelease := make(chan struct{})
	var sawTurn1InTurn2 atomic.Bool
	var rootStep atomic.Int32
	var waitAnyResult string

	var s *durablesession.Session
	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		switch id.AgentID {
		case "alpha":
			// Turn 1 remembers secret token; Turn 2 checks it sees Turn 1 in history.
			userCount := 0
			sawSecret := false
			for _, m := range req.Messages {
				if m.Role == "user" {
					userCount++
				}
				for _, b := range m.Content {
					if strings.Contains(b.Text, "SECRET-42") {
						sawSecret = true
					}
				}
			}
			if userCount == 1 {
				return stopTextReply("remembered SECRET-42"), nil
			}
			if err := s.Transaction(ctx, func(tx *durable.Tx) error {
				view, err := readTurnViewTx(tx, SubagentRecord{ID: "alpha"})
				if err != nil {
					return err
				}
				for _, sub := range []durable.TurnSubmission{
					{TurnKey: subagentTurnKey("alpha", 3), Kind: durable.SubmissionKindInput, GenerationID: view.GenerationID},
					{TurnKey: "edit", Kind: durable.SubmissionKindWrite, Status: durable.SubmissionCompleted},
				} {
					sub.ConversationID = "alpha"
					if _, err := tx.PutSubmission(sub); err != nil {
						return err
					}
				}
				after, err := readTurnViewTx(tx, SubagentRecord{ID: "alpha"})
				if err != nil || after.WaitTarget != view.WaitTarget {
					t.Errorf("attached items changed the wait target: %+v, %v", after.WaitTarget, err)
				}
				if _, err := tx.SubmissionByKey("alpha", subagentTurnKey("alpha", 3)); !errors.Is(err, durable.ErrNotFound) {
					t.Errorf("attached item exposed as keyed turn: %v", err)
				}
				return nil
			}); err != nil {
				return agent.Reply{}, err
			}
			snapshot, err := InspectTree(ctx, dbPath, "alpha")
			if err != nil || len(snapshot) != 1 || !snapshot[0].Running ||
				snapshot[0].ActiveTurn != 2 || snapshot[0].LastTurn != 1 ||
				snapshot[0].LastStatus != "completed" || snapshot[0].LastSummary != "remembe\n[truncated]" {
				t.Errorf("inspect while turn 2 runs: %+v, %v", snapshot, err)
			}
			if sawSecret {
				sawTurn1InTurn2.Store(true)
			}
			return stopTextReply("turn2-confirmed-SECRET-42"), nil
		case "slow":
			select {
			case <-slowRelease:
				return stopTextReply("slow-done"), nil
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
		case "fast":
			return stopTextReply("fast-done"), nil
		default:
			switch rootStep.Add(1) {
			case 1:
				return toolCallReply(makeToolBlock("c1", "spawn_subagent", `{"id":"alpha","prompt":"remember SECRET-42","wait":true}`)), nil
			case 2:
				return toolCallReply(makeToolBlock("c2", "send_subagent", `{"id":"alpha","prompt":"what was the secret?","wait":true}`)), nil
			case 3:
				return toolCallReply(
					makeToolBlock("c3", "spawn_subagent", `{"id":"fast","prompt":"go fast","wait":false}`),
					makeToolBlock("c4", "spawn_subagent", `{"id":"slow","prompt":"go slow","wait":false}`),
				), nil
			case 4:
				return toolCallReply(makeToolBlock("c5", "wait_subagents", `{"ids":["fast","slow"],"policy":"any"}`)), nil
			case 5:
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "c5" && len(m.Content) > 0 {
						waitAnyResult = m.Content[0].Text
					}
				}
				close(slowRelease)
				return toolCallReply(makeToolBlock("c6", "wait_subagents", `{"ids":["slow"],"policy":"all_settled"}`)), nil
			default:
				return stopTextReply("root-complete"), nil
			}
		}
	})

	mgr := NewTreeManager(TreeConfig{
		Provider:          prov,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
		MaxOutputBytes:    19,
		Trace:             rec,
	})
	s, err = durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "m",
		Tools:    mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Prompt(ctx, "run multi-turn and wait-any"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if !sawTurn1InTurn2.Load() {
		t.Fatal("expected subagent turn 2 to receive turn 1 history")
	}

	// Verify wait_subagents(policy:"any") returned settled subset with slow still pending.
	var anyResp struct {
		Policy     string                `json:"policy"`
		Results    []subagentOutcomeItem `json:"results"`
		PendingIDs []string              `json:"pending_ids"`
	}
	if err := json.Unmarshal([]byte(waitAnyResult), &anyResp); err != nil {
		t.Fatalf("decode wait_any result %q: %v", waitAnyResult, err)
	}
	if anyResp.Policy != "any" || len(anyResp.Results) != 1 || anyResp.Results[0].SubagentID != "fast" {
		t.Fatalf("unexpected wait_any response: %+v", anyResp)
	}
	if len(anyResp.PendingIDs) != 1 || anyResp.PendingIDs[0] != "slow" {
		t.Fatalf("expected slow still pending after wait_any, got %+v", anyResp.PendingIDs)
	}

	// Verify alpha LastTurn == 2 and slow completed cleanly.
	inspected, err := InspectTree(ctx, dbPath, "")
	if err != nil {
		t.Fatalf("InspectTree: %v", err)
	}
	byID := map[string]AgentInspection{}
	for _, a := range inspected {
		byID[a.ID] = a
	}
	if byID["alpha"].LastTurn != 2 || byID["alpha"].LastStatus != "completed" {
		t.Fatalf("unexpected alpha state: %+v", byID["alpha"])
	}
	if byID["slow"].LastTurn != 1 || byID["slow"].LastStatus != "completed" {
		t.Fatalf("unexpected slow state: %+v", byID["slow"])
	}

	// Verify trace recorded spawn, send, wait, complete events.
	_ = rec.Close()
	events, err := trace.ReadFile(tracePath, trace.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]bool{}
	for _, e := range events {
		kinds[e.Kind] = true
	}
	for _, want := range []string{"subagent_spawn", "subagent_send", "subagent_wait", "subagent_complete"} {
		if !kinds[want] {
			t.Fatalf("missing trace event %q; saw %+v", want, kinds)
		}
	}
}

func TestMaxDepth1HardBlockAndReadOnlyParentDeniesWritableChild(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "depth1.sqlite")

	var childSawSpawnTool atomic.Bool
	var childSawMCPRead atomic.Bool
	var childSawMCPWrite atomic.Bool
	var hostSpawnErr string
	var rootStep atomic.Int32

	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		if id.AgentID == "ro-child" {
			for _, spec := range req.Tools {
				switch spec.Name {
				case "spawn_subagent":
					childSawSpawnTool.Store(true)
				case "mcp_ro":
					childSawMCPRead.Store(true)
				case "mcp_rw":
					childSawMCPWrite.Store(true)
				}
			}
			// Even if model tries to invoke spawn_subagent, it was never declared / is blocked.
			return stopTextReply("ro-child-done"), nil
		}
		switch rootStep.Add(1) {
		case 1:
			// Readonly parent attempting to spawn a host child must be rejected.
			return toolCallReply(makeToolBlock("c1", "spawn_subagent", `{"id":"bad-host","prompt":"edit","sandbox":"workspace-write","wait":true}`)), nil
		case 2:
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "c1" && len(m.Content) > 0 {
					hostSpawnErr = m.Content[0].Text
				}
			}
			return toolCallReply(makeToolBlock("c2", "spawn_subagent", `{"id":"ro-child","prompt":"read","wait":true}`)), nil
		default:
			return stopTextReply("done"), nil
		}
	})

	mgr := NewTreeManager(TreeConfig{
		Provider:          prov,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "read-only",
		MaxDepth:          1,
		MCPTools: []agent.Tool{
			fakeReadOnlyMCPTool{name: "mcp_ro", readOnly: true},
			fakeReadOnlyMCPTool{name: "mcp_rw", readOnly: false},
		},
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "m",
		Tools:    mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Prompt(ctx, "test depth and readonly constraints"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	if !strings.Contains(hostSpawnErr, "exceeds or violates parent sandbox") {
		t.Fatalf("expected readonly parent host-spawn rejection, got %q", hostSpawnErr)
	}
	if childSawSpawnTool.Load() {
		t.Fatal("depth=1 child must not receive spawn_subagent when MaxDepth=1")
	}
	if !childSawMCPRead.Load() || childSawMCPWrite.Load() {
		t.Fatalf("readonly child MCP inheritance wrong: ro=%v rw=%v", childSawMCPRead.Load(), childSawMCPWrite.Load())
	}

	// Also verify direct execSpawn depth enforcement when depth+1 > MaxDepth.
	deepTool := mgr.spawnTool(callerScope{agentID: "ro-child", depth: 1})
	if _, err := deepTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    999,
		Arguments: json.RawMessage(`{"id":"grand","prompt":"forbidden"}`),
	}); err == nil || !strings.Contains(err.Error(), "exceeds maxDepth") {
		t.Fatalf("expected hard maxDepth rejection, got %v", err)
	}
}

func TestMaxDepth2MaxConcurrency1NestedWaitAndSignalRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "nested.sqlite")

	var grandCalls atomic.Int32
	var childSteps atomic.Int32
	var rootSteps atomic.Int32
	var childGotGrandSummary atomic.Bool
	var rootGotChildSummary atomic.Bool

	grandCompletedBeforeInterrupt := make(chan struct{})
	var closeOnce sync.Once
	var sessionRef *durablesession.Session

	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		switch id.AgentID {
		case "grand":
			grandCalls.Add(1)
			closeOnce.Do(func() {
				close(grandCompletedBeforeInterrupt)
			})
			return stopTextReply("GRAND-RESULT-777"), nil
		case "child":
			if childSteps.Add(1) == 1 {
				return toolCallReply(makeToolBlock("gc1", "spawn_subagent", `{"id":"grand","prompt":"compute","wait":true}`)), nil
			}
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "gc1" && len(m.Content) > 0 {
					if strings.Contains(m.Content[0].Text, "GRAND-RESULT-777") {
						childGotGrandSummary.Store(true)
					}
				}
			}
			return stopTextReply("CHILD-WRAPPED-GRAND-777"), nil
		default:
			if rootSteps.Add(1) == 1 {
				return toolCallReply(makeToolBlock("rc1", "spawn_subagent", `{"id":"child","prompt":"delegate to grand","wait":true}`)), nil
			}
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "rc1" && len(m.Content) > 0 {
					if strings.Contains(m.Content[0].Text, "CHILD-WRAPPED-GRAND-777") {
						rootGotChildSummary.Store(true)
					}
				}
			}
			return stopTextReply("ROOT-ALL-DONE"), nil
		}
	})

	// Phase 1: Interrupt right after grandchild finishes its turn (before child wakes & delivers signal).
	mgr1 := NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 1, AllowedMode: codingtools.ModeReadOnly}),
		Provider:          prov,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "read-only",
		MaxDepth:          2,
	})
	s1, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "m",
		Tools:    mgr1.Tools(),
	}, mgr1.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	sessionRef = s1

	runCtx, cancelRun := context.WithCancel(ctx)
	promptDone := make(chan error, 1)
	go func() {
		promptDone <- s1.Prompt(runCtx, "nested 2-level with concurrency=1")
	}()

	select {
	case <-grandCompletedBeforeInterrupt:
	case <-time.After(8 * time.Second):
		t.Fatal("grandchild never ran under MaxConcurrency=1 (possible pool slot deadlock!)")
	}
	// Wait until the grandchild's submission is durably settled (a fixed sleep was
	// flaky under CI -race), then abruptly cancel & close before child finishes.
	settleDeadline := time.Now().Add(8 * time.Second)
	for {
		var settled bool
		if err := s1.Transaction(ctx, func(tx *durable.Tx) error {
			subs, err := tx.Submissions("grand")
			if err != nil {
				return err
			}
			settled = len(subs) > 0 && subs[len(subs)-1].Status.Terminal()
			return nil
		}); err != nil {
			t.Fatalf("inspect grand submission: %v", err)
		}
		if settled {
			break
		}
		if time.Now().After(settleDeadline) {
			t.Fatal("grandchild submission never settled before interrupt")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancelRun()
	<-promptDone
	if err := sessionRef.Close(); err != nil {
		t.Fatalf("s1 Close: %v", err)
	}

	// Phase 2: Reopen with MaxDepth=2, MaxConcurrency=1 and Resume.
	// Grandchild must NOT re-run (calls==1); signal must be delivered to child; grand -> child -> root settle!
	mgr2 := NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 1, AllowedMode: codingtools.ModeReadOnly}),
		Provider:          prov,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "read-only",
		MaxDepth:          2,
	})
	s2, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "m",
		Tools:    mgr2.Tools(),
	}, mgr2.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	resumeCtx, cancelResume := context.WithTimeout(ctx, 10*time.Second)
	defer cancelResume()
	if err := s2.Resume(resumeCtx); err != nil {
		t.Fatalf("s2 Resume: %v", err)
	}

	if got := grandCalls.Load(); got != 1 {
		t.Fatalf("expected grandchild model called exactly once across restart, got %d", got)
	}
	if !childGotGrandSummary.Load() || !rootGotChildSummary.Load() {
		t.Fatalf("expected grand -> child -> root propagation: childGot=%v rootGot=%v",
			childGotGrandSummary.Load(), rootGotChildSummary.Load())
	}
}

func TestUnifiedWriteDirectoryLeasesAliasesAndFileJournalRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	workDir := t.TempDir()
	dirA := filepath.Join(workDir, "dirA")
	dirB := filepath.Join(workDir, "dirB")
	if err := os.MkdirAll(dirA, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dirB, 0o755); err != nil {
		t.Fatal(err)
	}
	// Symlink alias pointing to dirA.
	linkA := filepath.Join(workDir, "linkA")
	if err := os.Symlink(dirA, linkA); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(t.TempDir(), "leases.sqlite")

	// 1. Subagent A writes dirA, Subagent B writes dirB concurrently (disjoint dirs -> BOTH succeed).
	// Also verify a writable child receives sandboxed bash and cannot access .sqlite files.
	var sawBashOnWritableChild atomic.Bool
	var childStepA, childStepB atomic.Int32
	childHoldGate := make(chan struct{})
	childEntered := make(chan struct{})

	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		switch id.AgentID {
		case "writerA":
			for _, spec := range req.Tools {
				if spec.Name == "bash" {
					sawBashOnWritableChild.Store(true)
				}
			}
			if childStepA.Add(1) == 1 {
				return toolCallReply(makeToolBlock("wa1", "edit", `{"path":"a.txt","content":"from-A"}`)), nil
			}
			return stopTextReply("A-wrote"), nil
		case "writerB":
			if childStepB.Add(1) == 1 {
				return toolCallReply(makeToolBlock("wb1", "edit", `{"path":"b.txt","content":"from-B"}`)), nil
			}
			return stopTextReply("B-wrote"), nil
		case "holder":
			close(childEntered)
			select {
			case <-childHoldGate:
				return stopTextReply("holder-done"), nil
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
		default:
			return stopTextReply("root-ok"), nil
		}
	})

	mgr := NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 4, AllowedMode: codingtools.ModeExecute}),
		Provider:          prov,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "danger-full-access",
		MaxDepth:          1,
	})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "m",
		Tools:    mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Wrap parent host tools with FileJournal + unified WriteLeases.
	parentJournal, err := filejournal.Open(workDir, filepath.Join(t.TempDir(), "parent-journal"))
	if err != nil {
		t.Fatal(err)
	}
	rawParentTools, err := codingtools.New(workDir, []string{"read", "edit", "bash"})
	if err != nil {
		t.Fatal(err)
	}
	parentTools := WrapParentTools(filejournal.Wrap(rawParentTools, parentJournal), mgr, workDir)
	toolByName := map[string]agent.Tool{}
	for _, tl := range parentTools {
		toolByName[tl.Spec().Name] = tl
	}

	// Case (1): Parent holds write lease on dirA -> child host spawn on dirA or linkA MUST be rejected.
	parentLease, err := mgr.AcquireWriteLease(ctx, "root", filepath.Join(dirA, "file.txt"))
	if err != nil {
		t.Fatalf("parent AcquireWriteLease: %v", err)
	}
	spawnTool := mgr.spawnTool(callerScope{})
	if _, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    100,
		Arguments: json.RawMessage(`{"id":"conflict1","prompt":"hi","sandbox":"workspace-write","work_dir":"dirA"}`),
	}); !errors.Is(err, ErrWriteLeaseConflict) {
		t.Fatalf("expected ErrWriteLeaseConflict when parent holds dirA, got %v", err)
	}
	// Symlink alias linkA -> dirA must also conflict!
	if _, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    101,
		Arguments: json.RawMessage(`{"id":"conflict2","prompt":"hi","sandbox":"workspace-write","work_dir":"linkA"}`),
	}); !errors.Is(err, ErrWriteLeaseConflict) {
		t.Fatalf("expected ErrWriteLeaseConflict on symlink alias linkA, got %v", err)
	}
	if err := mgr.ReleaseWriteLease(ctx, parentLease); err != nil {
		t.Fatal(err)
	}

	// Case (2): Active host child holds lease on dirA -> parent edit/bash/FileJournal Recover MUST conflict.
	if _, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    102,
		Arguments: json.RawMessage(`{"id":"holder","prompt":"hold","sandbox":"workspace-write","work_dir":"dirA","wait":false}`),
	}); err != nil {
		t.Fatalf("spawn holder: %v", err)
	}
	<-childEntered

	// Parent write inside dirA (and via symlink linkA) rejected.
	if _, err := toolByName["edit"].Execute(ctx, json.RawMessage(`{"path":"dirA/p.txt","content":"nope"}`), nil); !errors.Is(err, ErrWriteLeaseConflict) {
		t.Fatalf("expected parent write to dirA conflict, got %v", err)
	}
	if _, err := toolByName["edit"].Execute(ctx, json.RawMessage(`{"path":"linkA/p.txt","content":"nope"}`), nil); !errors.Is(err, ErrWriteLeaseConflict) {
		t.Fatalf("expected parent write via symlink linkA conflict, got %v", err)
	}
	// Parent bash occupies whole workDir -> conflicts with active host child in dirA.
	if _, err := toolByName["bash"].Execute(ctx, json.RawMessage(`{"command":"echo hi"}`), nil); !errors.Is(err, ErrWriteLeaseConflict) {
		t.Fatalf("expected parent bash conflict with active host child, got %v", err)
	}
	// Parent FileJournal Recover on dirA also goes through WriteLeases and conflicts!
	if ct, ok := toolByName["edit"].(containedTool); ok && ct.ToolRecovery() != nil {
		err := ct.ToolRecovery().Recover(ctx, durable.ToolIntent{
			Arguments:   json.RawMessage(`{"path":"dirA/p.txt","content":"x"}`),
			SnapshotRef: "dummy",
		})
		if !errors.Is(err, ErrWriteLeaseConflict) {
			t.Fatalf("expected FileJournal Recover to enforce WriteLeases, got %v", err)
		}
	} else {
		t.Fatal("wrapped parent write lost ToolRecovery")
	}

	// Disjoint dirB write by parent succeeds while holder holds dirA!
	if _, err := toolByName["edit"].Execute(ctx, json.RawMessage(`{"path":"dirB/parent.txt","content":"parent-ok"}`), nil); err != nil {
		t.Fatalf("disjoint parent write to dirB should succeed, got %v", err)
	}

	// Release holder and wait for it to settle.
	close(childHoldGate)
	waitDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(waitDeadline) {
		info, err := mgr.Inspect(ctx, "holder")
		if err == nil && len(info) == 1 && !info[0].Running {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Case (3): Two disjoint writable subagents (dirA and dirB) write concurrently and both succeed.
	execA, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    103,
		Arguments: json.RawMessage(`{"id":"writerA","prompt":"write a","sandbox":"workspace-write","work_dir":"dirA","wait":false}`),
	})
	if err != nil {
		t.Fatalf("spawn writerA: %v", err)
	}
	execB, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    104,
		Arguments: json.RawMessage(`{"id":"writerB","prompt":"write b","sandbox":"workspace-write","work_dir":"dirB","wait":false}`),
	})
	if err != nil {
		t.Fatalf("spawn writerB: %v", err)
	}
	_, _ = execA, execB
	waitWriters := time.Now().Add(5 * time.Second)
	for time.Now().Before(waitWriters) {
		infoA, errA := mgr.Inspect(ctx, "writerA")
		infoB, errB := mgr.Inspect(ctx, "writerB")
		if errA == nil && errB == nil && len(infoA) == 1 && len(infoB) == 1 && !infoA[0].Running && !infoB[0].Running {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !sawBashOnWritableChild.Load() {
		t.Fatal("writable subagent must receive sandboxed bash")
	}
	gotA, err := os.ReadFile(filepath.Join(dirA, "a.txt"))
	if err != nil || string(gotA) != "from-A" {
		t.Fatalf("dirA/a.txt mismatch: %q err=%v", string(gotA), err)
	}
	gotB, err := os.ReadFile(filepath.Join(dirB, "b.txt"))
	if err != nil || string(gotB) != "from-B" {
		t.Fatalf("dirB/b.txt mismatch: %q err=%v", string(gotB), err)
	}

	// Verify child host journal directory lives outside the writable workspace (under *.subagents/<id>.journal).
	entriesA, _ := os.ReadDir(dirA)
	for _, e := range entriesA {
		if strings.Contains(e.Name(), "journal") || strings.Contains(e.Name(), "sqlite") {
			t.Fatalf("subagent journal/sqlite leaked into workspace dirA: %s", e.Name())
		}
	}

	// Case (4): FileJournal single-file pre-image rollback recovery works cleanly when lease is free.
	targetFile := filepath.Join(dirB, "recover.txt")
	if err := os.WriteFile(targetFile, []byte("original-content"), 0o644); err != nil {
		t.Fatal(err)
	}
	recHooks := toolByName["edit"].(containedTool).ToolRecovery()
	snapRef, err := recHooks.Prepare(ctx, "k1", json.RawMessage(`{"path":"dirB/recover.txt","content":"corrupted"}`))
	if err != nil {
		t.Fatalf("FileJournal Prepare: %v", err)
	}
	// Simulate partial/corrupted write before crash.
	if err := os.WriteFile(targetFile, []byte("HALF-WRITTEN"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := recHooks.Recover(ctx, durable.ToolIntent{
		Arguments:   json.RawMessage(`{"path":"dirB/recover.txt","content":"corrupted"}`),
		SnapshotRef: snapRef,
	}); err != nil {
		t.Fatalf("FileJournal Recover: %v", err)
	}
	restored, _ := os.ReadFile(targetFile)
	if string(restored) != "original-content" {
		t.Fatalf("FileJournal Recover did not restore pre-image: got %q", string(restored))
	}
	recHooks.Cleanup(ctx, snapRef)
}

func TestCancelAbortCloseResumeAndLockFreeInspect(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "lifecycle.sqlite")
	tracePath := filepath.Join(t.TempDir(), "trace.jsonl")
	rec, err := trace.OpenRecorder(tracePath)
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Close()

	// Part A: Running child + concurrent lock-free inspect + cancel_subagent + immediate reopen consistency.
	child1Started := make(chan struct{})
	var child1Once sync.Once
	prov1 := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		if id.AgentID == "c-cancel" {
			child1Once.Do(func() { close(child1Started) })
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		}
		return stopTextReply("ok"), nil
	})
	mgr1 := NewTreeManager(TreeConfig{
		Pool:              NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider:          prov1,
		Model:             "m",
		WorkDir:           workDir,
		ParentSandboxMode: "danger-full-access",
		Trace:             rec,
	})
	s1, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov1,
		Model:    "m",
		Tools:    mgr1.Tools(),
	}, mgr1.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}

	if err := s1.Prompt(ctx, "start root conversation"); err != nil {
		t.Fatal(err)
	}

	spawnTool := mgr1.spawnTool(callerScope{})
	if _, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    201,
		Arguments: json.RawMessage(`{"id":"c-cancel","prompt":"block forever","sandbox":"workspace-write","wait":false}`),
	}); err != nil {
		t.Fatalf("spawn c-cancel: %v", err)
	}
	<-child1Started

	// Concurrent lock-free inspect while child DB holds .dura-owner.lock must succeed!
	inspected, err := InspectTree(ctx, dbPath, "c-cancel")
	if err != nil || len(inspected) != 1 || !inspected[0].Running {
		t.Fatalf("lock-free inspect failed while child running: %+v err=%v", inspected, err)
	}

	// Cancel running child -> stops runner, releases .dura-owner.lock, releases write lease.
	ids, err := mgr1.CancelSubtree(ctx, "c-cancel", "user requested cancel")
	if err != nil || len(ids) != 1 || ids[0] != "c-cancel" {
		t.Fatalf("CancelSubtree: ids=%v err=%v", ids, err)
	}
	// Write lease is released once the canceled child submission actually settles.
	var leaseKey string
	deadline := time.Now().Add(5 * time.Second)
	for {
		leaseKey, err = mgr1.AcquireWriteLease(ctx, "root", workDir)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected write lease released after canceled child settled, got %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = mgr1.ReleaseWriteLease(ctx, leaseKey)

	// Sending to a canceled subagent must fail.
	sendTool := mgr1.sendTool(callerScope{})
	if _, err := sendTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
		TaskID:    202,
		Arguments: json.RawMessage(`{"id":"c-cancel","prompt":"again"}`),
	}); err == nil || !strings.Contains(err.Error(), "canceled") {
		t.Fatalf("expected send to canceled subagent to fail, got %v", err)
	}

	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}

	// Immediately reopen and verify canceled state persisted consistently.
	reopenInspected, err := InspectTree(ctx, dbPath, "c-cancel")
	if err != nil || len(reopenInspected) != 1 || !reopenInspected[0].Cancelled || reopenInspected[0].Running {
		t.Fatalf("canceled state inconsistent after reopen: %+v err=%v", reopenInspected, err)
	}

	// Part B: Normal Close() preserves running subagent state and Resume() finishes it.
	dbPath2 := filepath.Join(t.TempDir(), "close-resume.sqlite")
	resumeChildStarted := make(chan struct{})
	var phase atomic.Int32
	var rootCallCount atomic.Int32
	prov2 := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		if id.AgentID == "resumable" {
			if phase.Load() == 0 {
				select {
				case <-resumeChildStarted:
				default:
					close(resumeChildStarted)
				}
				<-ctx.Done()
				return agent.Reply{}, ctx.Err()
			}
			return stopTextReply("resumed-cleanly"), nil
		}
		if rootCallCount.Add(1) == 1 {
			return toolCallReply(makeToolBlock("r1", "spawn_subagent", `{"id":"resumable","prompt":"work","wait":true}`)), nil
		}
		return stopTextReply("root-finished-after-close"), nil
	})
	mgr2 := NewTreeManager(TreeConfig{Provider: prov2, Model: "m", WorkDir: workDir, ParentSandboxMode: "danger-full-access"})
	s2, err := durablesession.OpenWithOptions(ctx, dbPath2, sdk.Config{
		Provider: prov2, Model: "m", Tools: mgr2.Tools(),
	}, mgr2.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	promptErrCh := make(chan error, 1)
	go func() {
		promptErrCh <- s2.Prompt(ctx, "start resumable child")
	}()
	<-resumeChildStarted
	// Normal Close() suspends active generation, drains child runner releasing lock, preserves state.
	if err := s2.Close(); err != nil {
		t.Fatalf("s2 Close: %v", err)
	}
	<-promptErrCh

	// Reopen and Resume -> child runs to completion and parent finishes!
	phase.Store(1)
	mgr3 := NewTreeManager(TreeConfig{Provider: prov2, Model: "m", WorkDir: workDir, ParentSandboxMode: "danger-full-access"})
	s3, err := durablesession.OpenWithOptions(ctx, dbPath2, sdk.Config{
		Provider: prov2, Model: "m", Tools: mgr3.Tools(),
	}, mgr3.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	if err := s3.Resume(ctx); err != nil {
		t.Fatalf("s3 Resume after clean Close: %v", err)
	}
	resInfo, err := InspectTree(ctx, dbPath2, "resumable")
	if err != nil || len(resInfo) != 1 || resInfo[0].LastStatus != "completed" || resInfo[0].LastSummary != "resumed-cleanly" {
		t.Fatalf("unexpected resumable child after Resume: %+v err=%v", resInfo, err)
	}

	// Part C: Parent Abort() cascades cancellation to active subagent and releases write lease.
	dbPath3 := filepath.Join(t.TempDir(), "abort-cascade.sqlite")
	abortChildStarted := make(chan struct{})
	var abortOnce sync.Once
	var rootAbortCalls atomic.Int32
	prov3 := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		id := agent.IdentityFromContext(ctx)
		if id.AgentID == "c-abort" {
			abortOnce.Do(func() { close(abortChildStarted) })
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		}
		if rootAbortCalls.Add(1) == 1 {
			return toolCallReply(makeToolBlock("a1", "spawn_subagent", `{"id":"c-abort","prompt":"hold","sandbox":"workspace-write","wait":true}`)), nil
		}
		return stopTextReply("aborted"), nil
	})
	mgr4 := NewTreeManager(TreeConfig{
		Pool:     NewPool(PoolConfig{MaxConcurrency: 2, AllowedMode: codingtools.ModeExecute}),
		Provider: prov3, Model: "m", WorkDir: workDir, ParentSandboxMode: "danger-full-access",
	})
	s4, err := durablesession.OpenWithOptions(ctx, dbPath3, sdk.Config{
		Provider: prov3, Model: "m", Tools: mgr4.Tools(),
	}, mgr4.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s4.Close()
	abortDone := make(chan error, 1)
	go func() {
		abortDone <- s4.Prompt(ctx, "spawn host and abort")
	}()
	<-abortChildStarted
	s4.Abort()
	if err := <-abortDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from parent Abort, got %v", err)
	}
	abortInfo, err := InspectTree(ctx, dbPath3, "c-abort")
	if err != nil || len(abortInfo) != 1 || !abortInfo[0].Cancelled || abortInfo[0].Running {
		t.Fatalf("expected c-abort canceled after parent Abort, got %+v err=%v", abortInfo, err)
	}
	if lk, err := mgr4.AcquireWriteLease(ctx, "root", workDir); err != nil {
		t.Fatalf("expected write lease released after parent Abort, got %v", err)
	} else {
		_ = mgr4.ReleaseWriteLease(ctx, lk)
	}

	report, err := inspect.Build(ctx, dbPath, tracePath)
	if err != nil {
		t.Fatal(err)
	}
	for _, conversation := range report.Conversations {
		if conversation.ID == "c-cancel" && slices.ContainsFunc(conversation.Events, func(ev trace.Event) bool {
			return ev.Kind == "subagent_cancel" && ev.SessionID == report.SessionID && ev.ConversationID == conversation.ID
		}) {
			return
		}
	}
	t.Fatal("inspect did not attach the cancellation to c-cancel")
}

func TestCancelVsCompleteRaceConsistency(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	workDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "race.sqlite")

	prov := providerFunc(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		time.Sleep(5 * time.Millisecond)
		return stopTextReply("fast-complete"), nil
	})
	mgr := NewTreeManager(TreeConfig{Provider: prov, Model: "m", WorkDir: workDir, ParentSandboxMode: "danger-full-access"})
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov, Model: "m", Tools: mgr.Tools(),
	}, mgr.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	spawnTool := mgr.spawnTool(callerScope{})
	for i := 1; i <= 5; i++ {
		id := fmt.Sprintf("race-%d", i)
		if _, err := spawnTool.ExecuteDurable(ctx, durabletool.ToolInvocation{
			TaskID:    durable.TaskID(500 + i),
			Arguments: json.RawMessage(fmt.Sprintf(`{"id":%q,"prompt":"go","wait":false}`, id)),
		}); err != nil {
			t.Fatalf("spawn %s: %v", id, err)
		}
		time.Sleep(time.Duration(i) * time.Millisecond)
		if _, err := mgr.CancelSubtree(ctx, id, "race cancel"); err != nil {
			t.Fatalf("cancel %s: %v", id, err)
		}
		info, err := InspectTree(ctx, dbPath, id)
		if err != nil || len(info) != 1 {
			t.Fatalf("inspect %s: %v", id, err)
		}
		if info[0].Running || !info[0].Cancelled {
			t.Fatalf("inconsistent post-cancel state for %s: %+v", id, info[0])
		}
		if info[0].LastStatus != "completed" && info[0].LastStatus != "canceled" {
			t.Fatalf("unexpected terminal status for %s: %+v", id, info[0])
		}
	}
}

func buildTestChildTools(t *testing.T, mgr *TreeManager, ctx context.Context, root *durablesession.Session, rec SubagentRecord, cfg TreeConfig) ([]agent.Tool, error) {
	t.Helper()
	tools, closeTools, err := mgr.buildChildToolsWithCloser(ctx, root, rec, cfg)
	if closeTools != nil {
		t.Cleanup(func() {
			if err := closeTools(); err != nil {
				t.Error(err)
			}
		})
	}
	return tools, err
}
