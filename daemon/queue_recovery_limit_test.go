package daemon

import (
	"context"
	"encoding/json"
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
)

type queueSlotBlockTool struct {
	phase   *atomic.Bool
	entered chan struct{}
}

func (t *queueSlotBlockTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        "block_tool",
		Description: "blocks the queue slot regression seed",
		Parameters:  json.RawMessage(`{"type":"object"}`),
	}
}
func (t *queueSlotBlockTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplaySafe }
func (t *queueSlotBlockTool) DurableToolVersion() string         { return "v1" }
func (t *queueSlotBlockTool) Execute(ctx context.Context, _ json.RawMessage, _ func(string)) ([]agent.Block, error) {
	if !t.phase.Load() {
		select {
		case t.entered <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return []agent.Block{{Type: "text", Text: "block tool done"}}, nil
}

func queueLastPromptText(req agent.Request) string {
	for i := len(req.Messages) - 1; i >= 0; i-- {
		for _, blk := range req.Messages[i].Content {
			if blk.Type == "text" {
				return blk.Text
			}
		}
	}
	return ""
}

func waitQueueTest(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestSupervisorQueueRecoverySharesGlobalConcurrencySlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	root, err := os.MkdirTemp("/tmp", "dura-qslot-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	dataDir := filepath.Join(root, "data")
	home := filepath.Join(root, "home")
	workA := filepath.Join(root, "work-a")
	workB := filepath.Join(root, "work-b")
	for _, dir := range []string{dataDir, home, workA, workB} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	var phase atomic.Bool
	var active, maxActive atomic.Int32
	var bCalls atomic.Int32
	enteredA := make(chan struct{}, 1)
	releaseA := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseA) }) }
	defer release()
	seedEntered := make(chan struct{}, 1)
	blockTool := &queueSlotBlockTool{phase: &phase, entered: seedEntered}
	provider := &recoveryPolicyProvider{fn: func(pctx context.Context, req agent.Request) (agent.Reply, error) {
		text := queueLastPromptText(req)
		if !phase.Load() {
			return agent.Reply{
				StopReason: "tool_use",
				Content: []agent.Block{{
					Type: "tool_call", ID: "call-block", Name: "block_tool", Arguments: json.RawMessage(`{}`),
				}},
			}, nil
		}
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer active.Add(-1)
		if strings.Contains(text, "task B") {
			bCalls.Add(1)
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "B done"}}, StopReason: "stop"}, nil
		}
		select {
		case enteredA <- struct{}{}:
		default:
		}
		select {
		case <-releaseA:
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "A done"}}, StopReason: "stop"}, nil
		case <-pctx.Done():
			return agent.Reply{}, pctx.Err()
		}
	}}

	// Seed task A in the exact crash-recovery shape: a running source=queue
	// event plus an active supervised_run whose session still has a live
	// generation (parked on an interrupted tool intent).
	prep := &Daemon{cfg: Config{DataDir: dataDir}}
	store, err := OpenStore(ctx, filepath.Join(dataDir, DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	evAID := "ev-A"
	sessionID, sessionDB, journalDir := prep.deriveQueuePaths(evAID, workA)
	if _, err := store.EnqueueEvent(ctx, QueueEvent{
		ID: evAID, CWD: workA, Prompt: "task A", ExecMode: "danger-full-access",
	}); err != nil {
		t.Fatal(err)
	}
	evA, claimed, err := store.ClaimNextQueuedEvent(ctx, prep.deriveQueuePaths)
	if err != nil || !claimed || evA.SessionID != sessionID || evA.SessionDB != sessionDB || evA.JournalDir != journalDir {
		t.Fatalf("claim A: claimed=%v ev=%+v err=%v", claimed, evA, err)
	}
	if err := os.MkdirAll(filepath.Dir(evA.SessionDB), 0o700); err != nil {
		t.Fatal(err)
	}
	seedSession, err := durablesession.Open(ctx, evA.SessionDB, sdk.Config{
		CWD: workA, Model: "test-model", Provider: provider, Tools: []agent.Tool{blockTool},
	})
	if err != nil {
		t.Fatal(err)
	}
	seedDone := make(chan error, 1)
	go func() {
		seedDone <- seedSession.PromptMessageWithKey(ctx, evA.ID, agent.Message{
			Role: "user", Content: []agent.Block{{Type: "text", Text: "task A"}},
		})
	}()
	select {
	case <-seedEntered:
	case <-ctx.Done():
		t.Fatal("seed tool did not start")
	}
	if err := seedSession.Close(); err != nil {
		t.Fatalf("close seed session: %v", err)
	}
	select {
	case <-seedDone:
	case <-ctx.Done():
		t.Fatal("seed prompt did not stop on close")
	}
	if live, err := durable.HasLiveTasks(ctx, evA.SessionDB); err != nil || !live {
		t.Fatalf("seed session has no live tasks: live=%v err=%v", live, err)
	}
	if err := store.UpsertSupervisedRun(ctx, SupervisedRun{
		SessionID: evA.SessionID, SessionDB: evA.SessionDB, JournalDir: evA.JournalDir,
		CWD: workA, Source: "queue", State: RunStateActive, Model: "test-model",
		ActiveExecMode: "danger-full-access",
		BaseTurnKey:    evA.ID, ActiveAttemptKey: evA.ID,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	phase.Store(true)

	factory := NewStandardSessionFactory(StandardFactoryConfig{
		HomeDir: home, DataDir: dataDir,
		Provider: provider, Model: "test-model",
		DefaultSandboxMode: "danger-full-access",
		ExtraTools:         []agent.Tool{blockTool},
	})
	d, err := Start(ctx, Config{
		DataDir: dataDir, HomeDir: home, DefaultCWD: workA,
		Model: "test-model", DefaultSandboxMode: "danger-full-access",
		SessionFactory: factory, TickInterval: 20 * time.Millisecond,
		DisableMemoryLoops: true, MaxConcurrentQueueWorkers: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		release()
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-enteredA:
	case <-ctx.Done():
		t.Fatal("supervisor did not resume task A")
	}
	if got := d.queueSlotsInUse(); got != 1 {
		t.Fatalf("queue slots in use while supervisor resumed A = %d, want 1", got)
	}
	if _, err := d.Store().EnqueueEvent(ctx, QueueEvent{
		ID: "ev-B", CWD: workB, Prompt: "task B", ExecMode: "danger-full-access",
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if got := bCalls.Load(); got != 0 {
		t.Fatalf("task B started while task A held the only queue slot")
	}
	if got := maxActive.Load(); got > 1 {
		t.Fatalf("peak concurrency while A active = %d, want <= 1", got)
	}
	evB, ok, err := d.Store().GetQueueEvent(ctx, "ev-B")
	if err != nil || !ok || evB.Status != QueueStatusQueued {
		t.Fatalf("task B status while A active = %+v ok=%v err=%v, want queued", evB, ok, err)
	}
	release()
	waitQueueTest(t, 8*time.Second, "task B completed after A released the queue slot", func() bool {
		evB, ok, err := d.Store().GetQueueEvent(ctx, "ev-B")
		if err != nil || !ok || evB.Status != QueueStatusCompleted {
			return false
		}
		evA, ok, err := d.Store().GetQueueEvent(ctx, "ev-A")
		return err == nil && ok && evA.Status == QueueStatusCompleted
	})
	if got := bCalls.Load(); got != 1 {
		t.Fatalf("task B provider calls = %d, want 1", got)
	}
	if got := maxActive.Load(); got > 1 {
		t.Fatalf("peak queue concurrency = %d, want <= 1", got)
	}
}

func TestQueueEventHandsOffDetachedBackgroundSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	root, err := os.MkdirTemp("/tmp", "dura-qbg-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	dataDir := filepath.Join(root, "data")
	home := filepath.Join(root, "home")
	workA := filepath.Join(root, "work-a")
	workB := filepath.Join(root, "work-b")
	for _, dir := range []string{dataDir, home, workA, workB} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	childEntered := make(chan struct{}, 1)
	releaseChild := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseChild) }) }
	defer release()
	var childCanceled atomic.Bool
	var bCalls atomic.Int32
	provider := &recoveryPolicyProvider{fn: func(pctx context.Context, req agent.Request) (agent.Reply, error) {
		if id := agent.IdentityFromContext(pctx).AgentID; id != "" && id != "root" {
			select {
			case childEntered <- struct{}{}:
			default:
			}
			select {
			case <-releaseChild:
				return agent.Reply{Content: []agent.Block{{Type: "text", Text: "child ok"}}, StopReason: "stop"}, nil
			case <-pctx.Done():
				childCanceled.Store(true)
				return agent.Reply{}, pctx.Err()
			}
		}
		last := req.Messages[len(req.Messages)-1]
		if last.Role == "tool" {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "A done"}}, StopReason: "stop"}, nil
		}
		prompt := queueLastPromptText(req)
		if strings.Contains(prompt, "task B") {
			bCalls.Add(1)
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "B done"}}, StopReason: "stop"}, nil
		}
		return agent.Reply{
			StopReason: "tool_use",
			Content: []agent.Block{{
				Type: "tool_call", ID: "spawn-bg", Name: "spawn_subagent",
				Arguments: json.RawMessage(`{"id":"worker","prompt":"child probe","wait":false}`),
			}},
		}, nil
	}}
	factory := NewStandardSessionFactory(StandardFactoryConfig{
		HomeDir: home, DataDir: dataDir,
		Provider: provider, Model: "test-model",
		DefaultSandboxMode: "danger-full-access",
		EnableSubagents:    true, EnableSubagentsSet: true,
		SandboxRunnerFactory: func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return noopRunner{}, nil
		},
	})
	d, err := Start(ctx, Config{
		DataDir: dataDir, HomeDir: home, DefaultCWD: workA,
		Model: "test-model", DefaultSandboxMode: "danger-full-access",
		SessionFactory: factory, TickInterval: 20 * time.Millisecond,
		DisableMemoryLoops: true, MaxConcurrentQueueWorkers: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		release()
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()
	if _, err := d.Store().EnqueueEvent(ctx, QueueEvent{
		ID: "ev-A", CWD: workA, Prompt: "task A", ExecMode: "danger-full-access",
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-childEntered:
	case <-ctx.Done():
		t.Fatal("background child for task A did not start")
	}
	waitQueueTest(t, 5*time.Second, "task A queue event settled while background child still runs", func() bool {
		ev, ok, err := d.Store().GetQueueEvent(ctx, "ev-A")
		return err == nil && ok && ev.Status == QueueStatusCompleted
	})
	time.Sleep(250 * time.Millisecond)
	if childCanceled.Load() {
		t.Fatal("executeQueueEvent closed task A session while its background child was running")
	}
	if got := d.queueSlotsInUse(); got != 1 {
		t.Fatalf("queue slots in use while task A background work is live = %d, want 1", got)
	}
	if _, err := d.Store().EnqueueEvent(ctx, QueueEvent{
		ID: "ev-B", CWD: workB, Prompt: "task B", ExecMode: "danger-full-access",
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if got := bCalls.Load(); got != 0 {
		t.Fatalf("task B started while task A background work still held the only queue slot")
	}
	if got := d.queueSlotsInUse(); got != 1 {
		t.Fatalf("queue slots in use before task A background finishes = %d, want 1", got)
	}
	evB, ok, err := d.Store().GetQueueEvent(ctx, "ev-B")
	if err != nil || !ok || evB.Status != QueueStatusQueued {
		t.Fatalf("task B status while task A background is live = %+v ok=%v err=%v, want queued", evB, ok, err)
	}
	release()
	waitQueueTest(t, 10*time.Second, "task B completes after task A background releases the queue slot", func() bool {
		evB, ok, err := d.Store().GetQueueEvent(ctx, "ev-B")
		if err != nil || !ok || evB.Status != QueueStatusCompleted {
			return false
		}
		return true
	})
	if got := bCalls.Load(); got != 1 {
		t.Fatalf("task B provider calls = %d, want 1", got)
	}
	if childCanceled.Load() {
		t.Fatal("task A background child was canceled instead of completing after release")
	}
}
