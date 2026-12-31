package daemon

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
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/internal/policy"
)

type loopTestProvider struct {
	fn func(ctx context.Context, req agent.Request) (string, error)
}

func (p loopTestProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	text, err := p.fn(ctx, req)
	if err != nil {
		return agent.Reply{}, err
	}
	blk := agent.Block{Type: "text", Text: text}
	if emit != nil {
		if eErr := emit(blk); eErr != nil {
			return agent.Reply{}, eErr
		}
	}
	return agent.Reply{
		Content:    []agent.Block{blk},
		StopReason: "end_turn",
	}, nil
}

type trackingSessionFactory struct {
	inner SessionFactory

	mu          sync.Mutex
	openCount   int
	totalOpens  int
	openedIDs   []string
	promptTexts []string
}

func (f *trackingSessionFactory) Unwrap() SessionFactory { return f.inner }

func (f *trackingSessionFactory) OpenSession(ctx context.Context, params SessionOpenParams) (ManagedSession, error) {
	sess, err := f.inner.OpenSession(ctx, params)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.openCount++
	f.totalOpens++
	f.openedIDs = append(f.openedIDs, params.SessionID)
	f.mu.Unlock()
	return &trackingManagedSession{ManagedSession: sess, parent: f}, nil
}

func (f *trackingSessionFactory) BuildToolCatalog(ctx context.Context, params SessionOpenParams) ([]agent.Tool, func() error, error) {
	return f.inner.BuildToolCatalog(ctx, params)
}

func (f *trackingSessionFactory) OpenCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.openCount
}

func (f *trackingSessionFactory) TotalOpens() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.totalOpens
}

func (f *trackingSessionFactory) OpenedIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.openedIDs)
}

func (f *trackingSessionFactory) Prompts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.promptTexts)
}

type trackingManagedSession struct {
	ManagedSession
	parent    *trackingSessionFactory
	closeOnce sync.Once
}

func (s *trackingManagedSession) PromptMessageWithKey(ctx context.Context, turnKey string, msg agent.Message) error {
	var parts []string
	for _, blk := range msg.Content {
		if blk.Type == "text" {
			parts = append(parts, blk.Text)
		}
	}
	s.parent.mu.Lock()
	s.parent.promptTexts = append(s.parent.promptTexts, strings.Join(parts, "\n"))
	s.parent.mu.Unlock()
	return s.ManagedSession.PromptMessageWithKey(ctx, turnKey, msg)
}

func (s *trackingManagedSession) Close() error {
	err := s.ManagedSession.Close()
	s.closeOnce.Do(func() {
		s.parent.mu.Lock()
		s.parent.openCount--
		s.parent.mu.Unlock()
	})
	return err
}

type stubVerifyRunner struct {
	run func(ctx context.Context, cwd, command string, timeout time.Duration) (codingtools.CommandResult, error)
}

func (r stubVerifyRunner) Kind() string { return "stub-sandbox" }

func (r stubVerifyRunner) Run(ctx context.Context, cwd, command string, timeout time.Duration, _ func(string)) (codingtools.CommandResult, error) {
	return r.run(ctx, cwd, command, timeout)
}

func (r stubVerifyRunner) Close() error { return nil }

type loopTestEnv struct {
	homeDir string
	dataDir string
	workDir string
}

func newLoopTestEnv(t *testing.T) loopTestEnv {
	t.Helper()
	base := t.TempDir()
	homeDir := filepath.Join(base, "home")
	workDir := filepath.Join(base, "work")
	memDir := filepath.Join(base, "memory")
	for _, dir := range []string{homeDir, workDir, memDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	// Keep Unix socket path short on macOS (<104 bytes) while staying isolated.
	dataDir, err := os.MkdirTemp("/tmp", "dura-loop-*")
	if err != nil {
		t.Fatalf("mkdirtemp dataDir: %v", err)
	}
	t.Cleanup(func() {
		if rmErr := os.RemoveAll(dataDir); rmErr != nil {
			t.Logf("cleanup dataDir %s: %v", dataDir, rmErr)
		}
	})
	t.Setenv("HOME", homeDir)
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", memDir)
	return loopTestEnv{homeDir: homeDir, dataDir: dataDir, workDir: workDir}
}

func startLoopTestDaemon(
	t *testing.T,
	env loopTestEnv,
	provFn func(ctx context.Context, req agent.Request) (string, error),
	sandboxRunner func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error),
) (*Daemon, *trackingSessionFactory) {
	t.Helper()
	ctx := t.Context()
	if sandboxRunner == nil {
		sandboxRunner = func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return stubVerifyRunner{
				run: func(_ context.Context, _, _ string, _ time.Duration) (codingtools.CommandResult, error) {
					return codingtools.CommandResult{ExitObserved: true, ExitCode: 0}, nil
				},
			}, nil
		}
	}
	stdFactory := NewStandardSessionFactory(StandardFactoryConfig{
		HomeDir:              filepath.Join(env.homeDir, ".dura"),
		DataDir:              env.dataDir,
		Provider:             loopTestProvider{fn: provFn},
		Model:                "fake-loop-model",
		SandboxRunnerFactory: sandboxRunner,
	})
	tracker := &trackingSessionFactory{inner: stdFactory}
	d, err := Start(ctx, Config{
		DataDir:        env.dataDir,
		HomeDir:        filepath.Join(env.homeDir, ".dura"),
		DefaultCWD:     env.workDir,
		Model:          "fake-loop-model",
		SessionFactory: tracker,
		TickInterval:   time.Hour,
		// Step-by-step TickLoops and manual ClaimNextDueLoop / ClaimNextQueuedEvent
		// tests invoke ticks explicitly rather than racing background scheduler loops.
		TestHooks: TestHooks{
			DisableAutoLoopTick:      true,
			DisableAutoSchedulerTick: true,
		},
	})
	if err != nil {
		t.Fatalf("Start daemon: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := d.Close(); closeErr != nil {
			t.Errorf("close daemon: %v", closeErr)
		}
	})
	if err := d.Store().EnsureLoopsSchema(ctx); err != nil {
		t.Fatalf("EnsureLoopsSchema: %v", err)
	}
	return d, tracker
}

func waitLoopCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestDurableLoop_SameSessionVerifyFeedbackAndZeroMemoryParking(t *testing.T) {
	ctx := t.Context()
	env := newLoopTestEnv(t)

	var tickNum atomic.Int32
	var verifyCalls atomic.Int32
	d, tracker := startLoopTestDaemon(t, env,
		func(_ context.Context, _ agent.Request) (string, error) {
			n := tickNum.Add(1)
			return fmt.Sprintf("agent-attempt-%d", n), nil
		},
		func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return stubVerifyRunner{
				run: func(_ context.Context, _, _ string, _ time.Duration) (codingtools.CommandResult, error) {
					if verifyCalls.Add(1) == 1 {
						return codingtools.CommandResult{
							Output:       "FAIL TestWidget: expected 42 got 0",
							ExitObserved: true,
							ExitCode:     1,
						}, nil
					}
					return codingtools.CommandResult{
						Output:       "PASS",
						ExitObserved: true,
						ExitCode:     0,
					}, nil
				},
			}, nil
		},
	)

	loop, err := d.CreateLoop(ctx, DurableLoop{
		ID:          "goal-same-sess",
		Name:        "fix widget",
		TriggerKind: LoopTriggerImmediate,
		Scope:       LoopScopeSameSession,
		CWD:         env.workDir,
		Prompt:      "Fix widget tests",
		ExecMode:    string(policy.SandboxWorkspaceWrite),
		VerifyCmd:   "go test ./...",
		MaxRuns:     5,
	})
	if err != nil {
		t.Fatalf("CreateLoop: %v", err)
	}
	if loop.State != LoopStateSleeping {
		t.Fatalf("initial state = %q, want %q", loop.State, LoopStateSleeping)
	}

	// Tick 1: fails verify_cmd -> returns to sleeping with 0 open session handles.
	d.TickLoops(ctx)
	waitLoopCondition(t, 5*time.Second, "tick 1 parked sleeping with verify failure", func() bool {
		got, ok, getErr := d.Store().GetLoop(ctx, loop.ID)
		return getErr == nil && ok && got.State == LoopStateSleeping && got.RunCount == 1
	})
	if got := tracker.OpenCount(); got != 0 {
		t.Fatalf("expected 0 open session handles while parked after tick 1, got %d", got)
	}
	afterTick1, ok, err := d.Store().GetLoop(ctx, loop.ID)
	if err != nil || !ok {
		t.Fatalf("GetLoop after tick 1: ok=%v err=%v", ok, err)
	}
	if !strings.Contains(afterTick1.LastVerifyOutput, "FAIL TestWidget: expected 42 got 0") {
		t.Fatalf("unexpected LastVerifyOutput: %q", afterTick1.LastVerifyOutput)
	}
	if afterTick1.SessionID == "" {
		t.Fatal("expected SessionID assigned on tick 1")
	}

	// Wait for immediate backoff to elapse, then Tick 2 -> verify_cmd passes -> completed!
	waitLoopCondition(t, 5*time.Second, "tick 2 completed", func() bool {
		d.TickLoops(ctx)
		got, ok, getErr := d.Store().GetLoop(ctx, loop.ID)
		return getErr == nil && ok && got.State == LoopStateCompleted
	})

	afterTick2, ok, err := d.Store().GetLoop(ctx, loop.ID)
	if err != nil || !ok {
		t.Fatalf("GetLoop after tick 2: ok=%v err=%v", ok, err)
	}
	if afterTick2.RunCount != 2 {
		t.Fatalf("RunCount = %d, want 2", afterTick2.RunCount)
	}
	if afterTick2.SessionID != afterTick1.SessionID {
		t.Fatalf("same_session changed session_id: tick1=%q tick2=%q", afterTick1.SessionID, afterTick2.SessionID)
	}
	if got := tracker.OpenCount(); got != 0 {
		t.Fatalf("expected 0 open session handles after completion, got %d", got)
	}
	prompts := tracker.Prompts()
	if len(prompts) != 2 {
		t.Fatalf("expected 2 prompts, got %d", len(prompts))
	}
	if !strings.Contains(prompts[1], "[Previous verification command failed]") ||
		!strings.Contains(prompts[1], "FAIL TestWidget: expected 42 got 0") {
		t.Fatalf("tick 2 prompt missing verify failure feedback:\n%s", prompts[1])
	}
}

func TestDurableLoop_MaxRunsEnforcement(t *testing.T) {
	ctx := t.Context()
	env := newLoopTestEnv(t)

	d, tracker := startLoopTestDaemon(t, env,
		func(_ context.Context, _ agent.Request) (string, error) { return "done", nil },
		func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return stubVerifyRunner{
				run: func(_ context.Context, _, _ string, _ time.Duration) (codingtools.CommandResult, error) {
					return codingtools.CommandResult{
						Output:       "still failing",
						ExitObserved: true,
						ExitCode:     1,
					}, nil
				},
			}, nil
		},
	)

	// Subcase A: with verify_cmd always failing -> stops at max_runs with state=failed.
	workA := filepath.Join(env.workDir, "a")
	workB := filepath.Join(env.workDir, "b")
	for _, dir := range []string{workA, workB} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	loopFail, err := d.CreateLoop(ctx, DurableLoop{
		ID:          "loop-max-fail",
		TriggerKind: LoopTriggerImmediate,
		Scope:       LoopScopeSameSession,
		CWD:         workA,
		Prompt:      "keep trying",
		VerifyCmd:   "false",
		MaxRuns:     2,
	})
	if err != nil {
		t.Fatalf("CreateLoop(fail): %v", err)
	}

	// Subcase B: without verify_cmd -> stops at max_runs with state=completed.
	loopOK, err := d.CreateLoop(ctx, DurableLoop{
		ID:          "loop-max-ok",
		TriggerKind: LoopTriggerImmediate,
		Scope:       LoopScopeSameSession,
		CWD:         workB,
		Prompt:      "run twice",
		MaxRuns:     2,
	})
	if err != nil {
		t.Fatalf("CreateLoop(ok): %v", err)
	}

	waitLoopCondition(t, 5*time.Second, "both max_runs loops reach terminal state", func() bool {
		d.TickLoops(ctx)
		a, okA, _ := d.Store().GetLoop(ctx, loopFail.ID)
		b, okB, _ := d.Store().GetLoop(ctx, loopOK.ID)
		return okA && okB && IsTerminalLoopState(a.State) && IsTerminalLoopState(b.State)
	})

	gotFail, _, _ := d.Store().GetLoop(ctx, loopFail.ID)
	if gotFail.State != LoopStateFailed || gotFail.RunCount != 2 {
		t.Fatalf("gotFail = state:%s runCount:%d, want failed/2", gotFail.State, gotFail.RunCount)
	}
	if !strings.Contains(gotFail.LastError, "max_runs") {
		t.Fatalf("gotFail.LastError = %q, want max_runs explanation", gotFail.LastError)
	}

	gotOK, _, _ := d.Store().GetLoop(ctx, loopOK.ID)
	if gotOK.State != LoopStateCompleted || gotOK.RunCount != 2 {
		t.Fatalf("gotOK = state:%s runCount:%d, want completed/2", gotOK.State, gotOK.RunCount)
	}
	if got := tracker.OpenCount(); got != 0 {
		t.Fatalf("expected 0 open sessions after terminal states, got %d", got)
	}
}

func TestDurableLoop_ScheduleFreshSession(t *testing.T) {
	ctx := t.Context()
	env := newLoopTestEnv(t)

	d, tracker := startLoopTestDaemon(t, env,
		func(_ context.Context, _ agent.Request) (string, error) { return "scheduled-ok", nil },
		nil,
	)

	past := formatTS(time.Now().UTC().Add(-time.Minute))
	cronLoop, err := d.CreateLoop(ctx, DurableLoop{
		ID:          "sched-cron",
		TriggerKind: LoopTriggerSchedule,
		Schedule:    "*/15 * * * *",
		Scope:       LoopScopeFreshSession,
		CWD:         env.workDir,
		Prompt:      "periodic health check",
		NextRunAt:   past,
	})
	if err != nil {
		t.Fatalf("CreateLoop(cron): %v", err)
	}

	// Tick 1 executes immediately because NextRunAt is in the past.
	d.TickLoops(ctx)
	waitLoopCondition(t, 5*time.Second, "cron loop tick 1 settled sleeping", func() bool {
		got, ok, _ := d.Store().GetLoop(ctx, cronLoop.ID)
		return ok && got.State == LoopStateSleeping && got.RunCount == 1
	})
	if tracker.OpenCount() != 0 {
		t.Fatalf("expected 0 open sessions after cron tick 1, got %d", tracker.OpenCount())
	}
	after1, _, _ := d.Store().GetLoop(ctx, cronLoop.ID)
	next1, err := time.Parse(time.RFC3339Nano, after1.NextRunAt)
	if err != nil {
		t.Fatalf("parse NextRunAt %q: %v", after1.NextRunAt, err)
	}
	if !next1.After(time.Now().UTC().Add(-time.Second)) || next1.Minute()%15 != 0 {
		t.Fatalf("unexpected cron NextRunAt %v (expected future 15-min boundary)", next1)
	}

	// Simulate next schedule window arriving by backdating NextRunAt and running Tick 2.
	if _, err := d.Store().db.ExecContext(ctx, `UPDATE durable_loops SET next_run_at = ? WHERE id = ?`, past, cronLoop.ID); err != nil {
		t.Fatalf("backdate next_run_at: %v", err)
	}
	d.TickLoops(ctx)
	waitLoopCondition(t, 5*time.Second, "cron loop tick 2 settled sleeping", func() bool {
		got, ok, _ := d.Store().GetLoop(ctx, cronLoop.ID)
		return ok && got.State == LoopStateSleeping && got.RunCount == 2
	})
	after2, _, _ := d.Store().GetLoop(ctx, cronLoop.ID)
	if after2.SessionID == after1.SessionID {
		t.Fatalf("fresh_session reused session_id %q across ticks", after2.SessionID)
	}
	if tracker.OpenCount() != 0 {
		t.Fatalf("expected 0 open sessions after cron tick 2, got %d", tracker.OpenCount())
	}

	// Also verify @every schedule loop advances cleanly.
	everyWork := filepath.Join(env.workDir, "every")
	if err := os.MkdirAll(everyWork, 0o700); err != nil {
		t.Fatal(err)
	}
	everyLoop, err := d.CreateLoop(ctx, DurableLoop{
		ID:          "sched-every",
		TriggerKind: LoopTriggerSchedule,
		Schedule:    "@every 10m",
		Scope:       LoopScopeFreshSession,
		CWD:         everyWork,
		Prompt:      "every 10m check",
		NextRunAt:   past,
	})
	if err != nil {
		t.Fatalf("CreateLoop(@every): %v", err)
	}
	d.TickLoops(ctx)
	waitLoopCondition(t, 5*time.Second, "@every loop tick 1 settled", func() bool {
		got, ok, _ := d.Store().GetLoop(ctx, everyLoop.ID)
		return ok && got.State == LoopStateSleeping && got.RunCount == 1
	})
}

func TestDurableLoop_SignalParkingIdempotencyAndMidTickSignalRace(t *testing.T) {
	ctx := t.Context()
	env := newLoopTestEnv(t)

	tick2Started := make(chan struct{})
	releaseTick2 := make(chan struct{})
	var callNum atomic.Int32

	d, tracker := startLoopTestDaemon(t, env,
		func(_ context.Context, _ agent.Request) (string, error) {
			n := callNum.Add(1)
			if n == 2 {
				close(tick2Started)
				<-releaseTick2
			}
			return fmt.Sprintf("handled-%d", n), nil
		},
		nil,
	)

	loop, err := d.CreateLoop(ctx, DurableLoop{
		ID:            "sig-webhook",
		TriggerKind:   LoopTriggerSignal,
		Scope:         LoopScopeSameSession,
		CWD:           env.workDir,
		Prompt:        "Handle incoming webhook",
		WebhookSecret: "super-secret-hmac-key",
	})
	if err != nil {
		t.Fatalf("CreateLoop(signal): %v", err)
	}
	if loop.State != LoopStateWaitingSignal {
		t.Fatalf("initial signal loop state = %q, want %q", loop.State, LoopStateWaitingSignal)
	}

	// Verify WebhookSecret is NEVER leaked in JSON serialization.
	rawJSON, err := json.Marshal(loop)
	if err != nil {
		t.Fatalf("json.Marshal(loop): %v", err)
	}
	if strings.Contains(string(rawJSON), "super-secret-hmac-key") {
		t.Fatalf("WebhookSecret leaked in JSON: %s", string(rawJSON))
	}
	if !strings.Contains(string(rawJSON), `"hasWebhookSecret":true`) {
		t.Fatalf("expected hasWebhookSecret:true in JSON: %s", string(rawJSON))
	}

	// Tick before any signal -> 0 ticks run, 0 sessions opened.
	d.TickLoops(ctx)
	if tracker.TotalOpens() != 0 {
		t.Fatalf("expected 0 session opens before signal, got %d", tracker.TotalOpens())
	}

	// Oversized payload is rejected.
	if _, err := d.SignalLoop(ctx, loop.ID, "too-big", strings.Repeat("x", MaxLoopPayloadBytes+1)); !errors.Is(err, ErrLoopPayloadTooLarge) {
		t.Fatalf("expected ErrLoopPayloadTooLarge, got %v", err)
	}

	// Signal 1 with idempotency key "k1".
	res1, err := d.SignalLoop(ctx, loop.ID, "k1", `{"event":"pr_opened","num":1}`)
	if err != nil || !res1.Accepted || res1.Duplicate {
		t.Fatalf("SignalLoop(k1) = %+v err=%v", res1, err)
	}
	d.TickLoops(ctx)
	waitLoopCondition(t, 5*time.Second, "signal tick 1 completed and returned to waiting_signal", func() bool {
		got, ok, _ := d.Store().GetLoop(ctx, loop.ID)
		return ok && got.State == LoopStateWaitingSignal && got.RunCount == 1 && !got.SignalPending
	})
	if tracker.OpenCount() != 0 {
		t.Fatalf("expected 0 open sessions after signal tick 1, got %d", tracker.OpenCount())
	}

	// Duplicate idempotency key "k1" -> duplicate=true, does NOT wake loop.
	dupRes, err := d.SignalLoop(ctx, loop.ID, "k1", `{"event":"pr_opened","num":1}`)
	if err != nil || dupRes.Accepted || !dupRes.Duplicate {
		t.Fatalf("duplicate SignalLoop(k1) = %+v err=%v", dupRes, err)
	}
	d.TickLoops(ctx)
	gotAfterDup, _, _ := d.Store().GetLoop(ctx, loop.ID)
	if gotAfterDup.RunCount != 1 || gotAfterDup.SignalPending {
		t.Fatalf("duplicate signal should not wake loop: %+v", gotAfterDup)
	}

	// Mid-tick signal race: send k2 -> starts tick 2 (blocks on releaseTick2) ->
	// while tick 2 is active, send k3 -> release tick 2 -> k3 MUST NOT be dropped
	// and MUST trigger tick 3!
	res2, err := d.SignalLoop(ctx, loop.ID, "k2", `{"event":"push","seq":2}`)
	if err != nil || !res2.Accepted {
		t.Fatalf("SignalLoop(k2) = %+v err=%v", res2, err)
	}
	d.TickLoops(ctx)
	<-tick2Started

	res3, err := d.SignalLoop(ctx, loop.ID, "k3", `{"event":"push","seq":3}`)
	if err != nil || !res3.Accepted {
		t.Fatalf("SignalLoop(k3 while tick 2 active) = %+v err=%v", res3, err)
	}
	close(releaseTick2)

	// Wait for tick 2 to settle; signal_pending must STILL be true for k3!
	waitLoopCondition(t, 5*time.Second, "tick 2 settled with k3 still pending", func() bool {
		got, ok, _ := d.Store().GetLoop(ctx, loop.ID)
		return ok && got.State == LoopStateWaitingSignal && got.RunCount == 2 && got.SignalPending
	})

	// Next TickLoops picks up k3 and executes tick 3!
	d.TickLoops(ctx)
	waitLoopCondition(t, 5*time.Second, "tick 3 processed k3", func() bool {
		got, ok, _ := d.Store().GetLoop(ctx, loop.ID)
		return ok && got.State == LoopStateWaitingSignal && got.RunCount == 3 && !got.SignalPending
	})
	if tracker.OpenCount() != 0 {
		t.Fatalf("expected 0 open sessions after tick 3, got %d", tracker.OpenCount())
	}
	prompts := tracker.Prompts()
	if len(prompts) != 3 {
		t.Fatalf("expected 3 prompts, got %d", len(prompts))
	}
	if !strings.Contains(prompts[2], `{"event":"push","seq":3}`) {
		t.Fatalf("tick 3 prompt missing mid-tick signal payload k3:\n%s", prompts[2])
	}
}

func TestDurableLoop_PauseResumeDeleteAndPerCWDSerialization(t *testing.T) {
	ctx := t.Context()
	env := newLoopTestEnv(t)

	blockFirst := make(chan struct{})
	firstStarted := make(chan struct{})
	var firstEntered atomic.Bool

	d, _ := startLoopTestDaemon(t, env,
		func(_ context.Context, _ agent.Request) (string, error) {
			if firstEntered.CompareAndSwap(false, true) {
				close(firstStarted)
				<-blockFirst
			}
			return "ok", nil
		},
		nil,
	)

	// 1. Per-CWD serialization with event_queue: a running event_queue row on
	// env.workDir must block claiming a due loop on the same CWD.
	if _, err := d.Store().EnqueueEvent(ctx, QueueEvent{
		ID: "ev-block-cwd", CWD: env.workDir, Prompt: "queue work",
	}); err != nil {
		t.Fatalf("EnqueueEvent: %v", err)
	}
	if _, claimed, err := d.Store().ClaimNextQueuedEvent(ctx, d.deriveQueuePaths); err != nil || !claimed {
		t.Fatalf("ClaimNextQueuedEvent: claimed=%v err=%v", claimed, err)
	}

	loopA, err := d.CreateLoop(ctx, DurableLoop{
		ID:          "loop-a",
		TriggerKind: LoopTriggerImmediate,
		Scope:       LoopScopeSameSession,
		CWD:         env.workDir,
		Prompt:      "loop A",
		MaxRuns:     1,
	})
	if err != nil {
		t.Fatalf("CreateLoop(loopA): %v", err)
	}
	if _, claimed, err := d.Store().ClaimNextDueLoop(ctx, time.Now().UTC(), d.deriveLoopPaths); err != nil {
		t.Fatalf("ClaimNextDueLoop: %v", err)
	} else if claimed {
		t.Fatal("expected loop claim blocked while event_queue has running event on same CWD")
	}

	// Settle queue event -> now loopA can be claimed!
	if _, err := d.Store().SettleQueueEvent(ctx, "ev-block-cwd", QueueStatusCompleted, "done", ""); err != nil {
		t.Fatalf("SettleQueueEvent: %v", err)
	}

	// 2. Per-CWD serialization between two loops on the same CWD.
	loopB, err := d.CreateLoop(ctx, DurableLoop{
		ID:          "loop-b",
		TriggerKind: LoopTriggerImmediate,
		Scope:       LoopScopeSameSession,
		CWD:         env.workDir,
		Prompt:      "loop B",
		MaxRuns:     1,
	})
	if err != nil {
		t.Fatalf("CreateLoop(loopB): %v", err)
	}

	d.TickLoops(ctx)
	<-firstStarted

	// While loopA is active on env.workDir, loopB must remain sleeping.
	d.TickLoops(ctx)
	gotB, _, _ := d.Store().GetLoop(ctx, loopB.ID)
	if gotB.State != LoopStateSleeping {
		t.Fatalf("loopB state = %q while loopA active on same CWD, want sleeping", gotB.State)
	}

	close(blockFirst)
	waitLoopCondition(t, 5*time.Second, "loopA completed", func() bool {
		got, ok, _ := d.Store().GetLoop(ctx, loopA.ID)
		return ok && got.State == LoopStateCompleted
	})

	// 3. Pause / Resume / Delete lifecycle on loopB.
	paused, err := d.Store().PauseLoop(ctx, loopB.ID)
	if err != nil || paused.State != LoopStatePaused {
		t.Fatalf("PauseLoop: loop=%+v err=%v", paused, err)
	}
	if _, err := d.SignalLoop(ctx, loopB.ID, "paused-sig", "{}"); !errors.Is(err, ErrLoopPaused) {
		t.Fatalf("SignalLoop on paused loop = %v, want ErrLoopPaused", err)
	}
	d.TickLoops(ctx)
	gotB, _, _ = d.Store().GetLoop(ctx, loopB.ID)
	if gotB.State != LoopStatePaused {
		t.Fatalf("paused loop should not be claimed, got %q", gotB.State)
	}

	resumed, err := d.Store().ResumeLoop(ctx, loopB.ID)
	if err != nil || resumed.State != LoopStateSleeping {
		t.Fatalf("ResumeLoop: loop=%+v err=%v", resumed, err)
	}
	d.TickLoops(ctx)
	waitLoopCondition(t, 5*time.Second, "loopB completed after resume", func() bool {
		got, ok, _ := d.Store().GetLoop(ctx, loopB.ID)
		return ok && got.State == LoopStateCompleted
	})

	// Terminal loop rejects pause & signal.
	if _, err := d.Store().PauseLoop(ctx, loopB.ID); !errors.Is(err, ErrLoopTerminal) {
		t.Fatalf("PauseLoop on completed loop = %v, want ErrLoopTerminal", err)
	}
	if _, err := d.SignalLoop(ctx, loopB.ID, "term-sig", "{}"); !errors.Is(err, ErrLoopTerminal) {
		t.Fatalf("SignalLoop on completed loop = %v, want ErrLoopTerminal", err)
	}

	// CountLoops and DeleteLoop (including cascading webhook_deliveries cleanup).
	count, err := d.Store().CountLoops(ctx)
	if err != nil || count != 2 {
		t.Fatalf("CountLoops = %d err=%v, want 2", count, err)
	}
	deleted, err := d.Store().DeleteLoop(ctx, loopB.ID)
	if err != nil || !deleted {
		t.Fatalf("DeleteLoop: deleted=%v err=%v", deleted, err)
	}
	count, err = d.Store().CountLoops(ctx)
	if err != nil || count != 1 {
		t.Fatalf("CountLoops after delete = %d err=%v, want 1", count, err)
	}
}

func TestDurableLoop_CrashRecoveryOrphanedActiveAndStaleSameSessionRun(t *testing.T) {
	ctx := t.Context()

	t.Run("orphaned_active_before_submission", func(t *testing.T) {
		env := newLoopTestEnv(t)
		var llmCalls atomic.Int32
		d, tracker := startLoopTestDaemon(t, env,
			func(_ context.Context, _ agent.Request) (string, error) {
				llmCalls.Add(1)
				return "recovered-tick", nil
			},
			nil,
		)
		loop, err := d.CreateLoop(ctx, DurableLoop{
			ID:          "crash-before-sub",
			TriggerKind: LoopTriggerImmediate,
			Scope:       LoopScopeSameSession,
			CWD:         env.workDir,
			Prompt:      "recover me",
			MaxRuns:     1,
		})
		if err != nil {
			t.Fatalf("CreateLoop: %v", err)
		}
		// Simulate crash right after ClaimNextDueLoop (row is active, no DB yet).
		claimed, ok, err := d.Store().ClaimNextDueLoop(ctx, time.Now().UTC(), d.deriveLoopPaths)
		if err != nil || !ok || claimed.State != LoopStateActive {
			t.Fatalf("ClaimNextDueLoop: ok=%v err=%v loop=%+v", ok, err, claimed)
		}
		if _, statErr := os.Stat(claimed.SessionDB); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected session DB absent before submission, got %v", statErr)
		}

		// TickLoops reconciles orphaned active loop and runs it cleanly.
		d.TickLoops(ctx)
		waitLoopCondition(t, 5*time.Second, "orphaned active loop completed", func() bool {
			got, ok, _ := d.Store().GetLoop(ctx, loop.ID)
			return ok && got.State == LoopStateCompleted && got.RunCount == 1
		})
		if llmCalls.Load() != 1 {
			t.Fatalf("expected 1 LLM call, got %d", llmCalls.Load())
		}
		if tracker.OpenCount() != 0 {
			t.Fatalf("expected 0 open sessions, got %d", tracker.OpenCount())
		}
	})

	t.Run("orphaned_active_after_supervised_run_completed", func(t *testing.T) {
		env := newLoopTestEnv(t)
		var llmCalls atomic.Int32
		var verifyCalls atomic.Int32
		d, _ := startLoopTestDaemon(t, env,
			func(_ context.Context, _ agent.Request) (string, error) {
				llmCalls.Add(1)
				return "should-not-rerun", nil
			},
			func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
				return stubVerifyRunner{
					run: func(_ context.Context, _, _ string, _ time.Duration) (codingtools.CommandResult, error) {
						verifyCalls.Add(1)
						return codingtools.CommandResult{ExitObserved: true, ExitCode: 0}, nil
					},
				}, nil
			},
		)
		loop, err := d.CreateLoop(ctx, DurableLoop{
			ID:          "crash-after-turn",
			TriggerKind: LoopTriggerImmediate,
			Scope:       LoopScopeSameSession,
			CWD:         env.workDir,
			Prompt:      "already ran",
			VerifyCmd:   "true",
			MaxRuns:     3,
		})
		if err != nil {
			t.Fatalf("CreateLoop: %v", err)
		}
		claimed, ok, err := d.Store().ClaimNextDueLoop(ctx, time.Now().UTC(), d.deriveLoopPaths)
		if err != nil || !ok {
			t.Fatalf("ClaimNextDueLoop: ok=%v err=%v", ok, err)
		}
		// In real execution, OpenSession creates session DB on disk before UpsertSupervisedRun.
		if err := os.MkdirAll(filepath.Dir(claimed.SessionDB), 0o700); err != nil {
			t.Fatalf("mkdir session dir: %v", err)
		}
		if err := os.WriteFile(claimed.SessionDB, nil, 0o600); err != nil {
			t.Fatalf("create session db placeholder: %v", err)
		}
		// Simulate supervised_runs already completed with MATCHING active_turn_key.
		if err := d.Store().UpsertSupervisedRun(ctx, SupervisedRun{
			SessionID:        claimed.SessionID,
			SessionDB:        claimed.SessionDB,
			JournalDir:       claimed.JournalDir,
			CWD:              claimed.CWD,
			Source:           "loop",
			State:            RunStateCompleted,
			BaseTurnKey:      claimed.ActiveTurnKey,
			ActiveAttemptKey: claimed.ActiveTurnKey,
		}); err != nil {
			t.Fatalf("UpsertSupervisedRun: %v", err)
		}

		d.TickLoops(ctx)
		waitLoopCondition(t, 5*time.Second, "post-turn crash settled via verify_cmd", func() bool {
			got, ok, _ := d.Store().GetLoop(ctx, loop.ID)
			return ok && got.State == LoopStateCompleted && got.RunCount == 1
		})
		if llmCalls.Load() != 0 {
			t.Fatalf("expected 0 LLM calls when settling already-completed turn, got %d", llmCalls.Load())
		}
		if verifyCalls.Load() != 1 {
			t.Fatalf("expected verify_cmd to run once, got %d", verifyCalls.Load())
		}
	})

	t.Run("stale_same_session_run_from_tick_1_does_not_settle_tick_2", func(t *testing.T) {
		env := newLoopTestEnv(t)
		var llmCalls atomic.Int32
		d, _ := startLoopTestDaemon(t, env,
			func(_ context.Context, _ agent.Request) (string, error) {
				n := llmCalls.Add(1)
				return fmt.Sprintf("tick-%d-response", n), nil
			},
			nil,
		)
		loop, err := d.CreateLoop(ctx, DurableLoop{
			ID:          "same-sess-stale-run",
			TriggerKind: LoopTriggerImmediate,
			Scope:       LoopScopeSameSession,
			CWD:         env.workDir,
			Prompt:      "multi-tick goal",
			MaxRuns:     2,
		})
		if err != nil {
			t.Fatalf("CreateLoop: %v", err)
		}
		// Run tick 1 to completion -> supervised_runs has State=completed, BaseTurnKey=loop:same-sess-stale-run:1.
		d.TickLoops(ctx)
		waitLoopCondition(t, 5*time.Second, "tick 1 parked sleeping", func() bool {
			got, ok, _ := d.Store().GetLoop(ctx, loop.ID)
			return ok && got.State == LoopStateSleeping && got.RunCount == 1
		})
		if llmCalls.Load() != 1 {
			t.Fatalf("expected 1 LLM call after tick 1, got %d", llmCalls.Load())
		}

		// Simulate tick 2 claimed (ActiveTurnKey=loop:same-sess-stale-run:2) and crashed BEFORE UpsertSupervisedRun!
		if _, err := d.Store().db.ExecContext(ctx, `UPDATE durable_loops SET next_run_at = ? WHERE id = ?`, formatTS(time.Now().UTC().Add(-time.Second)), loop.ID); err != nil {
			t.Fatalf("backdate next_run_at: %v", err)
		}
		claimed2, ok, err := d.Store().ClaimNextDueLoop(ctx, time.Now().UTC(), d.deriveLoopPaths)
		if err != nil || !ok {
			t.Fatalf("ClaimNextDueLoop(tick 2): ok=%v err=%v", ok, err)
		}
		// Verify supervised_runs still has tick 1's completed BaseTurnKey.
		staleRun, hasRun, err := d.Store().GetSupervisedRun(ctx, claimed2.SessionID)
		if err != nil || !hasRun || staleRun.State != RunStateCompleted || staleRun.BaseTurnKey == claimed2.ActiveTurnKey {
			t.Fatalf("unexpected pre-reconcile supervised_run: %+v (activeTurnKey=%s)", staleRun, claimed2.ActiveTurnKey)
		}

		// TickLoops MUST NOT settle tick 2 from tick 1's stale supervised_runs row!
		// It must actually execute tick 2 (llmCalls becomes 2).
		d.TickLoops(ctx)
		waitLoopCondition(t, 5*time.Second, "tick 2 actually executed and completed", func() bool {
			got, ok, _ := d.Store().GetLoop(ctx, loop.ID)
			return ok && got.State == LoopStateCompleted && got.RunCount == 2
		})
		if llmCalls.Load() != 2 {
			t.Fatalf("expected 2 LLM calls (tick 2 must not be settled by stale tick 1 run), got %d", llmCalls.Load())
		}
	})
}

func TestDurableLoop_SandboxedVerifyCmdEnforcement(t *testing.T) {
	ctx := t.Context()

	t.Run("protected_paths_include_daemon_db_and_session_db", func(t *testing.T) {
		env := newLoopTestEnv(t)
		var capturedMu sync.Mutex
		var capturedPolicy codingtools.NormalizedSandboxPolicy
		var captured bool

		d, _ := startLoopTestDaemon(t, env,
			func(_ context.Context, _ agent.Request) (string, error) { return "ok", nil },
			func(p codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
				capturedMu.Lock()
				capturedPolicy = p
				captured = true
				capturedMu.Unlock()
				return stubVerifyRunner{
					run: func(_ context.Context, _, _ string, _ time.Duration) (codingtools.CommandResult, error) {
						return codingtools.CommandResult{ExitObserved: true, ExitCode: 0}, nil
					},
				}, nil
			},
		)

		loop, err := d.CreateLoop(ctx, DurableLoop{
			ID:          "verify-prot-paths",
			TriggerKind: LoopTriggerImmediate,
			Scope:       LoopScopeSameSession,
			CWD:         env.workDir,
			Prompt:      "check protected paths",
			ExecMode:    string(policy.SandboxWorkspaceWrite),
			VerifyCmd:   "echo ok",
			MaxRuns:     1,
		})
		if err != nil {
			t.Fatalf("CreateLoop: %v", err)
		}
		d.TickLoops(ctx)
		waitLoopCondition(t, 5*time.Second, "verify_cmd completed", func() bool {
			got, ok, _ := d.Store().GetLoop(ctx, loop.ID)
			return ok && got.State == LoopStateCompleted
		})

		gotLoop, _, _ := d.Store().GetLoop(ctx, loop.ID)
		capturedMu.Lock()
		pol := capturedPolicy
		wasCaptured := captured
		capturedMu.Unlock()
		if !wasCaptured {
			t.Fatal("expected SandboxRunnerFactory to be invoked for verify_cmd")
		}

		canonPath := func(p string) string {
			abs, aErr := filepath.Abs(p)
			if aErr != nil {
				return p
			}
			if eval, eErr := filepath.EvalSymlinks(abs); eErr == nil {
				return eval
			}
			if evalDir, eErr := filepath.EvalSymlinks(filepath.Dir(abs)); eErr == nil {
				return filepath.Join(evalDir, filepath.Base(abs))
			}
			return abs
		}

		wantDaemonDB := canonPath(d.Store().Path())
		wantSessDB := canonPath(gotLoop.SessionDB)
		wantJournalDir := canonPath(gotLoop.JournalDir)

		for label, want := range map[string]string{
			"daemon.db":   wantDaemonDB,
			"session.db":  wantSessDB,
			"journal_dir": wantJournalDir,
		} {
			if !slices.Contains(pol.ProtectedPaths, want) {
				t.Errorf("verify_cmd ProtectedPaths missing %s (%q); got %v", label, want, pol.ProtectedPaths)
			}
		}
	})

	t.Run("read_only_sandbox_unavailable_fails_closed", func(t *testing.T) {
		env := newLoopTestEnv(t)
		d, _ := startLoopTestDaemon(t, env,
			func(_ context.Context, _ agent.Request) (string, error) { return "ok", nil },
			func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
				return nil, codingtools.ErrSandboxUnsupported
			},
		)

		loop, err := d.CreateLoop(ctx, DurableLoop{
			ID:          "verify-ro-failclosed",
			TriggerKind: LoopTriggerImmediate,
			Scope:       LoopScopeSameSession,
			CWD:         env.workDir,
			Prompt:      "read-only task",
			ExecMode:    string(policy.SandboxReadOnly),
			VerifyCmd:   "true",
			MaxRuns:     3,
		})
		if err != nil {
			t.Fatalf("CreateLoop: %v", err)
		}
		d.TickLoops(ctx)
		waitLoopCondition(t, 5*time.Second, "read-only verify_cmd fails closed", func() bool {
			got, ok, _ := d.Store().GetLoop(ctx, loop.ID)
			return ok && got.State == LoopStateFailed
		})
		got, _, _ := d.Store().GetLoop(ctx, loop.ID)
		if !strings.Contains(got.LastError, "read-only sandbox unavailable") {
			t.Fatalf("expected fail-closed error, got %q", got.LastError)
		}
	})

	t.Run("real_os_sandbox_blocks_protected_daemon_db", func(t *testing.T) {
		env := newLoopTestEnv(t)
		// Probe whether real OS sandbox is available on this host.
		probePol, err := codingtools.NormalizeSandboxPolicy(codingtools.WorkspaceWriteSandboxPolicy(env.workDir, false, nil))
		if err != nil {
			t.Fatalf("NormalizeSandboxPolicy: %v", err)
		}
		probeRunner, err := codingtools.NewOSSandboxRunner(probePol)
		if errors.Is(err, codingtools.ErrSandboxUnsupported) {
			t.Skipf("OS sandbox unsupported on this host: %v", err)
		}
		if err != nil {
			t.Fatalf("NewOSSandboxRunner probe: %v", err)
		}
		if closeErr := probeRunner.Close(); closeErr != nil {
			t.Fatalf("close probe runner: %v", closeErr)
		}

		// Start daemon with nil SandboxRunnerFactory so it uses the real OS sandbox!
		stdFactory := NewStandardSessionFactory(StandardFactoryConfig{
			HomeDir:  filepath.Join(env.homeDir, ".dura"),
			DataDir:  env.dataDir,
			Provider: loopTestProvider{fn: func(_ context.Context, _ agent.Request) (string, error) { return "ok", nil }},
			Model:    "fake-loop-model",
		})
		d, err := Start(ctx, Config{
			DataDir:        env.dataDir,
			HomeDir:        filepath.Join(env.homeDir, ".dura"),
			DefaultCWD:     env.workDir,
			Model:          "fake-loop-model",
			SessionFactory: stdFactory,
			TickInterval:   20 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("Start daemon with real OS sandbox: %v", err)
		}
		t.Cleanup(func() {
			if closeErr := d.Close(); closeErr != nil {
				t.Errorf("close daemon: %v", closeErr)
			}
		})
		if err := d.Store().EnsureLoopsSchema(ctx); err != nil {
			t.Fatalf("EnsureLoopsSchema: %v", err)
		}

		// Attempting to read daemon.db from verify_cmd must fail inside the OS sandbox!
		escapeLoop, err := d.CreateLoop(ctx, DurableLoop{
			ID:          "verify-real-sandbox-block",
			TriggerKind: LoopTriggerImmediate,
			Scope:       LoopScopeSameSession,
			CWD:         env.workDir,
			Prompt:      "try verify escape",
			ExecMode:    string(policy.SandboxWorkspaceWrite),
			VerifyCmd:   fmt.Sprintf("cat %q", d.Store().Path()),
			MaxRuns:     1,
		})
		if err != nil {
			t.Fatalf("CreateLoop(escape): %v", err)
		}
		d.TickLoops(ctx)
		waitLoopCondition(t, 10*time.Second, "escape verify_cmd blocked by real OS sandbox", func() bool {
			got, ok, _ := d.Store().GetLoop(ctx, escapeLoop.ID)
			return ok && got.State == LoopStateFailed && got.RunCount == 1
		})
		gotEscape, _, _ := d.Store().GetLoop(ctx, escapeLoop.ID)
		if !strings.Contains(gotEscape.LastVerifyOutput, "exited with code") {
			t.Fatalf("expected non-zero exit from blocked daemon.db read, got %q", gotEscape.LastVerifyOutput)
		}

		// Normal workspace verify_cmd succeeds inside the real OS sandbox!
		okWork := filepath.Join(env.workDir, "ok-sub")
		if err := os.MkdirAll(okWork, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(okWork, "marker.txt"), []byte("ready\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		okLoop, err := d.CreateLoop(ctx, DurableLoop{
			ID:          "verify-real-sandbox-ok",
			TriggerKind: LoopTriggerImmediate,
			Scope:       LoopScopeSameSession,
			CWD:         okWork,
			Prompt:      "verify workspace file",
			ExecMode:    string(policy.SandboxWorkspaceWrite),
			VerifyCmd:   "test -f marker.txt",
			MaxRuns:     1,
		})
		if err != nil {
			t.Fatalf("CreateLoop(ok): %v", err)
		}
		d.TickLoops(ctx)
		waitLoopCondition(t, 10*time.Second, "workspace verify_cmd succeeded in real OS sandbox", func() bool {
			got, ok, _ := d.Store().GetLoop(ctx, okLoop.ID)
			return ok && got.State == LoopStateCompleted && got.RunCount == 1
		})
	})
}

func TestTruncateHeadTailUTF8(t *testing.T) {
	t.Parallel()

	// Build a multi-byte UTF-8 string > 32 KiB.
	chunk := "中文日志输出🚀-"
	big := strings.Repeat(chunk, 4000)
	if len(big) <= maxVerifyOutputBytes {
		t.Fatalf("test string too small: %d", len(big))
	}
	got := truncateHeadTailUTF8(big, maxVerifyOutputBytes, verifyHeadBytes, verifyTailBytes)
	if len(got) > maxVerifyOutputBytes {
		t.Fatalf("truncated length %d > max %d", len(got), maxVerifyOutputBytes)
	}
	if !utf8.ValidString(got) {
		t.Fatal("truncated output is not valid UTF-8")
	}
	if !strings.Contains(got, verifyOmitMarker) {
		t.Fatal("truncated output missing omission marker")
	}
}

func TestDurableLoop_ClaimSeqPreventsTurnKeyCollisionOnResumeAndPauseActiveRejected(t *testing.T) {
	ctx := t.Context()
	env := newLoopTestEnv(t)

	var calls atomic.Int32
	var failFirst atomic.Bool
	failFirst.Store(true)

	d, _ := startLoopTestDaemon(t, env,
		func(_ context.Context, _ agent.Request) (string, error) {
			calls.Add(1)
			if failFirst.Load() {
				return "", errors.New("HTTP 401 unauthorized: invalid api key")
			}
			return "recovered-after-resume", nil
		},
		nil,
	)

	// 1. PauseLoop must reject active loops (ErrLoopInvalidState).
	activeLoop, err := d.CreateLoop(ctx, DurableLoop{
		ID:          "pause-active-guard",
		TriggerKind: LoopTriggerImmediate,
		Scope:       LoopScopeSameSession,
		CWD:         env.workDir,
		Prompt:      "do not pause while active",
	})
	if err != nil {
		t.Fatalf("CreateLoop(activeLoop): %v", err)
	}
	claimedActive, ok, err := d.Store().ClaimNextDueLoop(ctx, time.Now().UTC(), d.deriveLoopPaths)
	if err != nil || !ok || claimedActive.ID != activeLoop.ID {
		t.Fatalf("ClaimNextDueLoop: ok=%v err=%v loop=%+v", ok, err, claimedActive)
	}
	if _, err := d.Store().PauseLoop(ctx, activeLoop.ID); !errors.Is(err, ErrLoopInvalidState) {
		t.Fatalf("PauseLoop on active loop = %v, want ErrLoopInvalidState", err)
	}
	if _, err := d.Store().CompleteLoopTick(ctx, claimedActive.ID, claimedActive.ActiveTurnKey, LoopStateCompleted, "", "", "", false, true); err != nil {
		t.Fatalf("CompleteLoopTick: %v", err)
	}

	// 2. same_session loop fails tick 1 into needs_attention (RunCount=0, ClaimSeq=1,
	// turnKey="loop:resume-no-collide:c1" persisted as failed in session.sqlite).
	loop, err := d.CreateLoop(ctx, DurableLoop{
		ID:          "resume-no-collide",
		TriggerKind: LoopTriggerImmediate,
		Scope:       LoopScopeSameSession,
		CWD:         env.workDir,
		Prompt:      "run task",
		MaxRuns:     1,
	})
	if err != nil {
		t.Fatalf("CreateLoop(resume-no-collide): %v", err)
	}
	d.TickLoops(ctx)
	waitLoopCondition(t, 5*time.Second, "loop reaches needs_attention", func() bool {
		got, found, _ := d.Store().GetLoop(ctx, loop.ID)
		return found && got.State == LoopStateNeedsAttention
	})
	afterFail, _, err := d.Store().GetLoop(ctx, loop.ID)
	if err != nil {
		t.Fatalf("GetLoop after fail: %v", err)
	}
	if afterFail.RunCount != 0 || afterFail.ClaimSeq != 1 {
		t.Fatalf("after fail: runCount=%d claimSeq=%d, want 0 and 1", afterFail.RunCount, afterFail.ClaimSeq)
	}

	// Operator fixes credentials and resumes loop (even with a signal payload
	// changing the prompt hash!). ClaimSeq advances to 2 -> turnKey "...:c2",
	// avoiding both stale replay and ErrConflict input mismatch.
	failFirst.Store(false)
	if _, err := d.Store().ResumeLoop(ctx, loop.ID); err != nil {
		t.Fatalf("ResumeLoop: %v", err)
	}
	if _, err := d.SignalLoop(ctx, loop.ID, "resume-sig-1", "updated context"); err != nil {
		t.Fatalf("SignalLoop after resume: %v", err)
	}
	d.TickLoops(ctx)
	waitLoopCondition(t, 5*time.Second, "resumed loop runs fresh turnKey and completes", func() bool {
		got, found, _ := d.Store().GetLoop(ctx, loop.ID)
		return found && got.State == LoopStateCompleted && got.RunCount == 1
	})
	afterDone, _, _ := d.Store().GetLoop(ctx, loop.ID)
	if afterDone.ClaimSeq != 2 {
		t.Fatalf("after resume completion: claimSeq=%d, want 2", afterDone.ClaimSeq)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 LLM calls (no stale replay on resume), got %d", calls.Load())
	}
}

func TestDurableLoop_DeleteLoopRejectsActiveAndCancelsOrphanedSupervisedRun(t *testing.T) {
	ctx := t.Context()
	env := newLoopTestEnv(t)
	d, _ := startLoopTestDaemon(t, env,
		func(_ context.Context, _ agent.Request) (string, error) { return "ok", nil },
		nil,
	)

	// 1. Active loop cannot be deleted via Daemon.DeleteLoop.
	activeLoop, err := d.CreateLoop(ctx, DurableLoop{
		ID:          "del-active-guard",
		TriggerKind: LoopTriggerImmediate,
		Scope:       LoopScopeSameSession,
		CWD:         env.workDir,
		Prompt:      "active",
	})
	if err != nil {
		t.Fatalf("CreateLoop: %v", err)
	}
	claimed, ok, err := d.Store().ClaimNextDueLoop(ctx, time.Now().UTC(), d.deriveLoopPaths)
	if err != nil || !ok {
		t.Fatalf("ClaimNextDueLoop: ok=%v err=%v", ok, err)
	}
	if _, err := d.DeleteLoop(ctx, activeLoop.ID); !errors.Is(err, ErrLoopInvalidState) {
		t.Fatalf("DeleteLoop(active) = %v, want ErrLoopInvalidState", err)
	}
	if _, err := d.Store().CompleteLoopTick(ctx, claimed.ID, claimed.ActiveTurnKey, LoopStateSleeping, formatTS(time.Now().UTC().Add(time.Hour)), "", "", false, false); err != nil {
		t.Fatalf("CompleteLoopTick: %v", err)
	}

	// 2. Seed a parked source='loop' supervised_runs row on the loop's session,
	// verify it blocks queue claims on the same CWD, then delete the loop and
	// confirm the orphaned supervised_run is canceled and same-CWD queue claims unblock!
	if err := d.Store().UpsertSupervisedRun(ctx, SupervisedRun{
		SessionID:  activeLoop.SessionID,
		SessionDB:  activeLoop.SessionDB,
		JournalDir: activeLoop.JournalDir,
		CWD:        activeLoop.CWD,
		Source:     "loop",
		State:      RunStateParked,
		Reason:     "waiting_signal",
	}); err != nil {
		t.Fatalf("UpsertSupervisedRun: %v", err)
	}
	if created, err := d.Store().EnqueueEvent(ctx, QueueEvent{
		ID:     "ev-unblocked-after-loop-delete",
		CWD:    env.workDir,
		Prompt: "queued work",
	}); err != nil || !created {
		t.Fatalf("EnqueueEvent: created=%v err=%v", created, err)
	}
	if _, qClaimed, err := d.Store().ClaimNextQueuedEvent(ctx, d.deriveQueuePaths); err != nil || qClaimed {
		t.Fatalf("ClaimNextQueuedEvent while loop run parked: claimed=%v err=%v, want false", qClaimed, err)
	}

	deleted, err := d.DeleteLoop(ctx, activeLoop.ID)
	if err != nil || !deleted {
		t.Fatalf("DeleteLoop(parked): deleted=%v err=%v", deleted, err)
	}
	run, found, err := d.Store().GetSupervisedRun(ctx, activeLoop.SessionID)
	if err != nil || !found || run.State != RunStateCanceled || run.Reason != "loop_deleted" {
		t.Fatalf("orphaned loop supervised_run after DeleteLoop = %+v (found=%v err=%v), want canceled/loop_deleted", run, found, err)
	}
	ev, qClaimed, err := d.Store().ClaimNextQueuedEvent(ctx, d.deriveQueuePaths)
	if err != nil || !qClaimed || ev.ID != "ev-unblocked-after-loop-delete" {
		t.Fatalf("ClaimNextQueuedEvent after DeleteLoop: claimed=%v ev=%+v err=%v", qClaimed, ev, err)
	}
}

func TestDurableLoop_CWDNormalizedAcrossSymlinksAndSameSessionPrepopulated(t *testing.T) {
	ctx := t.Context()
	env := newLoopTestEnv(t)
	d, _ := startLoopTestDaemon(t, env,
		func(_ context.Context, _ agent.Request) (string, error) { return "ok", nil },
		nil,
	)

	symlinkWork := filepath.Join(t.TempDir(), "work-link")
	if err := os.Symlink(env.workDir, symlinkWork); err != nil {
		t.Fatalf("os.Symlink: %v", err)
	}

	created, err := d.CreateLoop(ctx, DurableLoop{
		ID:          "symlink-same-session",
		TriggerKind: LoopTriggerImmediate,
		Scope:       LoopScopeSameSession,
		CWD:         symlinkWork,
		Prompt:      "canonical cwd test",
	})
	if err != nil {
		t.Fatalf("CreateLoop: %v", err)
	}
	wantCWD := NormalizeSessionCWD(env.workDir)
	if created.CWD != wantCWD {
		t.Fatalf("created.CWD = %q, want canonical %q", created.CWD, wantCWD)
	}
	if created.SessionID == "" || created.SessionDB == "" {
		t.Fatalf("expected deterministic same_session paths pre-populated on CreateLoop, got %+v", created)
	}

	claimed, ok, err := d.Store().ClaimNextDueLoop(ctx, time.Now().UTC(), d.deriveLoopPaths)
	if err != nil || !ok {
		t.Fatalf("ClaimNextDueLoop: ok=%v err=%v", ok, err)
	}
	if claimed.SessionID != created.SessionID || claimed.SessionDB != created.SessionDB {
		t.Fatalf("first claim overwrote session paths: created=(%s,%s) claimed=(%s,%s)",
			created.SessionID, created.SessionDB, claimed.SessionID, claimed.SessionDB)
	}

	// Enqueue an event using the real path (not the symlink) -> MUST be blocked
	// by the active loop created via the symlink!
	if enq, err := d.Store().EnqueueEvent(ctx, QueueEvent{
		ID:     "ev-real-path-blocked-by-symlink-loop",
		CWD:    env.workDir,
		Prompt: "must wait",
	}); err != nil || !enq {
		t.Fatalf("EnqueueEvent: enq=%v err=%v", enq, err)
	}
	if _, qClaimed, err := d.Store().ClaimNextQueuedEvent(ctx, d.deriveQueuePaths); err != nil || qClaimed {
		t.Fatalf("ClaimNextQueuedEvent bypassed symlink CWD serialization: claimed=%v err=%v", qClaimed, err)
	}
}

func TestFormatTSLexicographicallyMonotonic(t *testing.T) {
	t.Parallel()
	times := []time.Time{
		time.Date(2026, 12, 31, 1, 1, 20, 0, time.UTC),
		time.Date(2026, 12, 31, 1, 1, 20, 1, time.UTC),
		time.Date(2026, 12, 31, 1, 1, 20, 123450000, time.UTC),
		time.Date(2026, 12, 31, 1, 1, 20, 123451000, time.UTC),
		time.Date(2026, 12, 31, 1, 1, 20, 500000000, time.UTC),
		time.Date(2026, 12, 31, 1, 1, 21, 0, time.UTC),
	}
	for i := 1; i < len(times); i++ {
		prev := formatTS(times[i-1])
		cur := formatTS(times[i])
		if prev >= cur {
			t.Fatalf("formatTS not lexicographically ordered: %q >= %q", prev, cur)
		}
		parsed, err := time.Parse(time.RFC3339Nano, cur)
		if err != nil || !parsed.Equal(times[i]) {
			t.Fatalf("time.Parse(RFC3339Nano, %q) = (%v, %v), want %v", cur, parsed, err, times[i])
		}
	}
}
