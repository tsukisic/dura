package daemon_test

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/daemon"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/orchestrate"
	"github.com/tsukisic/gopi/sdk"
	_ "modernc.org/sqlite"
)

// unsafeSideEffectTool is a ReplayUnsafe tool that appends a line to logFile.
type unsafeSideEffectTool struct {
	name    string
	version string
	logFile string
}

func (u *unsafeSideEffectTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        u.name,
		Description: "ReplayUnsafe external side-effect tool",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"tag":{"type":"string"}},"required":["tag"]}`),
	}
}

func (u *unsafeSideEffectTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayUnsafe }

func (u *unsafeSideEffectTool) DurableToolVersion() string { return u.version }

func (u *unsafeSideEffectTool) Execute(_ context.Context, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	var in struct {
		Tag string `json:"tag"`
	}
	_ = json.Unmarshal(raw, &in)
	f, err := os.OpenFile(u.logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	_, _ = f.WriteString(in.Tag + "\n")
	_ = f.Close()
	if os.Getenv("GOPI_E2E2_CRASH_ON_TAG") == in.Tag {
		fmt.Println("READY_FOR_SIGKILL")
		select {}
	}
	return []agent.Block{{Type: "text", Text: "executed " + in.Tag}}, nil
}

// TestE2E2SubprocessHelper runs a real process for SIGKILL during ReplayUnsafe tool execution.
func TestE2E2SubprocessHelper(t *testing.T) {
	if os.Getenv("GOPI_E2E2_SUBPROC") != "1" {
		return
	}
	ctx := context.Background()
	workDir := os.Getenv("GOPI_E2E2_WORKDIR")
	dbPath := os.Getenv("GOPI_E2E2_DB")
	logFile := os.Getenv("GOPI_E2E2_LOG")
	tag := os.Getenv("GOPI_E2E2_CRASH_ON_TAG")
	turnKey := os.Getenv("GOPI_E2E2_TURNKEY")
	callID := os.Getenv("GOPI_E2E2_CALLID")

	tool := &unsafeSideEffectTool{name: "unsafe_fire", version: "v1", logFile: logFile}
	prov := &scriptedProvider{handler: func(call int, req agent.Request) (agent.Reply, error) {
		return agent.Reply{
			Content: []agent.Block{{
				Type:      "tool_call",
				ID:        callID,
				Name:      "unsafe_fire",
				Arguments: json.RawMessage(fmt.Sprintf(`{"tag":%q}`, tag)),
			}},
			StopReason: "tool_use",
		}, nil
	}}
	s, err := durablesession.Open(ctx, dbPath, sdk.Config{
		CWD:      workDir,
		Provider: prov,
		Model:    "test-model",
		Tools:    []agent.Tool{tool},
		Controls: sdk.NewControls(false),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()
	_ = s.PromptMessageWithKey(ctx, turnKey, agent.Message{
		Role:    "user",
		Content: []agent.Block{{Type: "text", Text: "run unsafe " + tag}},
	})
}

func runUnsafeSIGKILLSubproc(t *testing.T, workDir, dbPath, logFile, tag, turnKey, callID string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestE2E2SubprocessHelper$")
	cmd.Env = append(os.Environ(),
		"GOPI_E2E2_SUBPROC=1",
		"GOPI_E2E2_WORKDIR="+workDir,
		"GOPI_E2E2_DB="+dbPath,
		"GOPI_E2E2_LOG="+logFile,
		"GOPI_E2E2_CRASH_ON_TAG="+tag,
		"GOPI_E2E2_TURNKEY="+turnKey,
		"GOPI_E2E2_CALLID="+callID,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "READY_FOR_SIGKILL" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("expected READY_FOR_SIGKILL, got %q (%v)", line, err)
	}
	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL: %v", err)
	}
	_ = cmd.Wait()
}

// E2E-2A: ReplayUnsafe SIGKILL -> needs_attention + 1 inbox item (tool strictly executed once),
// --intent approve unblocks ID1 while a NEW unsafe intent ID2 still blocks!
func TestE2E2_ReplayUnsafeSIGKILLAndIntentApprove(t *testing.T) {
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(root, "s-unsafe.sqlite")
	logFile := filepath.Join(root, "exec.log")

	// 1. Real subprocess SIGKILL during ReplayUnsafe tool #1.
	runUnsafeSIGKILLSubproc(t, workDir, dbPath, logFile, "first", "turn-unsafe-1", "call-u1")

	// Inspect raw to capture intent_id #1.
	owner, err := durable.AcquireOwnership(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := owner.InspectRaw(ctx)
	_ = owner.Close()
	if err != nil {
		t.Fatal(err)
	}
	inFlight := raw.InFlightTools()
	if len(inFlight) != 1 || inFlight[0].ReplayPolicy != durable.ReplayUnsafe {
		t.Fatalf("expected 1 in-flight ReplayUnsafe intent, got %+v", inFlight)
	}
	intentID1 := inFlight[0].IntentID

	// Register session as active in daemon.db.
	preStore, err := daemon.OpenStore(filepath.Join(dataDir, daemon.DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID:        "s-unsafe",
		SessionDB:        dbPath,
		CWD:              workDir,
		Source:           "acp",
		State:            daemon.RunStateActive,
		Model:            "test-model",
		ActiveExecMode:   "host",
		BaseTurnKey:      "turn-unsafe-1",
		ActiveAttemptKey: "turn-unsafe-1",
	}); err != nil {
		t.Fatal(err)
	}
	_ = preStore.Close()

	// Start durad: must block in needs_attention + 1 inbox item, and NEVER re-execute tool #1!
	prov := &scriptedProvider{handler: func(call int, req agent.Request) (agent.Reply, error) {
		return agent.Reply{
			Content:    []agent.Block{{Type: "text", Text: "acknowledged and finished"}},
			StopReason: "stop",
		}, nil
	}}
	tool := &unsafeSideEffectTool{name: "unsafe_fire", version: "v1", logFile: logFile}
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            dataDir,
		MemoryDir:          memDir,
		HomeDir:            filepath.Join(root, "home"),
		DefaultCWD:         workDir,
		SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{tool}},
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}

	waitForCondition(t, 5*time.Second, "s-unsafe needs_attention", func() bool {
		r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-unsafe")
		return ok && r.State == daemon.RunStateNeedsAttention && r.Reason == "replay_unsafe_interrupted"
	})
	waitForCondition(t, 5*time.Second, "1 inbox item delivered", func() bool {
		items, err := d.MemoryEngine().ListInbox("", 20)
		return err == nil && len(items) == 1
	})

	// Verify tool strictly executed ONCE.
	lines := strings.Split(strings.TrimSpace(mustReadFile(t, logFile)), "\n")
	if len(lines) != 1 || lines[0] != "first" {
		t.Fatalf("expected tool strictly executed once, log=%v", lines)
	}

	// 2. Approve intentID1 via HTTP /daemon/approve (exact same path as `durad approve --action ack-interrupted --intent <id>`).
	updated, err := daemon.SendApprove(ctx, dataDir, daemon.ApproveRequest{
		SessionDB: dbPath,
		Action:    "ack-interrupted",
		Intents:   []string{intentID1},
	})
	if err != nil {
		t.Fatalf("SendApprove: %v", err)
	}
	if !updated.AcknowledgedIntentSet()[intentID1] {
		t.Fatalf("expected %s persisted in acknowledged_intents_json=%s", intentID1, updated.AcknowledgedIntentsJSON)
	}

	waitForCondition(t, 5*time.Second, "s-unsafe completed after approve", func() bool {
		r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-unsafe")
		return ok && r.State == daemon.RunStateCompleted
	})

	// Tool #1 must STILL have been executed strictly ONCE (never replayed!).
	lines = strings.Split(strings.TrimSpace(mustReadFile(t, logFile)), "\n")
	if len(lines) != 1 || lines[0] != "first" {
		t.Fatalf("unsafe tool was re-executed after approve! log=%v", lines)
	}

	// Stop daemon, crash on a BRAND NEW unsafe intent #2, restart daemon:
	// intentID1 is acknowledged, but NEW intentID2 MUST STILL BLOCK and create a 2nd inbox item!
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}
	runUnsafeSIGKILLSubproc(t, workDir, dbPath, logFile, "second", "turn-unsafe-2", "call-u2")

	// Mark run active again in daemon.db.
	reStore, err := daemon.OpenStore(filepath.Join(dataDir, daemon.DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	if err := reStore.MarkTurnActive(ctx, "s-unsafe", "turn-unsafe-2", "turn-unsafe-2", false); err != nil {
		t.Fatal(err)
	}
	_ = reStore.Close()

	d2, err := daemon.Start(ctx, daemon.Config{
		DataDir:            dataDir,
		MemoryDir:          memDir,
		HomeDir:            filepath.Join(root, "home"),
		DefaultCWD:         workDir,
		SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{tool}},
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start #2: %v", err)
	}
	defer d2.Close()

	waitForCondition(t, 5*time.Second, "s-unsafe blocked again on new intentID2", func() bool {
		r, ok, _ := d2.Store().GetSupervisedRun(ctx, "s-unsafe")
		return ok && r.State == daemon.RunStateNeedsAttention && r.IncidentSeq == 2
	})
	waitForCondition(t, 5*time.Second, "2 inbox items delivered", func() bool {
		items, err := d2.MemoryEngine().ListInbox("", 20)
		return err == nil && len(items) == 2
	})
}

// E2E-2B: ChildPreOpenGuard intercepts missing child DB (LastTurn >= 1) and frozen
// child journal BEFORE buildChildToolsWithCloser (so journalDir is NOT newly created!).
func TestE2E2_ChildPreOpenGuardInterceptsBeforeBuildChildTools(t *testing.T) {
	ctx := context.Background()
	root := shortTempDir(t)
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	rootDB := filepath.Join(root, "root.sqlite")

	// 1. Run one normal subagent turn so worker-1 reaches LastTurn = 1.
	var calls int
	prov := &scriptedProvider{handler: func(call int, req agent.Request) (agent.Reply, error) {
		calls++
		// Root turn 1 spawns worker-1; worker-1 replies "done1"; root replies "ok1".
		if len(req.Messages) == 1 && strings.Contains(req.Messages[0].Content[0].Text, "turn1") {
			return agent.Reply{
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "sp1",
					Name:      "spawn_subagent",
					Arguments: json.RawMessage(`{"id":"worker-1","mode":"host","prompt":"child work 1","wait":true}`),
				}},
				StopReason: "tool_use",
			}, nil
		}
		if len(req.Messages) >= 3 && strings.Contains(req.Messages[len(req.Messages)-1].Content[0].Text, "turn2") {
			return agent.Reply{
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "sn2",
					Name:      "send_subagent",
					Arguments: json.RawMessage(`{"id":"worker-1","prompt":"child work 2","wait":true}`),
				}},
				StopReason: "tool_use",
			}, nil
		}
		return agent.Reply{
			Content:    []agent.Block{{Type: "text", Text: fmt.Sprintf("reply-%d", calls)}},
			StopReason: "stop",
		}, nil
	}}

	tm := orchestrate.NewTreeManager(orchestrate.TreeConfig{
		Provider:          prov,
		Model:             "test-model",
		WorkDir:           workDir,
		ParentMode:        "host",
		MaxDepth:          1,
		ChildPreOpenGuard: daemon.NewChildPreOpenGuard(nil),
	})
	s, err := durablesession.OpenWithOptions(ctx, rootDB, sdk.Config{
		CWD:      workDir,
		Provider: prov,
		Model:    "test-model",
		Tools:    tm.Tools(),
		Controls: sdk.NewControls(false),
	}, tm.SessionOptions())
	if err != nil {
		t.Fatal(err)
	}

	if err := s.Prompt(ctx, "turn1"); err != nil {
		t.Fatalf("turn1: %v", err)
	}

	// Verify child DB and journal dir exist after turn 1, then DELETE BOTH to simulate
	// missing child DB with LastTurn >= 1 and verify journalDir is NOT re-created on turn 2!
	childDB := filepath.Join(root, "root.subagents", "worker-1.sqlite")
	childJournal := filepath.Join(root, "root.subagents", "worker-1.journal")
	for _, p := range []string{childDB, childDB + "-wal", childDB + "-shm", childJournal} {
		_ = os.RemoveAll(p)
	}
	if _, err := os.Stat(childJournal); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected childJournal removed before turn2, err=%v", err)
	}

	// Send turn 2 to worker-1: ChildPreOpenGuard MUST intercept BEFORE buildChildToolsWithCloser!
	if err := s.Prompt(ctx, "turn2"); err != nil {
		t.Fatalf("turn2 prompt itself should complete with tool failure info: %v", err)
	}
	if _, err := os.Stat(childJournal); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ChildPreOpenGuard failed to intercept before buildChildTools: journal dir %s was created!", childJournal)
	}

	// Verify worker-1 recorded LastStatus == "failed" citing child_db_missing.
	insp, err := orchestrate.InspectTree(ctx, rootDB, "worker-1")
	if err != nil || len(insp) != 1 {
		t.Fatalf("InspectTree: %+v, %v", insp, err)
	}
	if insp[0].LastStatus != "failed" || !strings.Contains(insp[0].LastError, "child_db_missing") {
		t.Fatalf("expected child_db_missing failure, got status=%s err=%q", insp[0].LastStatus, insp[0].LastError)
	}

	// Also verify frozen child journal is intercepted by ChildPreOpenGuard directly.
	_ = s.Close()
	if err := os.MkdirAll(childJournal, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(childJournal, "frozen"), []byte("corrupt pre-image\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	guard := daemon.NewChildPreOpenGuard(nil)
	guardErr := guard(ctx, orchestrate.SubagentRecord{
		ID: "worker-1", Mode: "host", DBPath: childDB, JournalDir: childJournal, LastTurn: 1, ActiveTurn: 2,
	}, durable.RawInspection{Exists: true, SchemaVersion: 7})
	if guardErr == nil || !strings.Contains(guardErr.Error(), "child_journal_frozen") {
		t.Fatalf("expected child_journal_frozen error, got %v", guardErr)
	}
}

// E2E-2C: failed & canceled turns are NEVER misclassified as completed;
// ephemeral_mcp_bound & tool_fingerprint_mismatch -> needs_attention;
// pending_* mode switch recovery promotes matching pending_* candidate!
func TestE2E2_FailedCanceledEphemeralMCPAndFingerprintMismatch(t *testing.T) {
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. Create a settled FAILED session (no live tasks, TurnRecord.Status == "failed").
	failedDB := filepath.Join(root, "s-failed.sqlite")
	failProv := &scriptedProvider{handler: func(int, agent.Request) (agent.Reply, error) {
		return agent.Reply{}, errors.New("deterministic non-transient model failure")
	}}
	fs, err := durablesession.Open(ctx, failedDB, sdk.Config{
		CWD: workDir, Provider: failProv, Model: "test-model", Controls: sdk.NewControls(false),
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = fs.PromptMessageWithKey(ctx, "turn-fail-1", agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "hi"}}})
	_ = fs.Close()

	// 2. Create a settled CANCELED session (no live tasks, TurnRecord.Status == "canceled").
	canceledDB := filepath.Join(root, "s-canceled.sqlite")
	startedCh := make(chan struct{}, 1)
	cancelProv := &ctxScriptedProvider{fn: func(pCtx context.Context, req agent.Request) (agent.Reply, error) {
		startedCh <- struct{}{}
		<-pCtx.Done()
		return agent.Reply{}, pCtx.Err()
	}}
	cs, err := durablesession.Open(ctx, canceledDB, sdk.Config{
		CWD: workDir, Provider: cancelProv, Model: "test-model", Controls: sdk.NewControls(false),
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		<-startedCh
		cs.Abort()
	}()
	_ = cs.PromptMessageWithKey(ctx, "turn-cancel-1", agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "cancel me"}}})
	_ = cs.Close()

	// 3. Create a live crashed session (simulate live task) for ephemeral_mcp_bound & tool_fingerprint_mismatch.
	liveDB1 := filepath.Join(root, "s-ephmcp.sqlite")
	liveDB2 := filepath.Join(root, "s-fpmismatch.sqlite")
	seedLiveSessionWithHostTools(t, workDir, liveDB1)
	seedLiveSessionWithHostTools(t, workDir, liveDB2)

	// Pre-register all 4 runs in daemon.db.
	preStore, err := daemon.OpenStore(filepath.Join(dataDir, daemon.DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range []daemon.SupervisedRun{
		{SessionID: "s-failed", SessionDB: failedDB, CWD: workDir, Source: "acp", State: daemon.RunStateActive, Model: "test-model", ActiveExecMode: "host", BaseTurnKey: "turn-fail-1", ActiveAttemptKey: "turn-fail-1"},
		{SessionID: "s-canceled", SessionDB: canceledDB, CWD: workDir, Source: "acp", State: daemon.RunStateActive, Model: "test-model", ActiveExecMode: "host", BaseTurnKey: "turn-cancel-1", ActiveAttemptKey: "turn-cancel-1"},
		{SessionID: "s-ephmcp", SessionDB: liveDB1, CWD: workDir, Source: "acp", State: daemon.RunStateActive, Model: "test-model", ActiveExecMode: "host", EphemeralMCPBound: true},
		// liveDB2 was pinned with tool "unsafe_fire" v1, while daemon factory provides "unsafe_fire" v2 (fingerprint mismatch!).
		{SessionID: "s-fpmismatch", SessionDB: liveDB2, CWD: workDir, Source: "acp", State: daemon.RunStateActive, Model: "test-model", ActiveExecMode: "host", PendingExecMode: "readonly"},
	} {
		if err := preStore.UpsertSupervisedRun(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	_ = preStore.Close()

	okProv := &scriptedProvider{handler: func(int, agent.Request) (agent.Reply, error) {
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
	}}
	// Factory exposes version "v2" while liveDB2 was pinned with "v1" -> guaranteed tool_fingerprint_mismatch!
	v2Tool := &unsafeSideEffectTool{name: "unsafe_fire", version: "v2", logFile: filepath.Join(root, "unused.log")}
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            dataDir,
		MemoryDir:          memDir,
		HomeDir:            filepath.Join(root, "home"),
		DefaultCWD:         workDir,
		SessionFactory:     &customToolSessionFactory{prov: okProv, tools: []agent.Tool{v2Tool}},
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	waitForCondition(t, 5*time.Second, "all 4 runs triaged", func() bool {
		r1, _, _ := d.Store().GetSupervisedRun(ctx, "s-failed")
		r2, _, _ := d.Store().GetSupervisedRun(ctx, "s-canceled")
		r3, _, _ := d.Store().GetSupervisedRun(ctx, "s-ephmcp")
		r4, _, _ := d.Store().GetSupervisedRun(ctx, "s-fpmismatch")
		return r1.State != daemon.RunStateActive &&
			r2.State != daemon.RunStateActive &&
			r3.State != daemon.RunStateActive &&
			r4.State != daemon.RunStateActive
	})

	r1, _, _ := d.Store().GetSupervisedRun(ctx, "s-failed")
	if r1.State != daemon.RunStateFailed {
		t.Fatalf("s-failed state = %s, want failed (NEVER completed)", r1.State)
	}
	r2, _, _ := d.Store().GetSupervisedRun(ctx, "s-canceled")
	if r2.State != daemon.RunStateCanceled {
		t.Fatalf("s-canceled state = %s, want canceled (NEVER completed)", r2.State)
	}
	r3, _, _ := d.Store().GetSupervisedRun(ctx, "s-ephmcp")
	if r3.State != daemon.RunStateNeedsAttention || r3.Reason != "ephemeral_mcp_bound" {
		t.Fatalf("s-ephmcp = (%s, %s), want (needs_attention, ephemeral_mcp_bound)", r3.State, r3.Reason)
	}
	r4, _, _ := d.Store().GetSupervisedRun(ctx, "s-fpmismatch")
	if r4.State != daemon.RunStateNeedsAttention || r4.Reason != "tool_fingerprint_mismatch" {
		t.Fatalf("s-fpmismatch = (%s, %s), want (needs_attention, tool_fingerprint_mismatch)", r4.State, r4.Reason)
	}
}

// E2E-2E: Verify active_*/pending_* mode switching:
//   - Candidate build failure discards candidate without touching daemon.db.
//   - Valid mode switch promotes pending_* -> active_* and clears pending_*.
//   - Crash recovery with non-empty pending_* matches saved fingerprints and promotes pending_*.
func TestE2E2_PendingModeSwitchAndRecoveryPromotion(t *testing.T) {
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	prov := &ctxScriptedProvider{fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
	}}
	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		Provider:        prov,
		Model:           "test-model",
		DefaultExecMode: "host",
		AutoRetry:       false,
	})
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            dataDir,
		MemoryDir:          memDir,
		HomeDir:            filepath.Join(root, "home"),
		DefaultCWD:         workDir,
		Model:              "test-model",
		SessionFactory:     factory,
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	c := dialACPClient(t, d.ACPSocketPath())
	defer c.close()
	_ = c.call("initialize", map[string]any{"protocolVersion": 1})
	newRes := c.call("session/new", map[string]any{"cwd": workDir})
	sid := newRes["result"].(map[string]any)["sessionId"].(string)

	// 1. Candidate build failure (invalid mode) must leave active_exec_mode='host' and pending_exec_mode=''!
	badMode := c.call("session/set_mode", map[string]any{"sessionId": sid, "modeId": "nonexistent_mode"})
	if badMode["error"] == nil {
		t.Fatalf("expected invalid mode rejected, got %+v", badMode)
	}
	run, _, _ := d.Store().GetSupervisedRun(ctx, sid)
	if run.ActiveExecMode != "host" || run.PendingExecMode != "" {
		t.Fatalf("candidate failure mutated daemon.db: active=%q pending=%q", run.ActiveExecMode, run.PendingExecMode)
	}

	// 2. Valid switch host -> readonly commits pending_* -> active_* and clears pending_*.
	okMode := c.call("session/set_mode", map[string]any{"sessionId": sid, "modeId": "readonly"})
	if okMode["error"] != nil {
		t.Fatalf("set_mode readonly failed: %v", okMode["error"])
	}
	run, _, _ = d.Store().GetSupervisedRun(ctx, sid)
	if run.ActiveExecMode != "readonly" || run.PendingExecMode != "" {
		t.Fatalf("after valid switch: active=%q pending=%q, want active=readonly pending=''", run.ActiveExecMode, run.PendingExecMode)
	}

	// 3. Run a turn in readonly mode (pins readonly tool fingerprints), close ACP client,
	// simulate crash mid-switch (active=host, pending=readonly, state=active) -> Supervisor
	// matches pending_exec_mode=readonly via VerifyRecoveredToolFingerprints and promotes it!
	pRes := c.call("session/prompt", map[string]any{
		"sessionId": sid,
		"prompt":    []any{map[string]any{"type": "text", "text": "readonly turn"}},
	})
	if pRes["error"] != nil {
		t.Fatalf("prompt in readonly: %v", pRes["error"])
	}
	_ = c.call("session/close", map[string]any{"sessionId": sid})

	run, _, _ = d.Store().GetSupervisedRun(ctx, sid)
	run.ActiveExecMode = "host"
	run.PendingExecMode = "readonly"
	run.State = daemon.RunStateActive
	if err := d.Store().UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatal(err)
	}

	waitForCondition(t, 5*time.Second, "pending_exec_mode promoted on recovery", func() bool {
		r, ok, _ := d.Store().GetSupervisedRun(ctx, sid)
		return ok && r.State == daemon.RunStateCompleted && r.ActiveExecMode == "readonly" && r.PendingExecMode == ""
	})
}

// seedLiveSessionWithHostTools creates a SQLite DB with a live generation task
// pinned to unsafe_fire v1 (simulating a crash mid-model phase).
func seedLiveSessionWithHostTools(t *testing.T, workDir, dbPath string) {
	t.Helper()
	ctx := context.Background()
	v1Tool := &unsafeSideEffectTool{name: "unsafe_fire", version: "v1", logFile: filepath.Join(workDir, "seed.log")}
	entered := make(chan struct{}, 1)
	blockProv := &ctxScriptedProvider{fn: func(pCtx context.Context, req agent.Request) (agent.Reply, error) {
		entered <- struct{}{}
		<-pCtx.Done()
		return agent.Reply{}, pCtx.Err()
	}}
	s, err := durablesession.Open(ctx, dbPath, sdk.Config{
		CWD: workDir, Provider: blockProv, Model: "test-model", Tools: []agent.Tool{v1Tool}, Controls: sdk.NewControls(false),
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- s.PromptMessageWithKey(ctx, "turn-live", agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "wait"}}})
	}()
	<-entered
	// Close suspends the active generation without canceling it, leaving a live task in SQLite!
	_ = s.Close()
	<-done
}

// E2E-2D: Legacy v1..v6 DB artifact inspection & ReadTranscriptSnapshot scan pass
// without mutating PRAGMA user_version.
func TestE2E2_LegacyV1ToV6InspectAndScan(t *testing.T) {
	ctx := context.Background()
	for ver := 1; ver <= 6; ver++ {
		t.Run(fmt.Sprintf("v%d", ver), func(t *testing.T) {
			p := filepath.Join(t.TempDir(), fmt.Sprintf("legacy_v%d.sqlite", ver))
			db, err := sql.Open("sqlite", p)
			if err != nil {
				t.Fatal(err)
			}
			taskCols := `id INTEGER PRIMARY KEY, owner INTEGER, request_key TEXT NOT NULL,
				kind TEXT NOT NULL, version INTEGER NOT NULL, input BLOB NOT NULL,
				status TEXT NOT NULL, phase TEXT NOT NULL, checkpoint BLOB, park BLOB,
				wake BLOB, result BLOB, error TEXT NOT NULL DEFAULT '', held_status TEXT NOT NULL DEFAULT ''`
			if ver >= 2 {
				taskCols += `, cancel_requested INTEGER NOT NULL DEFAULT 0, cancel_reason TEXT NOT NULL DEFAULT ''`
			}
			if ver >= 5 {
				taskCols += `, background INTEGER NOT NULL DEFAULT 0, restarts INTEGER NOT NULL DEFAULT 0, abort_running INTEGER NOT NULL DEFAULT 0`
			}
			docDDL := `CREATE TABLE documents (key TEXT NOT NULL, revision INTEGER NOT NULL, version INTEGER NOT NULL, value BLOB NOT NULL, PRIMARY KEY (key, revision));
				INSERT INTO documents (key, revision, version, value) VALUES ('gopi.conversation', 1, 1, '{"count":0}');`
			if ver >= 3 {
				docDDL = `CREATE TABLE commits (seq INTEGER PRIMARY KEY, changes BLOB NOT NULL DEFAULT '{}');
					INSERT INTO commits (seq, changes) VALUES (1, '{}');
					CREATE TABLE document_records (id INTEGER PRIMARY KEY, owner INTEGER, key TEXT NOT NULL, created_at INTEGER NOT NULL, retired_at INTEGER);
					CREATE TABLE documents (document_id INTEGER NOT NULL, revision INTEGER NOT NULL, version INTEGER NOT NULL, value BLOB NOT NULL, commit_seq INTEGER NOT NULL, PRIMARY KEY (document_id, revision));
					INSERT INTO document_records (id, key, created_at) VALUES (1, 'gopi.conversation', 1);
					INSERT INTO documents (document_id, revision, version, value, commit_seq) VALUES (1, 1, 1, '{"count":0}', 1);`
			}
			ddl := fmt.Sprintf(`
				CREATE TABLE tasks (%s);
				CREATE TABLE tools (
					task_id INTEGER NOT NULL, key TEXT NOT NULL, intent_id TEXT NOT NULL UNIQUE,
					name TEXT NOT NULL, arguments BLOB NOT NULL, replay TEXT NOT NULL,
					status TEXT NOT NULL, result BLOB, error TEXT NOT NULL DEFAULT '',
					PRIMARY KEY (task_id, key)
				);
				%s
				PRAGMA user_version = %d;
			`, taskCols, docDDL, ver)
			if _, err := db.Exec(ddl); err != nil {
				t.Fatalf("create v%d fixture: %v", ver, err)
			}
			_ = db.Close()

			owner, err := durable.AcquireOwnership(p)
			if err != nil {
				t.Fatalf("AcquireOwnership v%d: %v", ver, err)
			}
			raw, err := owner.InspectRaw(ctx)
			_ = owner.Close()
			if err != nil {
				t.Fatalf("InspectRaw v%d: %v", ver, err)
			}
			if raw.SchemaVersion != ver {
				t.Fatalf("v%d SchemaVersion = %d", ver, raw.SchemaVersion)
			}
			verdict := daemon.CheckRecoverySafety(ctx, daemon.SafetyCheckInput{SessionDB: p, Raw: raw})
			if !verdict.Safe {
				t.Fatalf("v%d CheckRecoverySafety unexpected unsafe: %+v", ver, verdict)
			}
			snap, err := durablesession.ReadTranscriptSnapshot(ctx, p)
			if err != nil {
				t.Fatalf("ReadTranscriptSnapshot v%d: %v", ver, err)
			}
			if snap.SchemaVersion != ver || snap.Uninitialized {
				t.Fatalf("v%d ReadTranscriptSnapshot = %+v", ver, snap)
			}
			// Verify PRAGMA user_version was untouched.
			db2, _ := sql.Open("sqlite", p)
			var gotVer int
			_ = db2.QueryRow("PRAGMA user_version").Scan(&gotVer)
			_ = db2.Close()
			if gotVer != ver {
				t.Fatalf("v%d mutated user_version to %d", ver, gotVer)
			}
		})
	}
}

func mustReadFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", path, err)
	}
	return string(data)
}

type ctxScriptedProvider struct {
	fn func(ctx context.Context, req agent.Request) (agent.Reply, error)
}

func (p *ctxScriptedProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	reply, err := p.fn(ctx, req)
	if err != nil {
		return agent.Reply{}, err
	}
	if emit != nil {
		for _, blk := range reply.Content {
			_ = emit(blk)
		}
	}
	return reply, nil
}
