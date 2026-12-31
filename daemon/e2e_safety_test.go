package daemon_test

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/sdk"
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
	if os.Getenv("DURA_E2E2_CRASH_ON_TAG") == in.Tag {
		fmt.Println("READY_FOR_SIGKILL")
		select {}
	}
	return []agent.Block{{Type: "text", Text: "executed " + in.Tag}}, nil
}

// TestE2E2SubprocessHelper runs a real process for SIGKILL during ReplayUnsafe tool execution.
func TestE2E2SubprocessHelper(t *testing.T) {
	t.Parallel()
	if os.Getenv("DURA_E2E2_SUBPROC") != "1" {
		return
	}
	ctx := context.Background()
	workDir := os.Getenv("DURA_E2E2_WORKDIR")
	dbPath := os.Getenv("DURA_E2E2_DB")
	logFile := os.Getenv("DURA_E2E2_LOG")
	tag := os.Getenv("DURA_E2E2_CRASH_ON_TAG")
	turnKey := os.Getenv("DURA_E2E2_TURNKEY")
	callID := os.Getenv("DURA_E2E2_CALLID")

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
		"DURA_E2E2_SUBPROC=1",
		"DURA_E2E2_WORKDIR="+workDir,
		"DURA_E2E2_DB="+dbPath,
		"DURA_E2E2_LOG="+logFile,
		"DURA_E2E2_CRASH_ON_TAG="+tag,
		"DURA_E2E2_TURNKEY="+turnKey,
		"DURA_E2E2_CALLID="+callID,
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

// E2E-2A: ReplayUnsafe SIGKILL -> needs_attention (tool strictly executed once),
// --intent approve unblocks ID1 while a NEW unsafe intent ID2 still blocks!
func TestE2E2_ReplayUnsafeSIGKILLAndIntentApprove(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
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
	preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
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

	// Start durad: must block in needs_attention (incident_seq=1), and NEVER re-execute tool #1!
	prov := &scriptedProvider{handler: func(call int, req agent.Request) (agent.Reply, error) {
		return agent.Reply{
			Content:    []agent.Block{{Type: "text", Text: "acknowledged and finished"}},
			StopReason: "stop",
		}, nil
	}}
	tool := &unsafeSideEffectTool{name: "unsafe_fire", version: "v1", logFile: logFile}
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:        dataDir,
		HomeDir:        filepath.Join(root, "home"),
		DefaultCWD:     workDir,
		SessionFactory: &customToolSessionFactory{prov: prov, tools: []agent.Tool{tool}},
		TickInterval:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}

	waitForCondition(t, 5*time.Second, "s-unsafe needs_attention", func() bool {
		r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-unsafe")
		return ok && r.State == daemon.RunStateNeedsAttention && r.Reason == "replay_unsafe_interrupted" && r.IncidentSeq == 1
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
	// intentID1 is acknowledged, but NEW intentID2 MUST STILL BLOCK and bump incident_seq to 2!
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}
	runUnsafeSIGKILLSubproc(t, workDir, dbPath, logFile, "second", "turn-unsafe-2", "call-u2")

	// Mark run active again in daemon.db.
	reStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	if err := reStore.MarkTurnActive(ctx, "s-unsafe", "turn-unsafe-2", "turn-unsafe-2", false); err != nil {
		t.Fatal(err)
	}
	_ = reStore.Close()

	d2, err := daemon.Start(ctx, daemon.Config{
		DataDir:        dataDir,
		HomeDir:        filepath.Join(root, "home"),
		DefaultCWD:     workDir,
		SessionFactory: &customToolSessionFactory{prov: prov, tools: []agent.Tool{tool}},
		TickInterval:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start #2: %v", err)
	}
	defer d2.Close()

	waitForCondition(t, 5*time.Second, "s-unsafe blocked again on new intentID2", func() bool {
		r, ok, _ := d2.Store().GetSupervisedRun(ctx, "s-unsafe")
		return ok && r.State == daemon.RunStateNeedsAttention && r.Reason == "replay_unsafe_interrupted" && r.IncidentSeq == 2
	})
}

// E2E-2C: failed & canceled turns are NEVER misclassified as completed;
// ephemeral_mcp_bound & tool_fingerprint_mismatch -> needs_attention;
// pending_* mode switch recovery promotes matching pending_* candidate!
func TestE2E2_FailedCanceledEphemeralMCPAndFingerprintMismatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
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
	preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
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
		DataDir:        dataDir,
		HomeDir:        filepath.Join(root, "home"),
		DefaultCWD:     workDir,
		SessionFactory: &customToolSessionFactory{prov: okProv, tools: []agent.Tool{v2Tool}},
		TickInterval:   25 * time.Millisecond,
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
	t.Parallel()
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	prov := &ctxScriptedProvider{fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
	}}
	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		Provider:           prov,
		Model:              "test-model",
		DefaultSandboxMode: "danger-full-access",
		AutoRetry:          false,
	})
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:        dataDir,
		HomeDir:        filepath.Join(root, "home"),
		DefaultCWD:     workDir,
		Model:          "test-model",
		SessionFactory: factory,
		TickInterval:   25 * time.Millisecond,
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

	// 1. Candidate build failure (invalid mode) must leave active_exec_mode='danger-full-access' and pending_exec_mode=''!
	badMode := c.call("session/set_mode", map[string]any{"sessionId": sid, "modeId": "nonexistent_mode"})
	if badMode["error"] == nil {
		t.Fatalf("expected invalid mode rejected, got %+v", badMode)
	}
	run, _, _ := d.Store().GetSupervisedRun(ctx, sid)
	if run.ActiveExecMode != "danger-full-access" || run.PendingExecMode != "" {
		t.Fatalf("candidate failure mutated daemon.db: active=%q pending=%q", run.ActiveExecMode, run.PendingExecMode)
	}

	// 2. Valid switch danger-full-access -> read-only commits pending_* -> active_* and clears pending_*.
	okMode := c.call("session/set_mode", map[string]any{"sessionId": sid, "modeId": "read-only"})
	if okMode["error"] != nil {
		t.Fatalf("set_mode read-only failed: %v", okMode["error"])
	}
	run, _, _ = d.Store().GetSupervisedRun(ctx, sid)
	if run.ActiveExecMode != "read-only" || run.PendingExecMode != "" {
		t.Fatalf("after valid switch: active=%q pending=%q, want active=read-only pending=''", run.ActiveExecMode, run.PendingExecMode)
	}

	// 3. Run a turn in read-only mode (pins read-only tool fingerprints), close ACP client,
	// simulate crash mid-switch (active=danger-full-access, pending=read-only, state=active) -> Supervisor
	// matches pending_exec_mode=read-only via VerifyRecoveredToolFingerprints and promotes it!
	pRes := c.call("session/prompt", map[string]any{
		"sessionId": sid,
		"prompt":    []any{map[string]any{"type": "text", "text": "read-only turn"}},
	})
	if pRes["error"] != nil {
		t.Fatalf("prompt in read-only: %v", pRes["error"])
	}
	_ = c.call("session/close", map[string]any{"sessionId": sid})

	run, _, _ = d.Store().GetSupervisedRun(ctx, sid)
	run.ActiveExecMode = "danger-full-access"
	run.PendingExecMode = "read-only"
	run.State = daemon.RunStateActive
	if err := d.Store().UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatal(err)
	}

	waitForCondition(t, 5*time.Second, "pending_exec_mode promoted on recovery", func() bool {
		r, ok, _ := d.Store().GetSupervisedRun(ctx, sid)
		return ok && r.State == daemon.RunStateCompleted && r.ActiveExecMode == "read-only" && r.PendingExecMode == ""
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

// E2E-2D: Legacy DB artifacts are rejected outright by the terminal schema;
// a v0 file stays uninitialized and the read paths never mutate user_version.
func TestE2E2_LegacySchemasRejectedAndV0Uninitialized(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for ver := 1; ver <= 7; ver++ {
		t.Run(fmt.Sprintf("v%d", ver), func(t *testing.T) {
			p := filepath.Join(t.TempDir(), fmt.Sprintf("legacy_v%d.sqlite", ver))
			db, err := sql.Open("sqlite", p)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(fmt.Sprintf(`
				CREATE TABLE tasks (id INTEGER PRIMARY KEY, request_key TEXT NOT NULL);
				PRAGMA user_version = %d;
			`, ver)); err != nil {
				t.Fatal(err)
			}
			_ = db.Close()

			owner, err := durable.AcquireOwnership(p)
			if err != nil {
				t.Fatalf("AcquireOwnership v%d: %v", ver, err)
			}
			_, err = owner.InspectRaw(ctx)
			_ = owner.Close()
			if !errors.Is(err, durable.ErrUnsupportedSchema) {
				t.Fatalf("InspectRaw v%d error = %v, want ErrUnsupportedSchema", ver, err)
			}
			if _, err := durablesession.ReadTranscriptSnapshot(ctx, p); !errors.Is(err, durable.ErrUnsupportedSchema) {
				t.Fatalf("ReadTranscriptSnapshot v%d error = %v, want ErrUnsupportedSchema", ver, err)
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

	t.Run("v0", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "empty_v0.sqlite")
		db, err := sql.Open("sqlite", p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE TABLE dummy (x INT)`); err != nil {
			t.Fatal(err)
		}
		_ = db.Close()
		snap, err := durablesession.ReadTranscriptSnapshot(ctx, p)
		if err != nil {
			t.Fatalf("ReadTranscriptSnapshot v0: %v", err)
		}
		if !snap.Uninitialized || snap.SchemaVersion != 0 {
			t.Fatalf("v0 snapshot = %+v, want Uninitialized", snap)
		}
	})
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

// streamingCommandTool is a ReplayUnsafe tool with a {"command": ...} schema
// that emits partial output and optionally pauses until SQLite flushes it so a
// subprocess test can deliver a deterministic SIGKILL mid-stream.
type streamingCommandTool struct {
	name          string
	version       string
	logFile       string
	dbPath        string
	partialOutput string
	waitForTools  int
	signalReady   func()
}

func (s *streamingCommandTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        s.name,
		Description: "ReplayUnsafe streaming command tool for E2E crash tests",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"command":{"type":"string"}},"required":["command"]}`),
	}
}

func (s *streamingCommandTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayUnsafe }

func (s *streamingCommandTool) DurableToolVersion() string { return s.version }

func (s *streamingCommandTool) Execute(ctx context.Context, raw json.RawMessage, update func(string)) ([]agent.Block, error) {
	var in struct {
		Command string `json:"command"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(s.logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	_, writeErr := f.WriteString(in.Command + "\n")
	closeErr := f.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return nil, err
	}
	if update != nil && s.partialOutput != "" {
		update(s.partialOutput)
	}
	if s.waitForTools > 0 && s.dbPath != "" {
		deadline := time.Now().Add(10 * time.Second)
		for {
			snap, snapErr := durable.ReadRawSnapshot(ctx, s.dbPath)
			if snapErr == nil {
				flushed := 0
				for _, rec := range snap.Tools {
					if rec.Status == durable.ToolIntentStatus && rec.PartialOutput != "" {
						flushed++
					}
				}
				if flushed >= s.waitForTools {
					if s.signalReady != nil {
						s.signalReady()
					}
					select {}
				}
			}
			if time.Now().After(deadline) {
				return nil, fmt.Errorf("timed out waiting for %d flushed partial_output tool(s)", s.waitForTools)
			}
			time.Sleep(15 * time.Millisecond)
		}
	}
	return []agent.Block{{Type: "text", Text: "executed " + in.Command}}, nil
}

// TestE2EPartialStreamCrashHelper runs inside a child test process to emit
// persisted partial output and receive a real SIGKILL mid-execution.
func TestE2EPartialStreamCrashHelper(t *testing.T) {
	if os.Getenv("DURA_E2E_PARTIAL_SUBPROC") != "1" {
		return
	}
	ctx := context.Background()
	workDir := os.Getenv("DURA_E2E_PARTIAL_WORKDIR")
	dbPath := os.Getenv("DURA_E2E_PARTIAL_DB")
	logFile := os.Getenv("DURA_E2E_PARTIAL_LOG")
	toolName := os.Getenv("DURA_E2E_PARTIAL_TOOL")
	command := os.Getenv("DURA_E2E_PARTIAL_CMD")
	partialOut := os.Getenv("DURA_E2E_PARTIAL_OUTPUT")
	turnKey := os.Getenv("DURA_E2E_PARTIAL_TURNKEY")
	callID := os.Getenv("DURA_E2E_PARTIAL_CALLID")
	mixedSubagent := os.Getenv("DURA_E2E_PARTIAL_MIXED_SUBAGENT") == "1"

	var readyOnce sync.Once
	signalReady := func() {
		readyOnce.Do(func() {
			fmt.Println("READY_FOR_SIGKILL")
		})
	}
	waitCount := 1
	if mixedSubagent {
		waitCount = 2
	}

	rootTool := &streamingCommandTool{
		name:          toolName,
		version:       "v1",
		logFile:       logFile,
		dbPath:        dbPath,
		partialOutput: partialOut,
		waitForTools:  waitCount,
		signalReady:   signalReady,
	}
	rootProv := &scriptedProvider{handler: func(int, agent.Request) (agent.Reply, error) {
		return agent.Reply{
			Content: []agent.Block{{
				Type:      "tool_call",
				ID:        callID,
				Name:      toolName,
				Arguments: json.RawMessage(fmt.Sprintf(`{"command":%q}`, command)),
			}},
			StopReason: "tool_use",
		}, nil
	}}

	opts := durablesession.Options{}
	if mixedSubagent {
		childTool := &streamingCommandTool{
			name:          "bash",
			version:       "v1",
			logFile:       logFile + ".child",
			dbPath:        dbPath,
			partialOutput: "sub-ro-output\n",
			waitForTools:  waitCount,
			signalReady:   signalReady,
		}
		childProv := &scriptedProvider{handler: func(int, agent.Request) (agent.Reply, error) {
			return agent.Reply{
				Content: []agent.Block{{
					Type:      "tool_call",
					ID:        "call-sub-ro-1",
					Name:      "bash",
					Arguments: json.RawMessage(`{"command":"ls -la"}`),
				}},
				StopReason: "tool_use",
			}, nil
		}}
		opts.ChildResolver = func(_ context.Context, _ *durablesession.Session, _ string) (durablesession.ChildSpec, error) {
			return durablesession.ChildSpec{
				Config: sdk.Config{
					CWD:      workDir,
					Provider: childProv,
					Model:    "test-model",
					Tools:    []agent.Tool{childTool},
					Controls: sdk.NewControls(false),
				},
			}, nil
		}
	}

	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		CWD:      workDir,
		Provider: rootProv,
		Model:    "test-model",
		Tools:    []agent.Tool{rootTool},
		Controls: sdk.NewControls(false),
	}, opts)
	if err != nil {
		t.Fatalf("OpenWithOptions: %v", err)
	}
	defer func() { _ = s.Close() }()

	if mixedSubagent {
		if err := s.Transaction(ctx, func(tx *durable.Tx) error {
			if err := tx.PutDocument(orchestrate.SubagentsDocument, orchestrate.SubagentTreeState{
				Agents: map[string]orchestrate.SubagentRecord{
					"sub-ro": {
						ID:      "sub-ro",
						Depth:   1,
						Sandbox: "read-only",
						Network: false,
						WorkDir: workDir,
					},
				},
			}); err != nil {
				return err
			}
			_, err := s.SubmitChildTurnTx(tx, durablesession.ChildTurnRequest{
				ConversationID: "sub-ro",
				TurnKey:        "subagent:sub-ro:turn:1",
				Prompt:         "inspect read-only files",
			})
			return err
		}); err != nil {
			t.Fatalf("seed mixed subagent: %v", err)
		}
		s.EnsureBackgroundScheduler()
	}

	_ = s.PromptMessageWithKey(ctx, turnKey, agent.Message{
		Role:    "user",
		Content: []agent.Block{{Type: "text", Text: "run " + command}},
	})
}

func runPartialStreamSIGKILL(t *testing.T, workDir, dbPath, logFile, toolName, command, partialOut, turnKey, callID string, mixedSubagent bool) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestE2EPartialStreamCrashHelper$")
	env := append(os.Environ(),
		"DURA_E2E_PARTIAL_SUBPROC=1",
		"DURA_E2E_PARTIAL_WORKDIR="+workDir,
		"DURA_E2E_PARTIAL_DB="+dbPath,
		"DURA_E2E_PARTIAL_LOG="+logFile,
		"DURA_E2E_PARTIAL_TOOL="+toolName,
		"DURA_E2E_PARTIAL_CMD="+command,
		"DURA_E2E_PARTIAL_OUTPUT="+partialOut,
		"DURA_E2E_PARTIAL_TURNKEY="+turnKey,
		"DURA_E2E_PARTIAL_CALLID="+callID,
	)
	if mixedSubagent {
		env = append(env, "DURA_E2E_PARTIAL_MIXED_SUBAGENT=1")
	}
	cmd.Env = env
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

type capturingResumeProvider struct {
	mu       sync.Mutex
	toolMsgs []agent.Message
}

func (p *capturingResumeProvider) Stream(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	p.mu.Lock()
	for _, msg := range req.Messages {
		if msg.Role == "tool" {
			p.toolMsgs = append(p.toolMsgs, msg)
		}
	}
	p.mu.Unlock()
	return agent.Reply{
		Content:    []agent.Block{{Type: "text", Text: "inspected partial output and completed"}},
		StopReason: "stop",
	}, nil
}

func (p *capturingResumeProvider) lastToolText() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.toolMsgs) == 0 || len(p.toolMsgs[len(p.toolMsgs)-1].Content) == 0 {
		return ""
	}
	return p.toolMsgs[len(p.toolMsgs)-1].Content[0].Text
}

type childCapableToolFactory struct {
	prov       agent.Provider
	rootTools  []agent.Tool
	childTools map[string][]agent.Tool
}

func (f *childCapableToolFactory) OpenSession(ctx context.Context, p daemon.SessionOpenParams) (daemon.ManagedSession, error) {
	base := &customToolSessionFactory{prov: f.prov, tools: f.rootTools}
	return base.OpenSession(ctx, p)
}

func (f *childCapableToolFactory) BuildToolCatalog(_ context.Context, _ daemon.SessionOpenParams) ([]agent.Tool, func() error, error) {
	return f.rootTools, nil, nil
}

func (f *childCapableToolFactory) BuildToolCandidate(_ context.Context, name string, _ daemon.SessionOpenParams, childIDs []string, _ durable.RawInspection) (daemon.ToolCandidate, func() error, error) {
	cm := make(map[string][]agent.Tool, len(childIDs))
	for _, cid := range childIDs {
		if tools, ok := f.childTools[cid]; ok {
			cm[cid] = tools
		}
	}
	return daemon.ToolCandidate{Name: name, Tools: f.rootTools, ChildTools: cm}, nil, nil
}

func mustPolicyJSON(t *testing.T, mode policy.SandboxMode) string {
	t.Helper()
	raw, err := (policy.EffectivePolicy{
		Version:     policy.PolicySnapshotVersion,
		SandboxMode: mode,
	}).MarshalSnapshot()
	if err != nil {
		t.Fatalf("MarshalSnapshot(%s): %v", mode, err)
	}
	return raw
}

func assertModelSawPartialAndDiagnostic(t *testing.T, gotText, wantTool, wantPartial string) {
	t.Helper()
	for _, want := range []string{
		"[Tool execution interrupted]",
		fmt.Sprintf("Tool %q was interrupted", wantTool),
		"Partial output captured before interruption:",
		wantPartial,
		"IMPORTANT: Do NOT blindly re-run this tool assuming nothing happened.",
	} {
		if !strings.Contains(gotText, want) {
			t.Fatalf("resumed model tool_result missing %q:\n%s", want, gotText)
		}
	}
}

func assertAutoContinueAuditEvent(t *testing.T, store *daemon.Store, sessionID, wantKind, wantTool, wantCmd, wantPartial string) {
	t.Helper()
	events, err := store.ListDaemonEvents(context.Background(), 100, "supervisor")
	if err != nil {
		t.Fatalf("ListDaemonEvents: %v", err)
	}
	for _, ev := range events {
		if ev.Kind != "replay_unsafe_auto_continued" || ev.SessionID != sessionID {
			continue
		}
		var meta struct {
			Count int                             `json:"count"`
			Tools []daemon.InterruptedToolSummary `json:"tools"`
		}
		if err := json.Unmarshal([]byte(ev.MetaJSON), &meta); err != nil {
			t.Fatalf("unmarshal audit event meta %q: %v", ev.MetaJSON, err)
		}
		if meta.Count != 1 || len(meta.Tools) != 1 {
			t.Fatalf("unexpected audit meta: %+v", meta)
		}
		got := meta.Tools[0]
		if got.AutoContinueKind != wantKind || got.ToolName != wantTool || got.Command != wantCmd || got.PartialOutput != wantPartial {
			t.Fatalf("audit tool summary = %+v, want kind=%q tool=%q cmd=%q partial=%q", got, wantKind, wantTool, wantCmd, wantPartial)
		}
		return
	}
	t.Fatalf("missing replay_unsafe_auto_continued audit event for session %q in %+v", sessionID, events)
}

func isolateTestEnv(t *testing.T) (root, dataDir, workDir, homeDir string) {
	t.Helper()
	root = shortTempDir(t)
	dataDir = filepath.Join(root, "data")
	workDir = filepath.Join(root, "work")
	homeDir = filepath.Join(root, "home")
	memDir := filepath.Join(root, "mem")
	for _, dir := range []string{dataDir, workDir, homeDir, memDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("HOME", homeDir)
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", memDir)
	return root, dataDir, workDir, homeDir
}

// Test 1: Local workspace-write bash crashes mid-stream with flushed partial
// output -> fail-closed blocks with NeedsAttention, SupervisedRun.InterruptedTools
// persisted & returned in daemon status snapshots; after ack-interrupted,
// InterruptedTools clears and resumed turn passes captured partial output +
// anti-blind-rerun diagnostic to the model.
func TestE2E_PartialOutputWorkspaceWriteFailClosedAndAckResume(t *testing.T) {
	ctx := context.Background()
	root, dataDir, workDir, homeDir := isolateTestEnv(t)
	dbPath := filepath.Join(root, "s-bash-ww.sqlite")
	logFile := filepath.Join(root, "bash-ww.log")
	const (
		cmdStr     = "echo step1 && sleep 60"
		partialOut = "step-1 output\nstep-2 progress\n"
	)

	runPartialStreamSIGKILL(t, workDir, dbPath, logFile, "bash", cmdStr, partialOut, "turn-ww-1", "call-ww-1", false)

	preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID:             "s-bash-ww",
		SessionDB:             dbPath,
		CWD:                   workDir,
		Source:                "acp",
		State:                 daemon.RunStateActive,
		Model:                 "test-model",
		ActiveExecMode:        "workspace-write",
		PolicySnapshotVersion: policy.PolicySnapshotVersion,
		ActivePolicyJSON:      mustPolicyJSON(t, policy.SandboxWorkspaceWrite),
		BaseTurnKey:           "turn-ww-1",
		ActiveAttemptKey:      "turn-ww-1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := preStore.Close(); err != nil {
		t.Fatal(err)
	}

	prov := &capturingResumeProvider{}
	tool := &streamingCommandTool{name: "bash", version: "v1", logFile: logFile}
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            dataDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		DisableMemoryLoops: true,
		SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{tool}},
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("d.Close: %v", err)
		}
	}()

	waitForCondition(t, 5*time.Second, "s-bash-ww needs_attention with interruptedTools", func() bool {
		r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-bash-ww")
		return ok && r.State == daemon.RunStateNeedsAttention && r.Reason == "replay_unsafe_interrupted" && len(r.InterruptedTools) == 1
	})

	// Verify persisted SupervisedRun.InterruptedTools and HTTP /daemon/status snapshot.
	status, err := daemon.FetchStatus(ctx, dataDir)
	if err != nil {
		t.Fatalf("FetchStatus: %v", err)
	}
	if status.InterruptedPolicy != daemon.InterruptedPolicyFailClosed {
		t.Fatalf("status.InterruptedPolicy = %q, want fail-closed", status.InterruptedPolicy)
	}
	var foundRun *daemon.SupervisedRun
	for i := range status.SupervisedRuns {
		if status.SupervisedRuns[i].SessionID == "s-bash-ww" {
			foundRun = &status.SupervisedRuns[i]
			break
		}
	}
	if foundRun == nil || len(foundRun.InterruptedTools) != 1 {
		t.Fatalf("status snapshot missing InterruptedTools for s-bash-ww: %+v", status.SupervisedRuns)
	}
	sum := foundRun.InterruptedTools[0]
	if sum.ToolName != "bash" || sum.Command != cmdStr || sum.PartialOutput != partialOut || sum.ArgumentsPreview == "" || sum.AutoContinueKind != "" {
		t.Fatalf("unexpected InterruptedTools[0] = %+v", sum)
	}

	// Tool must not have re-executed while blocked.
	if lines := strings.Split(strings.TrimSpace(mustReadFile(t, logFile)), "\n"); len(lines) != 1 {
		t.Fatalf("expected 1 execution before approve, got %v", lines)
	}

	// Approve via ack-interrupted (auto-collecting blocking intents).
	approved, err := daemon.SendApprove(ctx, dataDir, daemon.ApproveRequest{
		SessionDB: dbPath,
		Action:    "ack-interrupted",
	})
	if err != nil {
		t.Fatalf("SendApprove: %v", err)
	}
	if len(approved.InterruptedTools) != 0 {
		t.Fatalf("expected InterruptedTools cleared after approve, got %+v", approved.InterruptedTools)
	}

	waitForCondition(t, 5*time.Second, "s-bash-ww completed after ack", func() bool {
		r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-bash-ww")
		return ok && r.State == daemon.RunStateCompleted && len(r.InterruptedTools) == 0
	})

	// Tool must STILL have executed strictly once, and model received partial output + diagnostic.
	if lines := strings.Split(strings.TrimSpace(mustReadFile(t, logFile)), "\n"); len(lines) != 1 {
		t.Fatalf("bash tool re-executed after ack! log=%v", lines)
	}
	assertModelSawPartialAndDiagnostic(t, prov.lastToolText(), "bash", partialOut)
}

// Test 2: sandbox_exec (OpenSandbox) interrupted -> auto-continued by default
// (autoContinueKind="opensandbox") + replay_unsafe_auto_continued audit event.
func TestE2E_OpenSandboxAutoContinueByDefault(t *testing.T) {
	ctx := context.Background()
	root, dataDir, workDir, homeDir := isolateTestEnv(t)
	dbPath := filepath.Join(root, "s-opensandbox.sqlite")
	logFile := filepath.Join(root, "opensandbox.log")
	const (
		cmdStr     = "pytest -q"
		partialOut = "collected 12 items\ntest_a.py .\n"
	)

	runPartialStreamSIGKILL(t, workDir, dbPath, logFile, policy.OpenSandboxToolName, cmdStr, partialOut, "turn-os-1", "call-os-1", false)

	preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
		SessionID:             "s-opensandbox",
		SessionDB:             dbPath,
		CWD:                   workDir,
		Source:                "acp",
		State:                 daemon.RunStateActive,
		Model:                 "test-model",
		ActiveExecMode:        "workspace-write",
		PolicySnapshotVersion: policy.PolicySnapshotVersion,
		ActivePolicyJSON:      mustPolicyJSON(t, policy.SandboxWorkspaceWrite),
		BaseTurnKey:           "turn-os-1",
		ActiveAttemptKey:      "turn-os-1",
	}); err != nil {
		t.Fatal(err)
	}
	if err := preStore.Close(); err != nil {
		t.Fatal(err)
	}

	prov := &capturingResumeProvider{}
	tool := &streamingCommandTool{name: policy.OpenSandboxToolName, version: "v1", logFile: logFile}
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            dataDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		DisableMemoryLoops: true,
		SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{tool}},
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("d.Close: %v", err)
		}
	}()

	waitForCondition(t, 5*time.Second, "s-opensandbox auto-continued to completed", func() bool {
		r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-opensandbox")
		return ok && r.State == daemon.RunStateCompleted
	})

	if lines := strings.Split(strings.TrimSpace(mustReadFile(t, logFile)), "\n"); len(lines) != 1 {
		t.Fatalf("sandbox_exec was re-executed on auto-continue! log=%v", lines)
	}
	assertModelSawPartialAndDiagnostic(t, prov.lastToolText(), policy.OpenSandboxToolName, partialOut)
	assertAutoContinueAuditEvent(t, d.Store(), "s-opensandbox", "opensandbox", policy.OpenSandboxToolName, cmdStr, partialOut)
}

// Test 3: Local read-only sandbox bash auto-continues by default
// (autoContinueKind="read_only_bash") + audit event; mixed workspace-write
// parent + read-only subagent strictly isolates by ConversationID; unsettled
// pending mode switch forces fail-closed.
func TestE2E_ReadOnlyBashAutoContinueAndIsolationAndPendingSwitch(t *testing.T) {
	ctx := context.Background()

	t.Run("read_only_bash_auto_continues", func(t *testing.T) {
		root, dataDir, workDir, homeDir := isolateTestEnv(t)
		dbPath := filepath.Join(root, "s-ro-bash.sqlite")
		logFile := filepath.Join(root, "ro-bash.log")
		const (
			cmdStr     = "grep -rn TODO ."
			partialOut = "a.go:1: TODO fix\n"
		)

		runPartialStreamSIGKILL(t, workDir, dbPath, logFile, "bash", cmdStr, partialOut, "turn-ro-1", "call-ro-1", false)

		preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
		if err != nil {
			t.Fatal(err)
		}
		if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
			SessionID:             "s-ro-bash",
			SessionDB:             dbPath,
			CWD:                   workDir,
			Source:                "acp",
			State:                 daemon.RunStateActive,
			Model:                 "test-model",
			ActiveExecMode:        "read-only",
			PolicySnapshotVersion: policy.PolicySnapshotVersion,
			ActivePolicyJSON:      mustPolicyJSON(t, policy.SandboxReadOnly),
			BaseTurnKey:           "turn-ro-1",
			ActiveAttemptKey:      "turn-ro-1",
		}); err != nil {
			t.Fatal(err)
		}
		if err := preStore.Close(); err != nil {
			t.Fatal(err)
		}

		prov := &capturingResumeProvider{}
		tool := &streamingCommandTool{name: "bash", version: "v1", logFile: logFile}
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            dataDir,
			HomeDir:            homeDir,
			DefaultCWD:         workDir,
			DisableMemoryLoops: true,
			SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{tool}},
			TickInterval:       25 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("daemon.Start: %v", err)
		}
		defer func() {
			if err := d.Close(); err != nil {
				t.Errorf("d.Close: %v", err)
			}
		}()

		waitForCondition(t, 5*time.Second, "s-ro-bash auto-continued to completed", func() bool {
			r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-ro-bash")
			return ok && r.State == daemon.RunStateCompleted
		})

		if lines := strings.Split(strings.TrimSpace(mustReadFile(t, logFile)), "\n"); len(lines) != 1 {
			t.Fatalf("read-only bash re-executed! log=%v", lines)
		}
		assertModelSawPartialAndDiagnostic(t, prov.lastToolText(), "bash", partialOut)
		assertAutoContinueAuditEvent(t, d.Store(), "s-ro-bash", "read_only_bash", "bash", cmdStr, partialOut)
	})

	t.Run("mixed_workspace_write_parent_and_read_only_subagent_isolation", func(t *testing.T) {
		root, dataDir, workDir, homeDir := isolateTestEnv(t)
		dbPath := filepath.Join(root, "s-mixed.sqlite")
		logFile := filepath.Join(root, "mixed.log")
		const (
			rootCmd     = "echo root-write"
			rootPartial = "root-ww-output\n"
		)

		runPartialStreamSIGKILL(t, workDir, dbPath, logFile, "bash", rootCmd, rootPartial, "turn-mixed-1", "call-mixed-root", true)

		preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
		if err != nil {
			t.Fatal(err)
		}
		if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
			SessionID:             "s-mixed",
			SessionDB:             dbPath,
			CWD:                   workDir,
			Source:                "acp",
			State:                 daemon.RunStateActive,
			Model:                 "test-model",
			ActiveExecMode:        "workspace-write",
			PolicySnapshotVersion: policy.PolicySnapshotVersion,
			ActivePolicyJSON:      mustPolicyJSON(t, policy.SandboxWorkspaceWrite),
			BaseTurnKey:           "turn-mixed-1",
			ActiveAttemptKey:      "turn-mixed-1",
		}); err != nil {
			t.Fatal(err)
		}
		if err := preStore.Close(); err != nil {
			t.Fatal(err)
		}

		prov := &capturingResumeProvider{}
		bashTool := &streamingCommandTool{name: "bash", version: "v1", logFile: logFile}
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            dataDir,
			HomeDir:            homeDir,
			DefaultCWD:         workDir,
			DisableMemoryLoops: true,
			SessionFactory: &childCapableToolFactory{
				prov:       prov,
				rootTools:  []agent.Tool{bashTool},
				childTools: map[string][]agent.Tool{"sub-ro": {bashTool}},
			},
			TickInterval: 25 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("daemon.Start: %v", err)
		}
		defer func() {
			if err := d.Close(); err != nil {
				t.Errorf("d.Close: %v", err)
			}
		}()

		waitForCondition(t, 5*time.Second, "s-mixed blocked on parent workspace-write bash", func() bool {
			r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-mixed")
			return ok && r.State == daemon.RunStateNeedsAttention && r.Reason == "replay_unsafe_interrupted"
		})

		got, ok, err := d.Store().GetSupervisedRun(ctx, "s-mixed")
		if err != nil || !ok {
			t.Fatalf("GetSupervisedRun: ok=%v err=%v", ok, err)
		}
		// Only parent $root workspace-write bash should be blocking; sub-ro read-only bash is isolated.
		if len(got.InterruptedTools) != 1 || got.InterruptedTools[0].ConversationID != durable.RootConversationID ||
			got.InterruptedTools[0].Command != rootCmd || got.InterruptedTools[0].PartialOutput != rootPartial {
			t.Fatalf("expected only $root bash blocking, got InterruptedTools=%+v", got.InterruptedTools)
		}
	})

	t.Run("unsettled_pending_mode_switch_forces_fail_closed", func(t *testing.T) {
		root, dataDir, workDir, homeDir := isolateTestEnv(t)
		dbPath := filepath.Join(root, "s-pending-ro.sqlite")
		logFile := filepath.Join(root, "pending-ro.log")
		const (
			cmdStr     = "ls -la"
			partialOut = "file1.txt\n"
		)

		runPartialStreamSIGKILL(t, workDir, dbPath, logFile, "bash", cmdStr, partialOut, "turn-pend-1", "call-pend-1", false)

		preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
		if err != nil {
			t.Fatal(err)
		}
		if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
			SessionID:             "s-pending-ro",
			SessionDB:             dbPath,
			CWD:                   workDir,
			Source:                "acp",
			State:                 daemon.RunStateActive,
			Model:                 "test-model",
			ActiveExecMode:        "read-only",
			PendingExecMode:       "workspace-write",
			PolicySnapshotVersion: policy.PolicySnapshotVersion,
			ActivePolicyJSON:      mustPolicyJSON(t, policy.SandboxReadOnly),
			PendingPolicyJSON:     mustPolicyJSON(t, policy.SandboxWorkspaceWrite),
			BaseTurnKey:           "turn-pend-1",
			ActiveAttemptKey:      "turn-pend-1",
		}); err != nil {
			t.Fatal(err)
		}
		if err := preStore.Close(); err != nil {
			t.Fatal(err)
		}

		prov := &capturingResumeProvider{}
		tool := &streamingCommandTool{name: "bash", version: "v1", logFile: logFile}
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            dataDir,
			HomeDir:            homeDir,
			DefaultCWD:         workDir,
			DisableMemoryLoops: true,
			SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{tool}},
			TickInterval:       25 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("daemon.Start: %v", err)
		}
		defer func() {
			if err := d.Close(); err != nil {
				t.Errorf("d.Close: %v", err)
			}
		}()

		waitForCondition(t, 5*time.Second, "s-pending-ro fail-closed on unsettled mode switch", func() bool {
			r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-pending-ro")
			return ok && r.State == daemon.RunStateNeedsAttention && r.Reason == "replay_unsafe_interrupted"
		})

		got, ok, err := d.Store().GetSupervisedRun(ctx, "s-pending-ro")
		if err != nil || !ok || len(got.InterruptedTools) != 1 || got.InterruptedTools[0].Command != cmdStr {
			t.Fatalf("expected fail-closed InterruptedTools on pending switch, got %+v ok=%v err=%v", got, ok, err)
		}
	})
}

// Test 4: Explicit InterruptedPolicyAutoContinue on run and daemon auto-continues
// workspace-write bash (autoContinueKind="policy") + audit event + model receives
// partial output + anti-blind-rerun notice; per-run fail-closed overrides daemon default.
func TestE2E_ExplicitAutoContinuePolicyOnRunAndDaemon(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name         string
		daemonPolicy daemon.InterruptedRecoveryPolicy
		runPolicy    daemon.InterruptedRecoveryPolicy
		expectBlock  bool
	}{
		{
			name:         "run_override_auto_continue",
			daemonPolicy: daemon.InterruptedPolicyFailClosed,
			runPolicy:    daemon.InterruptedPolicyAutoContinue,
			expectBlock:  false,
		},
		{
			name:         "daemon_default_auto_continue",
			daemonPolicy: daemon.InterruptedPolicyAutoContinue,
			runPolicy:    "",
			expectBlock:  false,
		},
		{
			name:         "run_fail_closed_overrides_daemon_auto_continue",
			daemonPolicy: daemon.InterruptedPolicyAutoContinue,
			runPolicy:    daemon.InterruptedPolicyFailClosed,
			expectBlock:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root, dataDir, workDir, homeDir := isolateTestEnv(t)
			dbPath := filepath.Join(root, "s-pol.sqlite")
			logFile := filepath.Join(root, "pol.log")
			const (
				cmdStr     = "go test ./..."
				partialOut = "ok  pkg/a 0.1s\nFAIL pkg/b\n"
			)

			runPartialStreamSIGKILL(t, workDir, dbPath, logFile, "bash", cmdStr, partialOut, "turn-pol-1", "call-pol-1", false)

			preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
			if err != nil {
				t.Fatal(err)
			}
			if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
				SessionID:             "s-pol",
				SessionDB:             dbPath,
				CWD:                   workDir,
				Source:                "acp",
				State:                 daemon.RunStateActive,
				Model:                 "test-model",
				ActiveExecMode:        "workspace-write",
				PolicySnapshotVersion: policy.PolicySnapshotVersion,
				ActivePolicyJSON:      mustPolicyJSON(t, policy.SandboxWorkspaceWrite),
				InterruptedPolicy:     tc.runPolicy,
				BaseTurnKey:           "turn-pol-1",
				ActiveAttemptKey:      "turn-pol-1",
			}); err != nil {
				t.Fatal(err)
			}
			if err := preStore.Close(); err != nil {
				t.Fatal(err)
			}

			prov := &capturingResumeProvider{}
			tool := &streamingCommandTool{name: "bash", version: "v1", logFile: logFile}
			d, err := daemon.Start(ctx, daemon.Config{
				DataDir:            dataDir,
				HomeDir:            homeDir,
				DefaultCWD:         workDir,
				DisableMemoryLoops: true,
				InterruptedPolicy:  tc.daemonPolicy,
				SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{tool}},
				TickInterval:       25 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("daemon.Start: %v", err)
			}
			defer func() {
				if err := d.Close(); err != nil {
					t.Errorf("d.Close: %v", err)
				}
			}()

			if tc.expectBlock {
				waitForCondition(t, 5*time.Second, "s-pol blocked by run fail-closed override", func() bool {
					r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-pol")
					return ok && r.State == daemon.RunStateNeedsAttention && r.Reason == "replay_unsafe_interrupted" && len(r.InterruptedTools) == 1
				})
				return
			}

			waitForCondition(t, 5*time.Second, "s-pol auto-continued to completed", func() bool {
				r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-pol")
				return ok && r.State == daemon.RunStateCompleted
			})
			if lines := strings.Split(strings.TrimSpace(mustReadFile(t, logFile)), "\n"); len(lines) != 1 {
				t.Fatalf("bash tool re-executed! log=%v", lines)
			}
			assertModelSawPartialAndDiagnostic(t, prov.lastToolText(), "bash", partialOut)
			assertAutoContinueAuditEvent(t, d.Store(), "s-pol", "policy", "bash", cmdStr, partialOut)
		})
	}
}

func TestE2E_ReviewGate1Hardening(t *testing.T) {
	ctx := context.Background()

	t.Run("queue_without_run_does_not_trust_event_read_only_mode", func(t *testing.T) {
		root, dataDir, workDir, homeDir := isolateTestEnv(t)
		const evID = "ev-nr-1"
		sum := sha256.Sum256([]byte(evID))
		sessionID := "q-" + hex.EncodeToString(sum[:8])
		dbPath := filepath.Join(dataDir, "queue-sessions", sessionID+".sqlite")
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
			t.Fatal(err)
		}
		logFile := filepath.Join(root, "no-run.log")
		runPartialStreamSIGKILL(t, workDir, dbPath, logFile, "bash", "touch secret", "half\n", "turn-nr-1", "call-nr-1", false)

		prov := &capturingResumeProvider{}
		tool := &streamingCommandTool{name: "bash", version: "v1", logFile: logFile}
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            dataDir,
			HomeDir:            homeDir,
			DefaultCWD:         workDir,
			DisableMemoryLoops: true,
			SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{tool}},
			TickInterval:       25 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("daemon.Start: %v", err)
		}
		defer func() {
			if err := d.Close(); err != nil {
				t.Errorf("d.Close: %v", err)
			}
		}()

		if _, err := d.Store().EnqueueEvent(ctx, daemon.QueueEvent{
			ID:       evID,
			CWD:      workDir,
			Prompt:   "continue",
			ExecMode: "read-only",
		}); err != nil {
			t.Fatalf("EnqueueEvent: %v", err)
		}

		waitForCondition(t, 5*time.Second, "queue event blocked needs_attention", func() bool {
			r, ok, _ := d.Store().GetSupervisedRun(ctx, sessionID)
			if !ok || r.State != daemon.RunStateNeedsAttention || r.Reason != "replay_unsafe_interrupted" {
				return false
			}
			gotEv, evOK, _ := d.Store().GetQueueEvent(ctx, evID)
			return evOK && gotEv.Status == daemon.QueueStatusNeedsAttention
		})
		r, _, _ := d.Store().GetSupervisedRun(ctx, sessionID)
		if len(r.AcknowledgedIntentSet()) != 0 {
			t.Fatalf("expected zero acknowledged intents on fail-closed !hasRun queue, got %q", r.AcknowledgedIntentsJSON)
		}
	})

	t.Run("acp_open_mismatched_read_only_fingerprint_blocks_without_ack", func(t *testing.T) {
		root, dataDir, workDir, homeDir := isolateTestEnv(t)
		dbPath := filepath.Join(root, "s-ro-fp.sqlite")
		logFile := filepath.Join(root, "ro-fp.log")
		// Crash created with version "v1" bash tool; live read-only catalog uses version "v2-ro".
		runPartialStreamSIGKILL(t, workDir, dbPath, logFile, "bash", "echo write", "out\n", "turn-fp-1", "call-fp-1", false)

		preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
		if err != nil {
			t.Fatal(err)
		}
		if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
			SessionID:             "s-ro-fp",
			SessionDB:             dbPath,
			CWD:                   workDir,
			Source:                "acp",
			State:                 daemon.RunStateIdle,
			Model:                 "test-model",
			ActiveExecMode:        "read-only",
			PolicySnapshotVersion: policy.PolicySnapshotVersion,
			ActivePolicyJSON:      mustPolicyJSON(t, policy.SandboxReadOnly),
		}); err != nil {
			t.Fatal(err)
		}
		if err := preStore.Close(); err != nil {
			t.Fatal(err)
		}

		prov := &capturingResumeProvider{}
		liveROTool := &streamingCommandTool{name: "bash", version: "v2-ro", logFile: logFile}
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            dataDir,
			HomeDir:            homeDir,
			DefaultCWD:         workDir,
			DisableMemoryLoops: true,
			SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{liveROTool}},
			TickInterval:       50 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("daemon.Start: %v", err)
		}
		defer func() {
			if err := d.Close(); err != nil {
				t.Errorf("d.Close: %v", err)
			}
		}()

		_, err = d.Registry().OpenSession(ctx, "conn-1", acp.OpenSessionRequest{
			SessionID: "s-ro-fp",
			CWD:       workDir,
		})
		if err == nil || !strings.Contains(err.Error(), "tool_fingerprint_mismatch") {
			t.Fatalf("expected tool_fingerprint_mismatch, got err=%v", err)
		}
		r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-ro-fp")
		if !ok || r.State != daemon.RunStateNeedsAttention || r.Reason != "tool_fingerprint_mismatch" {
			t.Fatalf("expected NeedsAttention(tool_fingerprint_mismatch), got %+v", r)
		}
		if len(r.AcknowledgedIntentSet()) != 0 {
			t.Fatalf("mismatched fingerprint must NOT persist AcknowledgeIntents, got %q", r.AcknowledgedIntentsJSON)
		}
	})

	t.Run("acp_open_blocked_non_needs_attention_transitions_so_approve_works", func(t *testing.T) {
		root, dataDir, workDir, homeDir := isolateTestEnv(t)
		dbPath := filepath.Join(root, "s-acp-block.sqlite")
		logFile := filepath.Join(root, "acp-block.log")
		runPartialStreamSIGKILL(t, workDir, dbPath, logFile, "bash", "make deploy", "step 1\n", "turn-ab-1", "call-ab-1", false)

		// Put the run in terminal "canceled" state (like user-canceled session) or missing.
		preStore, err := daemon.OpenStore(ctx, filepath.Join(dataDir, daemon.DaemonDBFilename))
		if err != nil {
			t.Fatal(err)
		}
		if err := preStore.UpsertSupervisedRun(ctx, daemon.SupervisedRun{
			SessionID:             "s-acp-block",
			SessionDB:             dbPath,
			CWD:                   workDir,
			Source:                "acp",
			State:                 daemon.RunStateCanceled,
			Model:                 "test-model",
			ActiveExecMode:        "workspace-write",
			PolicySnapshotVersion: policy.PolicySnapshotVersion,
			ActivePolicyJSON:      mustPolicyJSON(t, policy.SandboxWorkspaceWrite),
		}); err != nil {
			t.Fatal(err)
		}
		if err := preStore.Close(); err != nil {
			t.Fatal(err)
		}

		prov := &capturingResumeProvider{}
		tool := &streamingCommandTool{name: "bash", version: "v1", logFile: logFile}
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            dataDir,
			HomeDir:            homeDir,
			DefaultCWD:         workDir,
			DisableMemoryLoops: true,
			SessionFactory:     &customToolSessionFactory{prov: prov, tools: []agent.Tool{tool}},
			TickInterval:       50 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("daemon.Start: %v", err)
		}
		defer func() {
			if err := d.Close(); err != nil {
				t.Errorf("d.Close: %v", err)
			}
		}()

		if _, err := d.Registry().OpenSession(ctx, "conn-1", acp.OpenSessionRequest{
			SessionID: "s-acp-block",
			CWD:       workDir,
		}); err == nil || !strings.Contains(err.Error(), "replay_unsafe_interrupted") {
			t.Fatalf("expected replay_unsafe_interrupted on OpenSession, got %v", err)
		}

		// OpenSession must transition the run to NeedsAttention with InterruptedTools
		// so durad status exposes the partial output and durad approve unblocks it.
		r, ok, _ := d.Store().GetSupervisedRun(ctx, "s-acp-block")
		if !ok || r.State != daemon.RunStateNeedsAttention || len(r.InterruptedTools) != 1 || r.InterruptedTools[0].PartialOutput != "step 1\n" {
			t.Fatalf("expected NeedsAttention with partial output, got %+v", r)
		}
		if _, err := d.Approve(ctx, daemon.ApproveRequest{
			SessionDB: dbPath,
			Action:    "ack-interrupted",
		}); err != nil {
			t.Fatalf("Approve ack-interrupted failed after blocked OpenSession: %v", err)
		}
		handle, err := d.Registry().OpenSession(ctx, "conn-1", acp.OpenSessionRequest{
			SessionID: "s-acp-block",
			CWD:       workDir,
		})
		if err != nil {
			t.Fatalf("OpenSession after Approve failed: %v", err)
		}
		_ = handle.Close()
	})
}
