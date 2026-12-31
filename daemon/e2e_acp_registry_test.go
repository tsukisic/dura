package daemon_test

import (
	"context"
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
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/memoryhost"
	"github.com/tsukisic/dura/memory"
)

// E2E-5A: Dual-client same sessionID pre-mutation arbitration, single-driver
// enforcement, session/close peer preservation, A EOF -> B drives, and
// incompatible host MCP attach rejection.
func TestE2E5_DualClientPreMutationSingleDriverAndEOF(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var blockCh chan struct{}
	enteredCh := make(chan string, 4)

	setBlocking := func(ch chan struct{}) {
		mu.Lock()
		blockCh = ch
		mu.Unlock()
	}

	prov := &ctxScriptedProvider{fn: func(pCtx context.Context, req agent.Request) (agent.Reply, error) {
		lastText := ""
		if len(req.Messages) > 0 && len(req.Messages[len(req.Messages)-1].Content) > 0 {
			lastText = req.Messages[len(req.Messages)-1].Content[0].Text
		}
		enteredCh <- lastText
		mu.Lock()
		ch := blockCh
		mu.Unlock()
		if ch != nil {
			select {
			case <-ch:
			case <-pCtx.Done():
				return agent.Reply{}, pCtx.Err()
			}
		}
		return agent.Reply{
			Content:    []agent.Block{{Type: "text", Text: "echo:" + lastText}},
			StopReason: "stop",
		}, nil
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

	// Connect client A and client B.
	clientA := dialACPClient(t, d.ACPSocketPath())
	defer clientA.close()
	clientB := dialACPClient(t, d.ACPSocketPath())
	defer clientB.close()

	_ = clientA.call("initialize", map[string]any{"protocolVersion": 1})
	_ = clientB.call("initialize", map[string]any{"protocolVersion": 1})

	newRes := clientA.call("session/new", map[string]any{"cwd": workDir})
	if newRes["error"] != nil {
		t.Fatalf("A session/new: %v", newRes["error"])
	}
	sessionID := newRes["result"].(map[string]any)["sessionId"].(string)

	// B attaches to the SAME sessionID.
	resB := clientB.call("session/resume", map[string]any{"sessionId": sessionID, "cwd": workDir})
	if resB["error"] != nil {
		t.Fatalf("B session/resume: %v", resB["error"])
	}

	// 1. Start a blocking turn on A.
	releaseTurn1 := make(chan struct{})
	setBlocking(releaseTurn1)
	promptADone := make(chan map[string]any, 1)
	go func() {
		promptADone <- clientA.call("session/prompt", map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "turn-A-1"}},
		})
	}()
	if got := <-enteredCh; got != "turn-A-1" {
		t.Fatalf("expected turn-A-1, got %q", got)
	}

	// 2. While A is running: B sends session/delete -> REJECTED with ZERO state mutation!
	delRes := clientB.call("session/delete", map[string]any{"sessionId": sessionID})
	if delRes["error"] == nil {
		t.Fatalf("expected B session/delete rejected while A attached, got %+v", delRes)
	}

	// 3. While A is running: B sends session/cancel (request + notification) -> REJECTED, A NOT canceled!
	cancelRes := clientB.call("session/cancel", map[string]any{"sessionId": sessionID})
	if cancelRes["error"] == nil {
		t.Fatalf("expected B session/cancel rejected while A is active driver, got %+v", cancelRes)
	}
	clientB.notify("session/cancel", map[string]any{"sessionId": sessionID})

	// 4. While A is running: B sends session/prompt -> REJECTED (single-driver)!
	promptBRes := clientB.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "turn-B-rejected"}},
	})
	if promptBRes["error"] == nil {
		t.Fatalf("expected B session/prompt rejected while A is driving, got %+v", promptBRes)
	}

	// Verify A's turn is STILL running (did NOT complete early or cancel!).
	select {
	case early := <-promptADone:
		t.Fatalf("A's turn ended prematurely during B's rejected ops: %+v", early)
	case <-time.After(80 * time.Millisecond):
	}

	// 5. B sends session/close -> detaches ONLY B, keeping shared session open while A finishes!
	closeBRes := clientB.call("session/close", map[string]any{"sessionId": sessionID})
	if closeBRes["error"] != nil {
		t.Fatalf("B session/close failed: %v", closeBRes["error"])
	}
	// Release A's turn -> must complete cleanly (stopReason == "end_turn", NOT cancelled!).
	close(releaseTurn1)
	resA1 := <-promptADone
	if resA1["error"] != nil {
		t.Fatalf("A turn-1 failed after B close: %v", resA1["error"])
	}
	if stopReason := resA1["result"].(map[string]any)["stopReason"]; stopReason == "cancelled" {
		t.Fatalf("A turn-1 was wrongly cancelled!")
	}

	// 6. Re-attach B, start a blocking turn on A, then drop A's connection (EOF) mid-turn ->
	// A's turn cleans up and detaches ONLY A, shared session stays open, and B drives next turn!
	resB2 := clientB.call("session/resume", map[string]any{"sessionId": sessionID, "cwd": workDir})
	if resB2["error"] != nil {
		t.Fatalf("B re-attach session/resume: %v", resB2["error"])
	}
	releaseTurn2 := make(chan struct{})
	setBlocking(releaseTurn2)
	go func() {
		clientA.sendRaw(map[string]any{
			"jsonrpc": "2.0",
			"id":      99,
			"method":  "session/prompt",
			"params": map[string]any{
				"sessionId": sessionID,
				"prompt":    []any{map[string]any{"type": "text", "text": "turn-A-eof"}},
			},
		})
	}()
	if got := <-enteredCh; got != "turn-A-eof" {
		t.Fatalf("expected turn-A-eof, got %q", got)
	}

	// Kill A's connection (EOF)!
	clientA.close()
	// Wait until A is fully detached (ActiveACPConns drops from 2 -> 1).
	waitForCondition(t, 3*time.Second, "A detached after EOF", func() bool {
		_, conns := d.Registry().OpenSessionCount()
		return conns == 1
	})

	// B now drives the exact same shared session!
	setBlocking(nil)
	promptBOk := clientB.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "turn-B-takes-over"}},
	})
	if promptBOk["error"] != nil {
		t.Fatalf("B prompt after A EOF failed: %v", promptBOk["error"])
	}
	if got := <-enteredCh; got != "turn-B-takes-over" {
		t.Fatalf("expected turn-B-takes-over, got %q", got)
	}

	// 7. Incompatible host MCP attach by client C -> REJECTED!
	clientC := dialACPClient(t, d.ACPSocketPath())
	defer clientC.close()
	_ = clientC.call("initialize", map[string]any{"protocolVersion": 1})
	resC := clientC.call("session/resume", map[string]any{
		"sessionId": sessionID,
		"cwd":       workDir,
		"mcpServers": []any{
			map[string]any{"name": "extra-mcp", "type": "http", "url": "http://127.0.0.1:19999/mcp"},
		},
	})
	if resC["error"] == nil {
		t.Fatalf("expected incompatible host MCP attach rejected, got %+v", resC)
	}
	errMsg := resC["error"].(map[string]any)["message"].(string)
	if !strings.Contains(strings.ToLower(errMsg), "incompatible") {
		t.Fatalf("expected incompatible MCP error message, got %q", errMsg)
	}
}

// E2E-5B: Sole-connection active session/delete succeeds via CloseRetainingOwnership()
// (never self-deadlocking with ErrOwnerLocked) and cleans all files from disk!
func TestE2E5_SoleConnectionActiveSessionDeleteViaCloseRetainingOwnership(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	prov := &ctxScriptedProvider{fn: func(_ context.Context, _ agent.Request) (agent.Reply, error) {
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "hi"}}, StopReason: "stop"}, nil
	}}
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:        dataDir,
		HomeDir:        filepath.Join(root, "home"),
		DefaultCWD:     workDir,
		Model:          "test-model",
		SessionFactory: daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{Provider: prov, Model: "test-model", DefaultSandboxMode: "danger-full-access"}),
		TickInterval:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	client := dialACPClient(t, d.ACPSocketPath())
	defer client.close()
	_ = client.call("initialize", map[string]any{"protocolVersion": 1})
	newRes := client.call("session/new", map[string]any{"cwd": workDir})
	sessionID := newRes["result"].(map[string]any)["sessionId"].(string)

	// Run a prompt so WAL/SHM/journal files exist on disk.
	pRes := client.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "hello"}},
	})
	if pRes["error"] != nil {
		t.Fatalf("prompt: %v", pRes["error"])
	}

	run, ok, _ := d.Store().GetSupervisedRun(ctx, sessionID)
	if !ok || run.SessionDB == "" {
		t.Fatalf("expected supervised_run for %s", sessionID)
	}

	// Sole attached connection directly deletes its own active open session!
	delRes := client.call("session/delete", map[string]any{"sessionId": sessionID})
	if delRes["error"] != nil {
		t.Fatalf("sole-connection session/delete failed (must use CloseRetainingOwnership without ErrOwnerLocked): %v", delRes["error"])
	}

	// Verify disk files (.sqlite, -wal, -shm, journalDir) are completely cleaned!
	for _, p := range []string{run.SessionDB, run.SessionDB + "-wal", run.SessionDB + "-shm", run.JournalDir} {
		if p == "" {
			continue
		}
		if _, statErr := os.Stat(p); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected artifact %s deleted, statErr=%v", p, statErr)
		}
	}
}

// E2E-5C: --standalone locked session delete refused (ErrOwnerLocked) AND
// concurrent delete + load never recreates an empty DB!
func TestE2E5_StandaloneLockedDeleteRefusedAndConcurrentDeleteLoadNoEmptyDB(t *testing.T) {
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
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:        dataDir,
		HomeDir:        filepath.Join(root, "home"),
		DefaultCWD:     workDir,
		Model:          "test-model",
		SessionFactory: daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{Provider: prov, Model: "test-model", DefaultSandboxMode: "danger-full-access"}),
		TickInterval:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// Create a session via ACP, then close it so it's closed in registry.
	c1 := dialACPClient(t, d.ACPSocketPath())
	defer c1.close()
	_ = c1.call("initialize", map[string]any{"protocolVersion": 1})
	newRes := c1.call("session/new", map[string]any{"cwd": workDir})
	sessionID := newRes["result"].(map[string]any)["sessionId"].(string)
	run, _, _ := d.Store().GetSupervisedRun(ctx, sessionID)
	_ = c1.call("session/close", map[string]any{"sessionId": sessionID})

	// 1. Simulate external --standalone process holding durable.OwnerHandle on sessionDB!
	standaloneOwner, err := durable.AcquireOwnership(run.SessionDB)
	if err != nil {
		t.Fatalf("standalone AcquireOwnership: %v", err)
	}

	delWhileLocked := c1.call("session/delete", map[string]any{"sessionId": sessionID})
	if delWhileLocked["error"] == nil {
		_ = standaloneOwner.Close()
		t.Fatalf("expected delete refused while standalone holds owner lock, got %+v", delWhileLocked)
	}
	if _, statErr := os.Stat(run.SessionDB); statErr != nil {
		_ = standaloneOwner.Close()
		t.Fatalf("locked session DB was wrongly removed: %v", statErr)
	}
	_ = standaloneOwner.Close()

	// 2. Concurrent delete + load race: delete removes the DB, and load MUST NOT recreate an empty DB!
	c2 := dialACPClient(t, d.ACPSocketPath())
	defer c2.close()
	_ = c2.call("initialize", map[string]any{"protocolVersion": 1})

	var wg sync.WaitGroup
	wg.Add(2)
	var delRes, loadRes map[string]any
	go func() {
		defer wg.Done()
		delRes = c1.call("session/delete", map[string]any{"sessionId": sessionID})
	}()
	go func() {
		defer wg.Done()
		loadRes = c2.call("session/load", map[string]any{"sessionId": sessionID, "cwd": workDir})
	}()
	wg.Wait()

	if delRes["error"] == nil {
		// Delete succeeded -> session DB MUST NOT exist on disk (no empty DB recreated by concurrent load!).
		if _, statErr := os.Stat(run.SessionDB); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("concurrent delete+load recreated empty DB %s! loadRes=%+v", run.SessionDB, loadRes)
		}
	}
}

// E2E-5D: Verify memory-writer.lock full lifetime, 0600 sockets, and status/logs HTTP APIs.
func TestE2E5_WriterLockLifetimeSockets0600AndStatusLogs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")

	cfg := daemon.Config{
		DataDir:            dataDir,
		OpenMemoryHost:     memoryhost.Opener(memoryhost.Options{MemoryDir: memDir}),
		HomeDir:            filepath.Join(root, "home"),
		DefaultCWD:         root,
		DisableMemoryLoops: true,
		TickInterval:       50 * time.Millisecond,
	}
	d, err := daemon.Start(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	if duplicate, err := daemon.Start(ctx, cfg); !errors.Is(err, daemon.ErrDaemonAlreadyRunning) {
		if duplicate != nil {
			t.Error(duplicate.Close())
		}
		t.Fatalf("second daemon error = %v, want ErrDaemonAlreadyRunning", err)
	}

	// Verify memory-writer.lock is held exclusively while durad runs.
	if _, err := memory.AcquireWriterLock(dataDir); !errors.Is(err, memory.ErrWriterLocked) {
		t.Fatalf("expected memory-writer.lock held while durad runs, got %v", err)
	}

	// Verify 0600 permissions on both Unix sockets.
	for _, sock := range []string{d.DaemonSocketPath(), d.ACPSocketPath()} {
		info, err := os.Stat(sock)
		if err != nil {
			t.Fatalf("stat %s: %v", sock, err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("socket %s mode = %04o, want 0600", sock, perm)
		}
	}

	// Verify GET /daemon/status and GET /daemon/logs.
	status, err := daemon.FetchStatus(ctx, dataDir)
	if err != nil {
		t.Fatalf("FetchStatus: %v", err)
	}
	if !status.WriterLockHeld || status.PID != os.Getpid() || status.DataDir != dataDir {
		t.Fatalf("unexpected status: %+v", status)
	}
	logs, err := daemon.FetchLogs(ctx, dataDir, 20, "daemon")
	if err != nil || len(logs) == 0 || logs[0].Kind != "started" {
		t.Fatalf("FetchLogs = %+v, %v", logs, err)
	}

	// Close durad -> memory-writer.lock MUST now be released!
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}
	lock, err := memory.AcquireWriterLock(dataDir)
	if err != nil {
		t.Fatalf("expected memory-writer.lock released after durad Close, got %v", err)
	}
	if err := lock.Release(); err != nil {
		t.Fatal(err)
	}
}

func startIsolatedACPTestDaemon(t *testing.T, prov agent.Provider, defaultMode string) (*daemon.Daemon, string) {
	t.Helper()
	root := shortTempDir(t)
	home := filepath.Join(root, "home")
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")
	workDir := filepath.Join(root, "work")
	for _, dir := range []string{home, dataDir, memDir, workDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("HOME", home)
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", memDir)

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:            home,
		Provider:           prov,
		Model:              "test-model",
		DefaultSandboxMode: defaultMode,
		AutoRetry:          false,
	})
	d, err := daemon.Start(t.Context(), daemon.Config{
		DataDir:            dataDir,
		HomeDir:            home,
		DefaultCWD:         workDir,
		DefaultSandboxMode: defaultMode,
		Model:              "test-model",
		SessionFactory:     factory,
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	return d, workDir
}

// E2E-5E: Standard ACP v2 read-only observer (DuraLocal: false) attaches
// mid-turn via session/resume and receives live agent_message_chunk,
// tool_call_update, plan_update, and state_update(idle), while interactive
// session/request_permission routes ONLY to the driving connection A — even
// when another observer attaches mid-turn or disconnects mid-approval.
func TestE2E5_ObserverLiveStreamingAndPermissionIsolation(t *testing.T) {
	entered := make(chan struct{})
	midTurnGate := make(chan struct{})
	permArrivedOnA := make(chan struct{})
	releasePermA := make(chan struct{})
	var enteredOnce sync.Once
	var step atomic.Int32

	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
			switch step.Add(1) {
			case 1:
				enteredOnce.Do(func() { close(entered) })
				select {
				case <-midTurnGate:
				case <-ctx.Done():
					return agent.Reply{}, ctx.Err()
				}
				return toolCallReply("tc-edit-1", "edit", map[string]any{
					"path":    "note.txt",
					"content": "observer-isolated-write",
				}), nil
			case 2:
				return toolCallReply("tc-plan-1", "update_plan", map[string]any{
					"entries": []any{
						map[string]any{"content": "Write note", "priority": "high", "status": "completed"},
						map[string]any{"content": "Verify observer", "priority": "high", "status": "in_progress"},
					},
				}), nil
			default:
				return textReply("observer-verified-answer"), nil
			}
		},
	}

	d, workDir := startIsolatedACPTestDaemon(t, prov, "workspace-write")

	clientA := dialSlashACPClient(t, d.ACPSocketPath())
	defer clientA.close()
	clientB := dialSlashACPClient(t, d.ACPSocketPath())
	defer clientB.close()
	clientC := dialSlashACPClient(t, d.ACPSocketPath())
	defer clientC.close()

	for _, c := range []*slashACPClient{clientA, clientB, clientC} {
		initResp, _ := c.call("initialize", map[string]any{"protocolVersion": 2})
		if initResp["error"] != nil {
			t.Fatalf("initialize v2: %v", initResp["error"])
		}
		if initResp["result"].(map[string]any)["duraLocal"] == true {
			t.Fatalf("expected standard non-DuraLocal client, got %v", initResp["result"])
		}
	}

	newResp, _ := clientA.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	if newResp["error"] != nil {
		t.Fatalf("A session/new: %v", newResp["error"])
	}
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

	// Switch to "ask" approval mode so the edit tool triggers session/request_permission.
	setResp, _ := clientA.call("session/set_config_option", map[string]any{
		"sessionId": sessionID,
		"configId":  "approval",
		"value":     "ask",
	})
	if setResp["error"] != nil {
		t.Fatalf("A set approval ask: %v", setResp["error"])
	}

	var permA, permB, permC atomic.Int32
	clientA.onRequest = func(method string, _ map[string]any) (any, map[string]any) {
		if method == "session/request_permission" {
			if permA.Add(1) == 1 {
				close(permArrivedOnA)
			}
			<-releasePermA
			return map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow_once"}}, nil
		}
		return map[string]any{}, nil
	}
	clientB.onRequest = func(method string, frame map[string]any) (any, map[string]any) {
		permB.Add(1)
		return nil, map[string]any{"code": -32000, "message": fmt.Sprintf("observer B must never receive %s (%v)", method, frame)}
	}
	clientC.onRequest = func(method string, frame map[string]any) (any, map[string]any) {
		permC.Add(1)
		return nil, map[string]any{"code": -32000, "message": fmt.Sprintf("observer C must never receive %s (%v)", method, frame)}
	}

	promptResp, _ := clientA.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "run-tool"}},
	})
	if promptResp["error"] != nil {
		t.Fatalf("A session/prompt: %v", promptResp["error"])
	}

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("A's turn never reached provider")
	}

	// Both B and C attach mid-turn as standard ACP v2 read-only observers.
	if resB, _ := clientB.call("session/resume", map[string]any{"sessionId": sessionID, "cwd": workDir}); resB["error"] != nil {
		t.Fatalf("B session/resume mid-turn: %v", resB["error"])
	}
	if resC, _ := clientC.call("session/resume", map[string]any{"sessionId": sessionID, "cwd": workDir}); resC["error"] != nil {
		t.Fatalf("C session/resume mid-turn: %v", resC["error"])
	}

	// Drive A's notification reader in a goroutine so clientA.onRequest runs
	// when session/request_permission arrives from the daemon.
	type streamSummary struct {
		text      string
		toolCount int
		planCount int
		idleCount int
		stop      string
	}
	readStream := func(c *slashACPClient) streamSummary {
		var sum streamSummary
		for sum.idleCount == 0 {
			frame := c.readNextNotification()
			kind, update := v2Update(t, frame)
			switch kind {
			case "agent_message_chunk":
				if content, ok := update["content"].(map[string]any); ok {
					if txt, _ := content["text"].(string); txt != "" {
						sum.text += txt
					}
				}
			case "tool_call_update":
				sum.toolCount++
			case "plan_update":
				sum.planCount++
			case "state_update":
				if update["state"] == "idle" {
					sum.idleCount++
					sum.stop, _ = update["stopReason"].(string)
				}
			}
		}
		return sum
	}

	aDone := make(chan streamSummary, 1)
	bDone := make(chan streamSummary, 1)
	go func() { aDone <- readStream(clientA) }()
	go func() { bDone <- readStream(clientB) }()

	// Unblock provider so edit tool asks for permission.
	close(midTurnGate)

	select {
	case <-permArrivedOnA:
	case <-time.After(5 * time.Second):
		t.Fatal("permission request did not route to driver A")
	}

	// Disconnect observer C while A is actively awaiting permission approval:
	// C's teardown must NEVER clear or disturb A's interaction bridge.
	clientC.close()
	waitForCondition(t, 3*time.Second, "observer C detached", func() bool {
		_, conns := d.Registry().OpenSessionCount()
		return conns == 2
	})

	// Approve on A and let the turn complete.
	close(releasePermA)

	var sumA, sumB streamSummary
	select {
	case sumA = <-aDone:
	case <-time.After(5 * time.Second):
		t.Fatal("driver A did not reach idle")
	}
	select {
	case sumB = <-bDone:
	case <-time.After(5 * time.Second):
		t.Fatal("observer B did not reach idle")
	}

	if permA.Load() != 1 || permB.Load() != 0 || permC.Load() != 0 {
		t.Fatalf("permission routing counts A=%d B=%d C=%d, want 1/0/0", permA.Load(), permB.Load(), permC.Load())
	}
	if sumA.text != "observer-verified-answer" || sumA.stop != "end_turn" || sumA.planCount != 1 {
		t.Fatalf("driver A summary = %+v", sumA)
	}
	if sumB.text != "observer-verified-answer" || sumB.stop != "end_turn" || sumB.toolCount < 2 || sumB.planCount != 1 {
		t.Fatalf("observer B summary = %+v", sumB)
	}
	raw, err := os.ReadFile(filepath.Join(workDir, "note.txt"))
	if err != nil || string(raw) != "observer-isolated-write" {
		t.Fatalf("note.txt = %q, err=%v", string(raw), err)
	}
}

// E2E-5F: While connection A drives a turn, non-driver connection B queues
// follow-up prompts (both default delivery and explicit delivery:"follow_up")
// without ErrNotActiveDriver; the queued prompts persist to durable
// submissions, execute automatically after A's generation settles, and stream
// live session/update notifications to BOTH A and B.
func TestE2E5_MultiConnectionFollowUpQueueingAndDualLiveStream(t *testing.T) {
	entered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var enteredOnce sync.Once

	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
			last := lastUserText(req)
			if last == "first-from-A" {
				enteredOnce.Do(func() { close(entered) })
				select {
				case <-releaseFirst:
				case <-ctx.Done():
					return agent.Reply{}, ctx.Err()
				}
			}
			return textReply("reply:" + last), nil
		},
	}

	d, workDir := startIsolatedACPTestDaemon(t, prov, "danger-full-access")

	clientA := dialSlashACPClient(t, d.ACPSocketPath())
	defer clientA.close()
	clientB := dialSlashACPClient(t, d.ACPSocketPath())
	defer clientB.close()

	for _, c := range []*slashACPClient{clientA, clientB} {
		if initResp, _ := c.call("initialize", map[string]any{"protocolVersion": 2}); initResp["error"] != nil {
			t.Fatalf("initialize v2: %v", initResp["error"])
		}
	}

	newResp, _ := clientA.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	if newResp["error"] != nil {
		t.Fatalf("A session/new: %v", newResp["error"])
	}
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

	if resB, _ := clientB.call("session/resume", map[string]any{"sessionId": sessionID, "cwd": workDir}); resB["error"] != nil {
		t.Fatalf("B session/resume: %v", resB["error"])
	}

	// 1. A starts driving the first generation.
	promptA, _ := clientA.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "first-from-A"}},
	})
	if promptA["error"] != nil {
		t.Fatalf("A prompt: %v", promptA["error"])
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("A's turn never reached provider")
	}

	// 2. While A is actively driving, B sends both default delivery and explicit
	// delivery:"follow_up" prompts: both must succeed without ErrNotActiveDriver!
	fuDefaultResp, fuDefaultPre := clientB.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "followup-from-B-default"}},
	})
	if fuDefaultResp["error"] != nil {
		t.Fatalf("B default follow-up rejected: %v", fuDefaultResp["error"])
	}
	fuDefaultID, _ := fuDefaultResp["result"].(map[string]any)["messageId"].(string)
	if fuDefaultID == "" {
		t.Fatalf("B default follow-up missing messageId: %v", fuDefaultResp)
	}

	fuExplicitResp, fuExplicitPre := clientB.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"delivery":  "follow_up",
		"prompt":    []any{map[string]any{"type": "text", "text": "followup-from-B-explicit"}},
	})
	if fuExplicitResp["error"] != nil {
		t.Fatalf("B explicit follow_up rejected: %v", fuExplicitResp["error"])
	}
	fuExplicitID, _ := fuExplicitResp["result"].(map[string]any)["messageId"].(string)
	if fuExplicitID == "" {
		t.Fatalf("B explicit follow_up missing messageId: %v", fuExplicitResp)
	}

	// 3. Release A's first generation; durable session automatically drains B's
	// queued follow-ups in a separate generation and streams to BOTH A and B.
	close(releaseFirst)

	type followUpView struct {
		answers     strings.Builder
		userCounts  map[string]int
		sawDefault  bool
		sawExplicit bool
		idles       int
	}
	collectUntilDone := func(c *slashACPClient, pre []map[string]any, wantEchoIDs ...string) followUpView {
		view := followUpView{userCounts: map[string]int{}}
		seenEcho := map[string]bool{}
		handle := func(frame map[string]any) {
			kind, update := v2Update(t, frame)
			switch kind {
			case "user_message_chunk":
				if id, _ := update["messageId"].(string); id != "" {
					seenEcho[id] = true
				}
				if content, ok := update["content"].(map[string]any); ok {
					if txt, _ := content["text"].(string); txt != "" {
						view.userCounts[txt]++
					}
				}
			case "agent_message_chunk":
				if content, ok := update["content"].(map[string]any); ok {
					if txt, _ := content["text"].(string); txt != "" {
						view.answers.WriteString(txt)
					}
				}
			case "state_update":
				if update["state"] == "idle" {
					view.idles++
				}
			}
		}
		for _, frame := range pre {
			handle(frame)
		}
		for {
			s := view.answers.String()
			if strings.Contains(s, "reply:first-from-A") &&
				strings.Contains(s, "reply:followup-from-B-default") &&
				strings.Contains(s, "reply:followup-from-B-explicit") &&
				view.idles > 0 {
				break
			}
			handle(c.readNextNotification())
		}
		if len(wantEchoIDs) == 2 {
			view.sawDefault = seenEcho[wantEchoIDs[0]]
			view.sawExplicit = seenEcho[wantEchoIDs[1]]
		}
		return view
	}

	aDone := make(chan followUpView, 1)
	bDone := make(chan followUpView, 1)
	go func() { aDone <- collectUntilDone(clientA, nil) }()
	go func() {
		bDone <- collectUntilDone(clientB, append(fuDefaultPre, fuExplicitPre...), fuDefaultID, fuExplicitID)
	}()

	var viewA, viewB followUpView
	select {
	case viewA = <-aDone:
	case <-time.After(5 * time.Second):
		t.Fatal("driver A did not receive all follow-up answers and idle")
	}
	select {
	case viewB = <-bDone:
	case <-time.After(5 * time.Second):
		t.Fatal("observer B did not receive all follow-up answers and idle")
	}
	if !viewB.sawDefault || !viewB.sawExplicit {
		t.Fatalf("B did not receive user_message_chunk echoes for its queued prompts: default=%v explicit=%v", viewB.sawDefault, viewB.sawExplicit)
	}
	// Verify exact-once user_message_chunk semantics on BOTH driver A and observer B:
	// - A sees its own prompt once AND both of B's queued follow-ups once.
	// - B sees A's prompt once AND each of its own queued follow-ups once (no duplicates).
	for label, counts := range map[string]map[string]int{"A": viewA.userCounts, "B": viewB.userCounts} {
		for _, wantUser := range []string{"first-from-A", "followup-from-B-default", "followup-from-B-explicit"} {
			if counts[wantUser] != 1 {
				t.Fatalf("connection %s user_message_chunk count for %q = %d, want 1 (all=%v)", label, wantUser, counts[wantUser], counts)
			}
		}
	}
	for label, ans := range map[string]string{"A": viewA.answers.String(), "B": viewB.answers.String()} {
		for _, want := range []string{"reply:first-from-A", "reply:followup-from-B-default", "reply:followup-from-B-explicit"} {
			if !strings.Contains(ans, want) {
				t.Fatalf("connection %s answers = %q, missing %q", label, ans, want)
			}
		}
	}

	// Verify durable submissions persisted separately for A's turn and B's follow-up(s).
	run, ok, err := d.Store().GetSupervisedRun(t.Context(), sessionID)
	if err != nil || !ok || run.SessionDB == "" {
		t.Fatalf("GetSupervisedRun: ok=%v err=%v", ok, err)
	}
	raw, err := durable.ReadRawSnapshot(t.Context(), run.SessionDB)
	if err != nil {
		t.Fatalf("ReadRawSnapshot: %v", err)
	}
	var completedPrimary int
	for _, sub := range raw.Submissions {
		if sub.IsPrimary && sub.ConversationID == durable.RootConversationID && sub.Status == durable.SubmissionCompleted {
			completedPrimary++
		}
	}
	if completedPrimary < 2 {
		t.Fatalf("completed primary durable submissions = %d, want >= 2 (A turn + B follow-up); all=%+v", completedPrimary, raw.Submissions)
	}
}

// E2E-5G: Single-driver control and steering invariants remain enforced while
// connection A drives a turn: non-driver connection B's delivery:"steer",
// session/set_model, session/set_config_option, and session/cancel are all
// rejected and never disturb A's active turn.
func TestE2E5_NonDriverControlsAndSteerStillRejected(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	var (
		seenMu sync.Mutex
		seen   []string
	)
	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
			last := lastUserText(req)
			seenMu.Lock()
			seen = append(seen, last)
			seenMu.Unlock()
			if last == "driver-turn" {
				enteredOnce.Do(func() { close(entered) })
				select {
				case <-release:
				case <-ctx.Done():
					return agent.Reply{}, ctx.Err()
				}
			}
			return textReply("ok:" + last), nil
		},
	}

	d, workDir := startIsolatedACPTestDaemon(t, prov, "danger-full-access")

	clientA := dialSlashACPClient(t, d.ACPSocketPath())
	defer clientA.close()
	clientB := dialSlashACPClient(t, d.ACPSocketPath())
	defer clientB.close()

	for _, c := range []*slashACPClient{clientA, clientB} {
		if initResp, _ := c.call("initialize", map[string]any{"protocolVersion": 2}); initResp["error"] != nil {
			t.Fatalf("initialize v2: %v", initResp["error"])
		}
	}

	newResp, _ := clientA.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	if resB, _ := clientB.call("session/resume", map[string]any{"sessionId": sessionID, "cwd": workDir}); resB["error"] != nil {
		t.Fatalf("B session/resume: %v", resB["error"])
	}

	if promptResp, _ := clientA.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "driver-turn"}},
	}); promptResp["error"] != nil {
		t.Fatalf("A prompt: %v", promptResp["error"])
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("A's turn never reached provider")
	}

	// 1. B's steer must be rejected as non-driver.
	steerResp, _ := clientB.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"delivery":  "steer",
		"prompt":    []any{map[string]any{"type": "text", "text": "illegal-steer"}},
	})
	if steerResp["error"] == nil {
		t.Fatalf("expected non-driver steer rejected, got %+v", steerResp)
	}

	// 2. B's set_model must be rejected as non-driver.
	modelResp, _ := clientB.call("session/set_model", map[string]any{
		"sessionId": sessionID,
		"modelId":   "test-model",
	})
	if modelResp["error"] == nil {
		t.Fatalf("expected non-driver set_model rejected, got %+v", modelResp)
	}

	// 3. B's set_config_option (thinking/approval) must be rejected as non-driver.
	thinkResp, _ := clientB.call("session/set_config_option", map[string]any{
		"sessionId": sessionID,
		"configId":  "thought_level",
		"value":     "low",
	})
	if thinkResp["error"] == nil {
		t.Fatalf("expected non-driver set_config_option(thought_level) rejected, got %+v", thinkResp)
	}
	approvalResp, _ := clientB.call("session/set_config_option", map[string]any{
		"sessionId": sessionID,
		"configId":  "approval",
		"value":     "ask",
	})
	if approvalResp["error"] == nil {
		t.Fatalf("expected non-driver set_config_option(approval) rejected, got %+v", approvalResp)
	}

	// 4. B's cancel must be rejected as non-driver and must NOT cancel A.
	cancelResp, _ := clientB.call("session/cancel", map[string]any{"sessionId": sessionID})
	if cancelResp["error"] == nil {
		t.Fatalf("expected non-driver cancel rejected, got %+v", cancelResp)
	}

	close(release)

	var stopReason string
	for stopReason == "" {
		frame := clientA.readNextNotification()
		kind, update := v2Update(t, frame)
		if kind == "state_update" && update["state"] == "idle" {
			stopReason, _ = update["stopReason"].(string)
		}
	}
	if stopReason != "end_turn" {
		t.Fatalf("A stopReason = %q, want end_turn (must not be cancelled by B)", stopReason)
	}
	seenMu.Lock()
	gotSeen := append([]string(nil), seen...)
	seenMu.Unlock()
	for _, s := range gotSeen {
		if s == "illegal-steer" {
			t.Fatalf("rejected steer reached provider: %v", gotSeen)
		}
	}
}
