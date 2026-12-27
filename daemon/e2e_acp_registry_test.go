package daemon_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
