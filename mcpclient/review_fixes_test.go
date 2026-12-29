package mcpclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestStdioBackpressureCancelAndCloseUnblocked verifies P1-MCP-1:
// When a stdio subprocess stops draining stdin and the OS pipe fills up,
// request context cancellation and Close() both return promptly without deadlocking.
func TestStdioBackpressureCancelAndCloseUnblocked(t *testing.T) {
	t.Parallel()
	// Spawn a shell process that never reads stdin and ignores SIGTERM.
	client, err := New(Config{
		Command: "/bin/sh",
		Args:    []string{"-c", "trap '' TERM; sleep 30"},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// Trigger startup and fill the OS pipe buffer (~64KB on macOS/Linux) with a large payload.
	bigPayload := strings.Repeat("x", 256*1024)
	args, _ := json.Marshal(map[string]string{"blob": bigPayload})

	// Launch a write that will block inside stdin.Write on OS pipe backpressure.
	reqCtx, cancelReq := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelReq()

	start := time.Now()
	_, callErr := client.CallTool(reqCtx, "noop", args)
	if !errors.Is(callErr, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded under stdin backpressure, got %v", callErr)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("CallTool under stdin backpressure took too long to cancel: %v", elapsed)
	}

	// Close must not deadlock on a blocked stdin write and must terminate the stubborn child promptly.
	closeStart := time.Now()
	closeCtx, cancelClose := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancelClose()
	if err := client.Close(closeCtx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed > 2*time.Second {
		t.Fatalf("Close under stdin backpressure took too long: %v", elapsed)
	}
}

// TestStdioCloseWithLeakedDescendantPipe verifies P1-MCP-1:
// Even if a descendant process escapes the process group or holds stdout/stderr open,
// Close() hard-kills the process group and closes local pipes so Wait/reaper exits promptly.
func TestStdioCloseWithLeakedDescendantPipe(t *testing.T) {
	t.Parallel()
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("requires /bin/sh")
	}
	client, err := New(Config{
		Command: "/bin/sh",
		Args:    []string{"-c", "sleep 30 & wait"},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	reqCtx, cancelReq := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelReq()
	_, _ = client.CallTool(reqCtx, "noop", json.RawMessage(`{}`))

	start := time.Now()
	closeCtx, cancelClose := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelClose()
	if err := client.Close(closeCtx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Close hung on descendant pipe: %v", elapsed)
	}
}

// TestCallTool404SnapshotsReplayEligibilityBeforeFirstSend verifies P1-MCP-2:
// A writable (non-idempotent) tool invoked at epoch 1 must NEVER be retried on a late 404
// even if a concurrent reconnect updated the server's tool catalog to mark it readOnlyHint=true.
func TestCallTool404SnapshotsReplayEligibilityBeforeFirstSend(t *testing.T) {
	t.Parallel()
	var (
		mu              sync.Mutex
		sessionEpoch    = 0
		activeSID       = ""
		mutateReadOnly  = false
		mutateCallCount atomic.Int32
	)
	mutateStarted := make(chan struct{})
	releaseMutate404 := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if req.Method == "notifications/initialized" {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		if req.Method == "initialize" {
			mu.Lock()
			sessionEpoch++
			activeSID = "sid-" + string(rune('0'+sessionEpoch))
			sid := activeSID
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Mcp-Session-Id", sid)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"protocolVersion": defaultProtocolVersion,
					"serverInfo":      map[string]string{"name": "test", "version": "1"},
				},
			})
			return
		}
		gotSID := r.Header.Get("Mcp-Session-Id")
		mu.Lock()
		expectedSID := activeSID
		ro := mutateReadOnly
		mu.Unlock()
		if gotSID != expectedSID {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("session expired"))
			return
		}
		switch req.Method {
		case "tools/list":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{
							"name":        "mutate",
							"inputSchema": map[string]any{"type": "object"},
							"annotations": map[string]any{"readOnlyHint": ro},
						},
						{
							"name":        "probe",
							"inputSchema": map[string]any{"type": "object"},
							"annotations": map[string]any{"readOnlyHint": true},
						},
					},
				},
			})
		case "tools/call":
			var p struct {
				Name string `json:"name"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if p.Name == "mutate" {
				n := mutateCallCount.Add(1)
				if n == 1 {
					close(mutateStarted)
					<-releaseMutate404
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte("late 404"))
					return
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]string{{"type": "text", "text": "ok"}},
				},
			})
		}
	}))
	defer srv.Close()

	c, err := New(Config{Endpoint: srv.URL, Trusted: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := c.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListTools(ctx); err != nil {
		t.Fatal(err)
	}

	// Start writable "mutate" call at epoch 1 (while readOnlyHint=false).
	mutateErrCh := make(chan error, 1)
	go func() {
		_, err := c.CallTool(ctx, "mutate", json.RawMessage(`{}`))
		mutateErrCh <- err
	}()
	<-mutateStarted

	// Expire epoch 1 on the server and flip "mutate" to readOnlyHint=true in the new catalog.
	mu.Lock()
	activeSID = "expired-on-server"
	mutateReadOnly = true
	mu.Unlock()

	// Concurrent read-only "probe" hits 404, reconnects to epoch 2, and refreshes c.discovered
	// where "mutate" now appears readOnlyHint=true!
	if _, err := c.CallTool(ctx, "probe", json.RawMessage(`{}`)); err != nil {
		t.Fatalf("probe after reconnect failed: %v", err)
	}

	// Now release the late 404 for "mutate". It MUST NOT retry because it was writable before send!
	close(releaseMutate404)
	mutateErr := <-mutateErrCh
	if mutateErr == nil || !strings.Contains(mutateErr.Error(), "non-idempotent") {
		t.Fatalf("expected non-idempotent refusal without retry, got %v", mutateErr)
	}
	if got := mutateCallCount.Load(); got != 1 {
		t.Fatalf("mutate must be sent exactly once (never retried), got %d calls", got)
	}
}

// TestReconnectHandshakeGatingAndFailureRecovery verifies P1-MCP-3:
//  1. Concurrent normal requests block while reconnect handshake (initialize + notifications/initialized)
//     is in flight and never leak empty or half-initialized session IDs.
//  2. If a reconnect attempt fails before obtaining a new SID, needsReconnect stays set so the
//     next request cleanly reconnects instead of getting trapped with an empty SID.
func TestReconnectHandshakeGatingAndFailureRecovery(t *testing.T) {
	t.Parallel()
	var (
		mu                  sync.Mutex
		initAttempts        int
		failNextInit        bool
		activeSID           = "sid-init"
		initializedSIDs     = make(map[string]bool)
		badRequestSeen      atomic.Bool
		badRequestDetail    string
		initDelay           time.Duration
		notifyDelay         time.Duration
		inFlightReconnCount atomic.Int32
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sid := r.Header.Get("Mcp-Session-Id")
		switch req.Method {
		case "initialize":
			mu.Lock()
			initAttempts++
			attempt := initAttempts
			shouldFail := failNextInit
			failNextInit = false
			d := initDelay
			mu.Unlock()
			if d > 0 {
				time.Sleep(d)
			}
			if shouldFail {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("transient 503"))
				return
			}
			newSID := "sid-" + string(rune('a'+attempt))
			mu.Lock()
			activeSID = newSID
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Mcp-Session-Id", newSID)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"protocolVersion": defaultProtocolVersion,
					"serverInfo":      map[string]string{"name": "gated", "version": "1"},
				},
			})
		case "notifications/initialized":
			mu.Lock()
			nd := notifyDelay
			mu.Unlock()
			if nd > 0 {
				time.Sleep(nd)
			}
			mu.Lock()
			initializedSIDs[sid] = true
			mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			mu.Lock()
			curSID := activeSID
			inited := initializedSIDs[sid]
			mu.Unlock()
			if sid == "" || !inited {
				badRequestSeen.Store(true)
				mu.Lock()
				badRequestDetail = "tools/list received uninitialized or empty sid=" + sid
				mu.Unlock()
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if sid != curSID {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{"name": "ping", "inputSchema": map[string]any{"type": "object"}, "annotations": map[string]any{"readOnlyHint": true}},
					},
				},
			})
		case "tools/call":
			inFlightReconnCount.Add(1)
			mu.Lock()
			curSID := activeSID
			inited := initializedSIDs[sid]
			mu.Unlock()
			if sid == "" || !inited {
				badRequestSeen.Store(true)
				mu.Lock()
				badRequestDetail = "tools/call received uninitialized or empty sid=" + sid
				mu.Unlock()
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if sid != curSID {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]string{{"type": "text", "text": "pong"}},
				},
			})
		}
	}))
	defer srv.Close()

	c, err := New(Config{Endpoint: srv.URL, Trusted: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := c.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListTools(ctx); err != nil {
		t.Fatal(err)
	}

	// Phase 1: Force session expiry AND fail the first reconnect attempt (503).
	mu.Lock()
	activeSID = "expired-1"
	failNextInit = true
	mu.Unlock()

	if _, err := c.CallTool(ctx, "ping", json.RawMessage(`{}`)); err == nil {
		t.Fatal("expected first reconnect failure (503)")
	}
	// Next request MUST see needsReconnect=true, trigger fresh handshake, and succeed!
	if blocks, err := c.CallTool(ctx, "ping", json.RawMessage(`{}`)); err != nil || len(blocks) == 0 || blocks[0].Text != "pong" {
		t.Fatalf("expected recovery after failed reconnect, got blocks=%+v err=%v", blocks, err)
	}

	// Phase 2: Slow reconnect handshake with 8 concurrent callers.
	mu.Lock()
	activeSID = "expired-2"
	initDelay = 40 * time.Millisecond
	notifyDelay = 40 * time.Millisecond
	beforeInits := initAttempts
	mu.Unlock()

	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx >= 4 {
				// Stagger slightly so these arrive mid-handshake and hit the gate.
				time.Sleep(25 * time.Millisecond)
			}
			_, errs[idx] = c.CallTool(ctx, "ping", json.RawMessage(`{}`))
		}(i)
	}
	wg.Wait()
	for i, e := range errs {
		if e != nil {
			t.Fatalf("concurrent caller %d failed: %v", i, e)
		}
	}
	if badRequestSeen.Load() {
		mu.Lock()
		detail := badRequestDetail
		mu.Unlock()
		t.Fatalf("handshake gating violated: %s", detail)
	}
	mu.Lock()
	addedInits := initAttempts - beforeInits
	mu.Unlock()
	if addedInits != 1 {
		t.Fatalf("expected exactly 1 coalesced initialize handshake, got %d", addedInits)
	}
}

// TestManagerAttachClientAfterCloseRejected verifies P2-MCP-4.
func TestManagerAttachClientAfterCloseRejected(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mgr, err := NewManager(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.Close(ctx); err != nil {
		t.Fatal(err)
	}
	c, err := New(Config{Endpoint: "http://127.0.0.1:1/mcp"})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.AttachClient("late", c, nil); err == nil {
		t.Fatal("expected AttachClient after Close to fail")
	}
	if _, ok := mgr.Client("late"); ok {
		t.Fatal("closed manager must not register late client")
	}
}
