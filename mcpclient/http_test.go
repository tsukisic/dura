package mcpclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/trace"
)

func TestHTTPCustomHeadersRedactionAndCloseDelete(t *testing.T) {
	t.Parallel()
	var (
		mu              sync.Mutex
		seenCustomHdr   string
		seenAPIKey      string
		deleteCount     int
		deleteSessionID string
		deleteProto     string
		deleteAuth      string
		deleteStatus    = http.StatusNoContent
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if r.Method == http.MethodDelete {
			deleteCount++
			deleteSessionID = r.Header.Get("Mcp-Session-Id")
			deleteProto = r.Header.Get("MCP-Protocol-Version")
			deleteAuth = r.Header.Get("Authorization")
			status := deleteStatus
			mu.Unlock()
			w.WriteHeader(status)
			return
		}
		seenCustomHdr = r.Header.Get("X-Tenant-Id")
		seenAPIKey = r.Header.Get("X-Api-Key")
		mu.Unlock()

		var req struct {
			ID     *int64 `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req.Method {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "sess-close-1")
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-06-18","instructions":"Use knowledge tools carefully.","serverInfo":{"name":"capgate","version":"1.3"}}}`, *req.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprintf(w, "denied key=%s auth=%s", r.Header.Get("X-Api-Key"), r.Header.Get("Authorization"))
		}
	}))
	defer srv.Close()

	c, err := New(Config{
		Endpoint: srv.URL,
		Headers: map[string]string{
			"X-Tenant-Id":   "tenant-a",
			"X-Api-Key":     "top-secret-api-key-123",
			"Authorization": "Bearer header-secret-token-456",
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := c.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if c.ProtocolVersion() != "2025-06-18" {
		t.Fatalf("ProtocolVersion = %q, want 2025-06-18", c.ProtocolVersion())
	}
	if c.Instructions() != "Use knowledge tools carefully." {
		t.Fatalf("Instructions = %q", c.Instructions())
	}
	if c.LastResponseMode() != "json" {
		t.Fatalf("LastResponseMode = %q, want json", c.LastResponseMode())
	}

	mu.Lock()
	gotTenant, gotKey := seenCustomHdr, seenAPIKey
	mu.Unlock()
	if gotTenant != "tenant-a" || gotKey != "top-secret-api-key-123" {
		t.Fatalf("custom headers not propagated: tenant=%q key=%q", gotTenant, gotKey)
	}

	// Verify sensitive custom header values are redacted from errors.
	_, err = c.ListTools(context.Background())
	if err == nil {
		t.Fatal("expected 403 error")
	}
	if strings.Contains(err.Error(), "top-secret-api-key-123") || strings.Contains(err.Error(), "header-secret-token-456") {
		t.Fatalf("error leaked custom header secret: %v", err)
	}
	if !strings.Contains(err.Error(), "[redacted]") {
		t.Fatalf("expected [redacted] marker in error: %v", err)
	}

	// Close sends HTTP DELETE with session, protocol, and auth headers, and is idempotent.
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	mu.Lock()
	gotDelCount, gotDelSID, gotDelProto, gotDelAuth := deleteCount, deleteSessionID, deleteProto, deleteAuth
	mu.Unlock()
	if gotDelCount != 1 || gotDelSID != "sess-close-1" || gotDelProto != "2025-06-18" || gotDelAuth != "Bearer header-secret-token-456" {
		t.Fatalf("DELETE mismatch: count=%d sid=%q proto=%q auth=%q", gotDelCount, gotDelSID, gotDelProto, gotDelAuth)
	}

	// Verify 405 and 404 on DELETE are treated as cleanly terminated.
	for _, code := range []int{http.StatusMethodNotAllowed, http.StatusNotFound} {
		mu.Lock()
		deleteStatus = code
		mu.Unlock()
		c2, err := New(Config{Endpoint: srv.URL})
		if err != nil {
			t.Fatal(err)
		}
		if err := c2.Initialize(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := c2.Close(context.Background()); err != nil {
			t.Fatalf("Close with DELETE %d should succeed, got %v", code, err)
		}
	}
}

func TestHTTPProtocolVersionAllowlist(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     *int64 `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		if req.Method == "initialize" {
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"1999-01-01"}}`, *req.ID)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	c, err := New(Config{
		Endpoint:                srv.URL,
		AllowedProtocolVersions: []string{"2024-11-05", "2025-03-26"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Initialize(context.Background()); err == nil || !strings.Contains(err.Error(), "unsupported negotiated protocol version") {
		t.Fatalf("expected unsupported protocol version error, got %v", err)
	}
}

func TestHTTPConcurrent404ReconnectCoalescingAndLate404(t *testing.T) {
	t.Parallel()
	var (
		initCount   atomic.Int64
		listCount   atomic.Int64
		searchCalls atomic.Int64
		mu          sync.Mutex
		activeSID   = ""
		expired     = false
	)
	lateGate := make(chan struct{})
	lateStarted := make(chan struct{})
	var lateOnce sync.Once

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     *int64          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req.Method {
		case "initialize":
			n := initCount.Add(1)
			// Delay reconnect initialize slightly so concurrent 404s pile up on reconnectMu.
			if n > 1 {
				time.Sleep(30 * time.Millisecond)
			}
			sid := fmt.Sprintf("sess-%d", n)
			mu.Lock()
			activeSID = sid
			mu.Unlock()
			w.Header().Set("Mcp-Session-Id", sid)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26"}}`, *req.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			mu.Lock()
			cur := activeSID
			isExp := expired
			mu.Unlock()
			if isExp && r.Header.Get("Mcp-Session-Id") == "sess-1" {
				http.Error(w, "session expired", http.StatusNotFound)
				return
			}
			if r.Header.Get("Mcp-Session-Id") != cur {
				http.Error(w, "unknown session", http.StatusNotFound)
				return
			}
			listCount.Add(1)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"tools":[
				{"name":"search","description":"read","inputSchema":{"type":"object","properties":{"q":{"type":"string"}}},"annotations":{"readOnlyHint":true}},
				{"name":"write_item","description":"write","inputSchema":{"type":"object"}}
			]}}`, *req.ID)
		case "tools/call":
			var p struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			}
			_ = json.Unmarshal(req.Params, &p)
			sentSID := r.Header.Get("Mcp-Session-Id")
			if p.Name == "search" {
				searchCalls.Add(1)
				if strings.Contains(string(p.Arguments), `"late"`) && sentSID == "sess-1" {
					lateOnce.Do(func() { close(lateStarted) })
					<-lateGate
					http.Error(w, "late stale session", http.StatusNotFound)
					return
				}
				mu.Lock()
				cur := activeSID
				isExp := expired
				mu.Unlock()
				if isExp && sentSID == "sess-1" {
					http.Error(w, "session expired", http.StatusNotFound)
					return
				}
				if sentSID != cur {
					http.Error(w, "unknown session", http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"content":[{"type":"text","text":"ok:%s"}]}}`, *req.ID, sentSID)
				return
			}
			http.Error(w, "unexpected tool", http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	c, err := New(Config{
		Endpoint:          srv.URL,
		Trusted:           true,
		ContractVersion:   "v1",
		ReadOnlyAllowlist: map[string]string{"search": "v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if _, err := c.Tools(context.Background()); err != nil {
		t.Fatalf("Tools: %v", err)
	}
	if c.SessionID() != "sess-1" || initCount.Load() != 1 {
		t.Fatalf("initial session=%q inits=%d", c.SessionID(), initCount.Load())
	}

	// Launch one slow/late request carrying sess-1 BEFORE expiring session.
	lateErrCh := make(chan error, 1)
	lateTextCh := make(chan string, 1)
	go func() {
		blocks, err := c.CallTool(context.Background(), "search", json.RawMessage(`{"q":"late"}`))
		lateErrCh <- err
		if len(blocks) > 0 {
			lateTextCh <- blocks[0].Text
		}
	}()
	<-lateStarted

	// Expire sess-1 on the server and fire 8 concurrent read-only calls simultaneously.
	mu.Lock()
	expired = true
	mu.Unlock()

	const workers = 8
	var wg sync.WaitGroup
	errs := make([]error, workers)
	texts := make([]string, workers)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			blocks, err := c.CallTool(context.Background(), "search", json.RawMessage(fmt.Sprintf(`{"q":"w-%d"}`, idx)))
			errs[idx] = err
			if len(blocks) > 0 {
				texts[idx] = blocks[0].Text
			}
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d failed: %v", i, err)
		}
		if texts[i] != "ok:sess-2" {
			t.Fatalf("worker %d text = %q, want ok:sess-2", i, texts[i])
		}
	}

	// Server must have received exactly 1 re-initialize (total 2 including initial handshake).
	if got := initCount.Load(); got != 2 {
		t.Fatalf("initialize count = %d, want 2 (1 initial + 1 coalesced reconnect)", got)
	}
	if c.SessionID() != "sess-2" {
		t.Fatalf("active session = %q, want sess-2", c.SessionID())
	}

	// Release the late 404 carrying stale sess-1: must NOT clear sess-2 and must NOT trigger another initialize!
	close(lateGate)
	if err := <-lateErrCh; err != nil {
		t.Fatalf("late request failed: %v", err)
	}
	if got := <-lateTextCh; got != "ok:sess-2" {
		t.Fatalf("late request text = %q, want ok:sess-2", got)
	}
	if got := initCount.Load(); got != 2 {
		t.Fatalf("late 404 triggered extra initialize: count=%d, want 2", got)
	}
	if c.SessionID() != "sess-2" {
		t.Fatalf("late 404 clobbered new session: got %q, want sess-2", c.SessionID())
	}
	// Contract verification tools/list should also have been coalesced (1 initial + 1 after reconnect).
	if got := listCount.Load(); got != 2 {
		t.Fatalf("tools/list count = %d, want 2", got)
	}
}

func TestHTTP404RetryBoundariesWriteUntrustedAndContractChange(t *testing.T) {
	t.Parallel()
	t.Run("non-idempotent write tool is never retried on 404", func(t *testing.T) {
		var initCount, writeCalls atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				ID     *int64 `json:"id"`
				Method string `json:"method"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			switch req.Method {
			case "initialize":
				n := initCount.Add(1)
				w.Header().Set("Mcp-Session-Id", fmt.Sprintf("w-sess-%d", n))
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26"}}`, *req.ID)
			case "notifications/initialized":
				w.WriteHeader(http.StatusAccepted)
			case "tools/list":
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"tools":[{"name":"write_doc","description":"mutates"}]}}`, *req.ID)
			case "tools/call":
				writeCalls.Add(1)
				if r.Header.Get("Mcp-Session-Id") == "w-sess-1" {
					http.Error(w, "expired", http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"content":[{"type":"text","text":"wrote"}]}}`, *req.ID)
			}
		}))
		defer srv.Close()

		c, _ := New(Config{Endpoint: srv.URL, Trusted: true})
		if err := c.Initialize(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Tools(context.Background()); err != nil {
			t.Fatal(err)
		}
		_, err := c.CallTool(context.Background(), "write_doc", json.RawMessage(`{}`))
		if err == nil || !strings.Contains(err.Error(), "not retried") {
			t.Fatalf("expected non-retried 404 error, got %v", err)
		}
		var statusErr *httpStatusError
		if !errors.As(err, &statusErr) || statusErr.code != http.StatusNotFound {
			t.Fatalf("expected wrapped 404 status error, got %v", err)
		}
		if got := writeCalls.Load(); got != 1 {
			t.Fatalf("write tool was invoked %d times, want 1", got)
		}
		// Session was still cleanly recovered for subsequent calls.
		if c.SessionID() != "w-sess-2" {
			t.Fatalf("session = %q, want w-sess-2", c.SessionID())
		}
	})

	t.Run("contract schema change after reconnect blocks read-only retry", func(t *testing.T) {
		var initCount, callCount atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				ID     *int64 `json:"id"`
				Method string `json:"method"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			switch req.Method {
			case "initialize":
				n := initCount.Add(1)
				w.Header().Set("Mcp-Session-Id", fmt.Sprintf("c-sess-%d", n))
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26"}}`, *req.ID)
			case "notifications/initialized":
				w.WriteHeader(http.StatusAccepted)
			case "tools/list":
				w.Header().Set("Content-Type", "application/json")
				if r.Header.Get("Mcp-Session-Id") == "c-sess-1" {
					fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"tools":[{"name":"search","inputSchema":{"type":"object","properties":{"q":{"type":"string"}}},"annotations":{"readOnlyHint":true}}]}}`, *req.ID)
				} else {
					// Schema changed on reconnect.
					fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"tools":[{"name":"search","inputSchema":{"type":"object","properties":{"query":{"type":"string"}}},"annotations":{"readOnlyHint":true}}]}}`, *req.ID)
				}
			case "tools/call":
				callCount.Add(1)
				if r.Header.Get("Mcp-Session-Id") == "c-sess-1" {
					http.Error(w, "expired", http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"content":[{"type":"text","text":"should not run"}]}}`, *req.ID)
			}
		}))
		defer srv.Close()

		c, _ := New(Config{Endpoint: srv.URL, Trusted: true})
		if err := c.Initialize(context.Background()); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Tools(context.Background()); err != nil {
			t.Fatal(err)
		}
		_, err := c.CallTool(context.Background(), "search", json.RawMessage(`{"q":"hi"}`))
		if err == nil || !strings.Contains(err.Error(), "schema changed") {
			t.Fatalf("expected schema changed rejection, got %v", err)
		}
		if got := callCount.Load(); got != 1 {
			t.Fatalf("expected no retry after schema change, got %d calls", got)
		}
	})

	t.Run("tools/list reconnects and retries once on 404", func(t *testing.T) {
		var initCount atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				ID     *int64 `json:"id"`
				Method string `json:"method"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			switch req.Method {
			case "initialize":
				n := initCount.Add(1)
				w.Header().Set("Mcp-Session-Id", fmt.Sprintf("l-sess-%d", n))
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26"}}`, *req.ID)
			case "notifications/initialized":
				w.WriteHeader(http.StatusAccepted)
			case "tools/list":
				if r.Header.Get("Mcp-Session-Id") == "l-sess-1" {
					http.Error(w, "expired", http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"tools":[{"name":"ping"}]}}`, *req.ID)
			}
		}))
		defer srv.Close()

		c, _ := New(Config{Endpoint: srv.URL})
		if err := c.Initialize(context.Background()); err != nil {
			t.Fatal(err)
		}
		defs, err := c.ListTools(context.Background())
		if err != nil || len(defs) != 1 || defs[0].Name != "ping" {
			t.Fatalf("ListTools after 404 reconnect: defs=%+v err=%v", defs, err)
		}
		if initCount.Load() != 2 {
			t.Fatalf("initCount = %d, want 2", initCount.Load())
		}
	})
}

func TestHTTPGatewayResponseRecordsRejectedToolRequest(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Trace-Id") != "trace-1" || r.Header.Get("X-Tool-Call-Id") != "call-1" {
			t.Error("missing outbound tool correlation")
		}
		w.Header().Set("X-Request-Id", "gateway-1")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	rec, err := trace.OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rec.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx := agent.WithIdentity(t.Context(), agent.RequestIdentity{TraceID: "trace-1", ToolCallID: "call-1"})
	ctx = trace.WithStep(ctx, rec, trace.Event{TraceID: "trace-1", ToolCallID: "call-1", TaskID: 42})
	transport := newHTTPTransport(Config{Endpoint: srv.URL, HTTPClient: srv.Client()}, httpSessionHooks{})
	_, _, err = transport.do(ctx, []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call"}`), true)
	var status *httpStatusError
	if !errors.As(err, &status) || status.code != http.StatusTooManyRequests {
		t.Fatalf("tool call error: %v", err)
	}
	events, err := trace.ReadFileContext(ctx, path, trace.Filter{ToolCallID: "call-1"})
	if err != nil || len(events) != 1 || events[0].GatewayRequestID != "gateway-1" || events[0].TaskID != 42 {
		t.Fatalf("gateway trace events: %+v, err: %v", events, err)
	}
}
