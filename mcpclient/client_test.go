package mcpclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
)

func TestClientHandshakePaginationCallsAndSafety(t *testing.T) {
	t.Parallel()
	var seenSession string
	var seenClientName string
	seenHeaders := make(map[string]http.Header)
	initialized := false

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     *int64          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		switch req.Method {
		case "initialize":
			var initParams struct {
				ClientInfo struct {
					Name string `json:"name"`
				} `json:"clientInfo"`
			}
			_ = json.Unmarshal(req.Params, &initParams)
			seenClientName = initParams.ClientInfo.Name
			w.Header().Set("Mcp-Session-Id", "sess-42")
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26","serverInfo":{"name":"gw-mcp","version":"1.0"}}}`, *req.ID)
		case "notifications/initialized":
			seenSession = r.Header.Get("Mcp-Session-Id")
			initialized = true
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			var p struct {
				Cursor string `json:"cursor"`
			}
			_ = json.Unmarshal(req.Params, &p)
			w.Header().Set("Content-Type", "application/json")
			if p.Cursor == "" {
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"tools":[{"name":"search","description":"read kb"}],"nextCursor":"p2"}}`, *req.ID)
			} else {
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"tools":[{"name":"save","description":"write kb"}]}}`, *req.ID)
			}
		case "tools/call":
			var p struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			}
			_ = json.Unmarshal(req.Params, &p)
			seenHeaders[p.Name] = r.Header.Clone()
			switch p.Name {
			case "search":
				// Test SSE response path.
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"kb://doc/1\"}]}}\n\n", *req.ID)
			case "save":
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"content":[{"type":"text","text":"saved"}]}}`, *req.ID)
			case "fail_tool":
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"isError":true,"content":[{"type":"text","text":"validation failed"}]}}`, *req.ID)
			default:
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"error":{"code":-32601,"message":"unknown tool"}}`, *req.ID)
			}
		}
	}))
	defer server.Close()

	client, err := New(Config{
		Endpoint:          server.URL,
		Trusted:           true,
		ContractVersion:   "v1",
		ReadOnlyAllowlist: map[string]string{"search": "v1"},
		BearerToken:       "static-fallback-token",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := client.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if !initialized || seenSession != "sess-42" || seenClientName != "dura" {
		t.Fatalf("handshake state initialized=%v session=%q clientName=%q", initialized, seenSession, seenClientName)
	}

	tools, err := client.Tools(context.Background())
	if err != nil {
		t.Fatalf("Tools: %v", err)
	}
	if len(tools) != 2 {
		t.Fatalf("expected 2 paginated tools, got %d", len(tools))
	}

	byName := map[string]agent.Tool{}
	for _, tl := range tools {
		byName[tl.Spec().Name] = tl
	}
	if !byName["search"].(agent.ReplaySafeTool).ReplaySafe() {
		t.Fatal("allowlisted trusted read-only tool should be ReplaySafe")
	}
	if byName["save"].(agent.ReplaySafeTool).ReplaySafe() {
		t.Fatal("non-allowlisted write tool must remain ReplayUnsafe")
	}

	ctx := agent.WithIdentity(context.Background(), agent.RequestIdentity{
		TraceID:    "tr-mcp",
		AgentID:    "root",
		ToolCallID: "call-save",
		IntentID:   "intent-save-1",
	})
	ctx = agent.WithCredentialFunc(ctx, func(context.Context, agent.CredentialRequest) (string, error) {
		return "delegated-mcp-jwt", nil
	})

	blocks, err := byName["search"].Execute(ctx, json.RawMessage(`{"q":"test"}`), nil)
	if err != nil || len(blocks) != 1 || blocks[0].Text != "kb://doc/1" {
		t.Fatalf("search execute: blocks=%+v err=%v", blocks, err)
	}
	blocks, err = byName["save"].Execute(ctx, json.RawMessage(`{"body":"x"}`), nil)
	if err != nil || len(blocks) != 1 || blocks[0].Text != "saved" {
		t.Fatalf("save execute: blocks=%+v err=%v", blocks, err)
	}
	h := seenHeaders["save"]
	if h.Get("X-Trace-Id") != "tr-mcp" || h.Get("X-Tool-Call-Id") != "call-save" ||
		h.Get("X-Idempotency-Key") != "intent-save-1" || h.Get("Authorization") != "Bearer delegated-mcp-jwt" {
		t.Fatalf("unexpected MCP headers: %+v", h)
	}

	// Tool isError maps to *agent.ToolResultError.
	_, err = client.CallTool(ctx, "fail_tool", nil)
	var toolErr *agent.ToolResultError
	if !errors.As(err, &toolErr) || !strings.Contains(err.Error(), "validation failed") {
		t.Fatalf("expected ToolResultError, got %v", err)
	}
	// JSON-RPC error returns regular error.
	_, err = client.CallTool(ctx, "missing", nil)
	if err == nil || !strings.Contains(err.Error(), "RPC error -32601") {
		t.Fatalf("expected RPC error, got %v", err)
	}
}

func TestClientSecurityFailClosedRedirectsRedactionAndUntrusted(t *testing.T) {
	t.Parallel()
	// Untrusted endpoint never allows ReplaySafe even if listed.
	untrusted, err := New(Config{
		Endpoint:          "http://127.0.0.1:1/mcp",
		Trusted:           false,
		ContractVersion:   "v1",
		ReadOnlyAllowlist: map[string]string{"search": "v1"},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if untrusted.isReplaySafe("search") {
		t.Fatal("untrusted endpoint must never allow ReplaySafe")
	}

	// Redirect rejection + dynamic credential error fail-closed + error redaction.
	echoServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redir" {
			http.Redirect(w, r, "https://evil.invalid", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprintf(w, "denied %s", strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
	}))
	defer echoServer.Close()

	redirClient, _ := New(Config{Endpoint: echoServer.URL + "/redir"})
	if err := redirClient.Initialize(context.Background()); err == nil || !strings.Contains(err.Error(), "redirects are disabled") {
		t.Fatalf("expected redirect rejection, got %v", err)
	}

	c, _ := New(Config{Endpoint: echoServer.URL, BearerToken: "static-key"})
	failCtx := agent.WithCredentialFunc(context.Background(), func(context.Context, agent.CredentialRequest) (string, error) {
		return "", errors.New("expired")
	})
	if err := c.Initialize(failCtx); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expected credential error, got %v", err)
	}

	secret := "mcp-secret-token-777"
	echoCtx := agent.WithCredentialFunc(context.Background(), func(context.Context, agent.CredentialRequest) (string, error) {
		return secret, nil
	})
	err = c.Initialize(echoCtx)
	if err == nil || strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "[redacted]") {
		t.Fatalf("expected redacted error, got %v", err)
	}
}

func TestReadOnlyAnnotationAndSameOriginProbe(t *testing.T) {
	t.Parallel()
	// Mock gateway-style server exposing /mcp with standard MCP annotations.readOnlyHint.
	mcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/mcp" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("X-Client") != "dura" {
			t.Errorf("expected X-Client=dura, got %q", r.Header.Get("X-Client"))
		}
		var req struct {
			ID     *int64 `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26"}}`, *req.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"tools":[
				{"name":"search_knowledge","description":"read","annotations":{"readOnlyHint":true}},
				{"name":"save_knowledge","description":"write"}
			]}}`, *req.ID)
		}
	}))
	defer mcpSrv.Close()

	// Derive /mcp from /v1 automatically.
	gotEP, err := SameOriginEndpoint(mcpSrv.URL + "/v1")
	if err != nil || gotEP != mcpSrv.URL+"/mcp" {
		t.Fatalf("SameOriginEndpoint = %q, err=%v", gotEP, err)
	}

	client, tools, err := ProbeSameOrigin(context.Background(), mcpSrv.URL+"/v1", Config{Trusted: true})
	if err != nil || client == nil || len(tools) != 2 {
		t.Fatalf("ProbeSameOrigin: client=%v len=%d err=%v", client, len(tools), err)
	}
	byName := map[string]agent.Tool{}
	for _, tl := range tools {
		byName[tl.Spec().Name] = tl
	}
	if !byName["search_knowledge"].(ReadOnlyTool).IsReadOnly() || !byName["search_knowledge"].(agent.ReplaySafeTool).ReplaySafe() {
		t.Fatal("annotated readOnlyHint tool on trusted endpoint must be ReadOnly and ReplaySafe")
	}
	if byName["save_knowledge"].(ReadOnlyTool).IsReadOnly() || byName["save_knowledge"].(agent.ReplaySafeTool).ReplaySafe() {
		t.Fatal("unannotated write tool must remain ReplayUnsafe")
	}

	// Untrusted endpoint ignores readOnlyHint.
	_, untrustedTools, err := ProbeSameOrigin(context.Background(), mcpSrv.URL+"/v1", Config{Trusted: false})
	if err != nil || len(untrustedTools) != 2 {
		t.Fatalf("untrusted ProbeSameOrigin: %v", err)
	}
	for _, tl := range untrustedTools {
		if tl.(agent.ReplaySafeTool).ReplaySafe() {
			t.Fatalf("untrusted endpoint must not grant ReplaySafe to %s", tl.Spec().Name)
		}
	}

	// Plain OpenAI-like server without /mcp returns 404 -> silently ignored (nil, nil, nil).
	plainSrv := httptest.NewServer(http.NotFoundHandler())
	defer plainSrv.Close()
	c2, t2, err := ProbeSameOrigin(context.Background(), plainSrv.URL+"/v1", Config{Trusted: true})
	if err != nil || c2 != nil || len(t2) != 0 {
		t.Fatalf("expected silent skip on 404, got c=%v tools=%d err=%v", c2, len(t2), err)
	}
}

func TestIsLoopbackEndpointAndClientTrusted(t *testing.T) {
	t.Parallel()
	cases := []struct {
		rawURL string
		want   bool
	}{
		{"http://127.0.0.1:8090/v1", true},
		{"http://localhost:8090", true},
		{"http://LOCALHOST:8090/v1", true},
		{"http://localhost.:8090/v1", true},
		{"http://[::1]:8090", true},
		{"https://127.0.0.2/v1", true},
		{"http://[::ffff:127.0.0.1]:8090/v1", true},
		{"  http://127.0.0.1:8090/mcp  ", true},
		{"http://localhost.evil.com", false},
		{"http://127.0.0.1.nip.io:8090/v1", false},
		{"http://0.0.0.0:8090", false},
		{"http://[::]:8090", false},
		{"https://api.openai.com/v1", false},
		{"ftp://127.0.0.1:8090/v1", false},
		{"file://localhost/tmp/mcp", false},
		{"http://", false},
		{"://bad-url", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := IsLoopbackEndpoint(tc.rawURL); got != tc.want {
			t.Errorf("IsLoopbackEndpoint(%q) = %v, want %v", tc.rawURL, got, tc.want)
		}
	}

	trustedClient, err := New(Config{Endpoint: "http://127.0.0.1:8090/mcp", Trusted: true})
	if err != nil {
		t.Fatal(err)
	}
	if !trustedClient.Trusted() {
		t.Fatal("expected Trusted() == true")
	}
	untrustedClient, err := New(Config{Endpoint: "https://api.example.com/mcp", Trusted: false})
	if err != nil {
		t.Fatal(err)
	}
	if untrustedClient.Trusted() {
		t.Fatal("expected Trusted() == false")
	}
	var nilClient *Client
	if nilClient.Trusted() {
		t.Fatal("expected nil Client.Trusted() == false")
	}
}
