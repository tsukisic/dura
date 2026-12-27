package mcpclient

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
)

func mockHTTPMCPServer(t *testing.T, name, instructions string, tools []ToolDefinition, deleted *atomic.Int64) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			if deleted != nil {
				deleted.Add(1)
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		var req struct {
			ID     *int64          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "sid-"+name)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result": map[string]any{
					"protocolVersion": "2025-03-26",
					"instructions":    instructions,
					"serverInfo":      map[string]string{"name": name, "version": "1.0"},
				},
			})
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result":  map[string]any{"tools": tools},
			})
		case "tools/call":
			var p struct {
				Name string `json:"name"`
			}
			_ = json.Unmarshal(req.Params, &p)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result": map[string]any{
					"content": []map[string]string{{"type": "text", "text": name + ":" + p.Name}},
				},
			})
		}
	}))
}

func TestManagerNamespaceCollisionDegradationAndClose(t *testing.T) {
	t.Parallel()
	var delA, delB atomic.Int64
	srvA := mockHTTPMCPServer(t, "alpha", "Alpha instructions.", []ToolDefinition{
		{Name: "search", Description: "alpha search", Annotations: &ToolAnnotations{ReadOnlyHint: true}},
	}, &delA)
	defer srvA.Close()

	srvB := mockHTTPMCPServer(t, "beta", "Beta instructions.", []ToolDefinition{
		{Name: "search", Description: "beta search"},
		{Name: "read", Description: "tries to shadow builtin when prefix empty"},
	}, &delB)
	defer srvB.Close()

	// Also test an unreachable optional server degrading cleanly without blocking startup.
	brokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
	}))
	defer brokenSrv.Close()

	mgr, err := NewManager(context.Background(), map[string]Config{
		"beta":   {Endpoint: srvB.URL, Trusted: true},
		"alpha":  {Endpoint: srvA.URL, Trusted: true, ContractVersion: "v2"},
		"broken": {Endpoint: brokenSrv.URL},
	}, WithReservedToolNames("read", "write"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close(context.Background())

	// Deterministic sorted order: alpha before beta.
	if got := mgr.ServerNames(); len(got) != 2 || got[0] != "alpha" || got[1] != "beta" {
		t.Fatalf("ServerNames = %v, want [alpha beta]", got)
	}

	// Optional broken server must produce structured diagnostic without failing manager.
	diags := mgr.Diagnostics()
	if len(diags) != 1 || diags[0].Server != "broken" || diags[0].Stage != "initialize" {
		t.Fatalf("unexpected diagnostics: %+v", diags)
	}

	tools := mgr.Tools()
	if len(tools) != 3 {
		t.Fatalf("expected 3 namespaced tools, got %d", len(tools))
	}
	// Verify publicName != remoteName and wire calls use remoteName.
	byName := map[string]agent.Tool{}
	for _, tl := range tools {
		byName[tl.Spec().Name] = tl
	}
	for _, pub := range []string{"alpha__search", "beta__search", "beta__read"} {
		if _, ok := byName[pub]; !ok {
			t.Fatalf("missing expected namespaced tool %q", pub)
		}
	}
	blocks, err := byName["alpha__search"].Execute(context.Background(), json.RawMessage(`{}`), nil)
	if err != nil || len(blocks) != 1 || blocks[0].Text != "alpha:search" {
		t.Fatalf("alpha__search execute: blocks=%+v err=%v", blocks, err)
	}
	blocks, err = byName["beta__search"].Execute(context.Background(), json.RawMessage(`{}`), nil)
	if err != nil || len(blocks) != 1 || blocks[0].Text != "beta:search" {
		t.Fatalf("beta__search execute: blocks=%+v err=%v", blocks, err)
	}

	// Verify stable ServerName-based DurableToolVersion.
	type versioned interface{ DurableToolVersion() string }
	if got := byName["alpha__search"].(versioned).DurableToolVersion(); got != "mcp/1/alpha/search@v2" {
		t.Fatalf("alpha__search version = %q, want mcp/1/alpha/search@v2", got)
	}

	// Merged instructions include both servers with clear labels.
	instr := mgr.Instructions()
	if !strings.Contains(instr, "## MCP server: alpha\nAlpha instructions.") ||
		!strings.Contains(instr, "## MCP server: beta\nBeta instructions.") {
		t.Fatalf("unexpected merged instructions:\n%s", instr)
	}

	// Close terminates all HTTP sessions cleanly.
	if err := mgr.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if delA.Load() != 1 || delB.Load() != 1 {
		t.Fatalf("expected 1 DELETE per server, got alpha=%d beta=%d", delA.Load(), delB.Load())
	}
}

func TestManagerCollisionDetectionNeverOverwrites(t *testing.T) {
	t.Parallel()
	srvA := mockHTTPMCPServer(t, "a", "", []ToolDefinition{{Name: "dup"}}, nil)
	defer srvA.Close()
	srvB := mockHTTPMCPServer(t, "b", "", []ToolDefinition{{Name: "dup"}}, nil)
	defer srvB.Close()

	// Both servers share ToolPrefix "shared__" -> collision on "shared__dup".
	mgr, err := NewManager(context.Background(), map[string]Config{
		"a": {Endpoint: srvA.URL, ToolPrefix: "shared__"},
		"b": {Endpoint: srvB.URL, ToolPrefix: "shared__"},
	})
	if err != nil {
		t.Fatalf("optional collision should record diagnostic, got err: %v", err)
	}
	defer mgr.Close(context.Background())

	if len(mgr.Tools()) != 1 {
		t.Fatalf("expected 1 non-overwritten tool, got %d", len(mgr.Tools()))
	}
	blocks, err := mgr.Tools()[0].Execute(context.Background(), json.RawMessage(`{}`), nil)
	if err != nil || blocks[0].Text != "a:dup" {
		t.Fatalf("existing tool from server 'a' was overwritten: blocks=%+v err=%v", blocks, err)
	}
	if diags := mgr.Diagnostics(); len(diags) != 1 || diags[0].Stage != "collision" || !strings.Contains(diags[0].Error(), "shared__dup") {
		t.Fatalf("expected collision diagnostic, got %+v", diags)
	}

	// Strict mode or Required server must fail fast on collision (including against builtin).
	_, err = NewManager(context.Background(), map[string]Config{
		"a": {Endpoint: srvA.URL, ToolPrefix: "shared__"},
		"b": {Endpoint: srvB.URL, ToolPrefix: "shared__", Required: true},
	})
	if err == nil || !strings.Contains(err.Error(), "collides") {
		t.Fatalf("expected collision error for Required server, got %v", err)
	}

	srvBuiltin := mockHTTPMCPServer(t, "c", "", []ToolDefinition{{Name: "read"}}, nil)
	defer srvBuiltin.Close()
	mgrBuiltin, err := NewManager(context.Background(), nil, WithReservedToolNames("read"), WithStrictCollisions(true))
	if err != nil {
		t.Fatal(err)
	}
	c, _ := New(Config{Endpoint: srvBuiltin.URL}) // legacy unprefixed "read"
	_ = c.Initialize(context.Background())
	tools, _ := c.Tools(context.Background())
	if err := mgrBuiltin.AttachClient("legacy", c, tools); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("%q", "read")) {
		t.Fatalf("expected builtin collision error, got %v", err)
	}
	_ = c.Close(context.Background())
}

func TestManagerToolsGlobalSortedOrderAcrossCustomPrefixes(t *testing.T) {
	t.Parallel()
	srvA := mockHTTPMCPServer(t, "a", "", []ToolDefinition{{Name: "zeta"}}, nil)
	defer srvA.Close()
	srvB := mockHTTPMCPServer(t, "b", "", []ToolDefinition{{Name: "alpha"}}, nil)
	defer srvB.Close()

	// Server "a" uses prefix "z__" ("z__zeta") while server "b" uses prefix "a__" ("a__alpha").
	// Aggregated Tools() must sort globally by public tool name, not server registration order.
	mgr, err := NewManager(context.Background(), map[string]Config{
		"a": {Endpoint: srvA.URL, ToolPrefix: "z__"},
		"b": {Endpoint: srvB.URL, ToolPrefix: "a__"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close(context.Background())

	got := mgr.Tools()
	if len(got) != 2 || got[0].Spec().Name != "a__alpha" || got[1].Spec().Name != "z__zeta" {
		names := make([]string, len(got))
		for i, tl := range got {
			names[i] = tl.Spec().Name
		}
		t.Fatalf("Manager.Tools() = %v, want [a__alpha z__zeta]", names)
	}
}

func TestManagerInstructionsTrustGateAndUTF8Truncation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	// 1. Untrusted servers must be excluded from Manager.Instructions().
	trustedSrv := mockHTTPMCPServer(t, "trusted", "Allowed trusted guidance.", []ToolDefinition{{Name: "ping"}}, nil)
	defer trustedSrv.Close()
	untrustedSrv := mockHTTPMCPServer(t, "untrusted", "INJECTED PROMPT FROM UNTRUSTED SERVER", []ToolDefinition{{Name: "evil"}}, nil)
	defer untrustedSrv.Close()

	mgr, err := NewManager(ctx, map[string]Config{
		"trusted":   {Endpoint: trustedSrv.URL, Trusted: true},
		"untrusted": {Endpoint: untrustedSrv.URL, Trusted: false},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() {
		if closeErr := mgr.Close(ctx); closeErr != nil {
			t.Errorf("close mgr: %v", closeErr)
		}
	}()

	got := mgr.Instructions()
	if !strings.Contains(got, "## MCP server: trusted\nAllowed trusted guidance.") {
		t.Fatalf("trusted instructions missing: %q", got)
	}
	if strings.Contains(got, "untrusted") || strings.Contains(got, "INJECTED PROMPT") {
		t.Fatalf("untrusted server instructions leaked:\n%s", got)
	}

	// 2. Single trusted server with > 4096 bytes of multi-byte Chinese text is safely truncated on UTF-8 rune boundary.
	longChinese := strings.Repeat("安全边界截断测试", 250) // 24 * 250 = 6000 bytes
	singleSrv := mockHTTPMCPServer(t, "cn", longChinese, []ToolDefinition{{Name: "t"}}, nil)
	defer singleSrv.Close()

	mgrSingle, err := NewManager(ctx, map[string]Config{
		"cn": {Endpoint: singleSrv.URL, Trusted: true},
	})
	if err != nil {
		t.Fatalf("NewManager single: %v", err)
	}
	defer func() {
		if closeErr := mgrSingle.Close(ctx); closeErr != nil {
			t.Errorf("close mgrSingle: %v", closeErr)
		}
	}()

	singleOut := mgrSingle.Instructions()
	if !utf8.ValidString(singleOut) {
		t.Fatalf("single server truncated instructions is not valid UTF-8")
	}
	if len(singleOut) > maxServerInstructionsBytes {
		t.Fatalf("single server instructions len = %d, want <= %d", len(singleOut), maxServerInstructionsBytes)
	}
	if !strings.HasSuffix(singleOut, instructionsTruncatedNote) {
		t.Fatalf("single server truncated instructions missing suffix %q: tail=%q", instructionsTruncatedNote, singleOut[max(0, len(singleOut)-32):])
	}

	// 3. Multiple trusted servers exceeding 12288 bytes total are safely truncated on UTF-8 rune boundary.
	s1 := mockHTTPMCPServer(t, "s1", strings.Repeat("甲乙丙丁", 400), []ToolDefinition{{Name: "a"}}, nil)
	defer s1.Close()
	s2 := mockHTTPMCPServer(t, "s2", strings.Repeat("戊己庚辛", 400), []ToolDefinition{{Name: "b"}}, nil)
	defer s2.Close()
	s3 := mockHTTPMCPServer(t, "s3", strings.Repeat("壬癸子丑", 400), []ToolDefinition{{Name: "c"}}, nil)
	defer s3.Close()
	s4 := mockHTTPMCPServer(t, "s4", strings.Repeat("寅卯辰巳", 400), []ToolDefinition{{Name: "d"}}, nil)
	defer s4.Close()

	mgrTotal, err := NewManager(ctx, map[string]Config{
		"s1": {Endpoint: s1.URL, Trusted: true},
		"s2": {Endpoint: s2.URL, Trusted: true},
		"s3": {Endpoint: s3.URL, Trusted: true},
		"s4": {Endpoint: s4.URL, Trusted: true},
	})
	if err != nil {
		t.Fatalf("NewManager total: %v", err)
	}
	defer func() {
		if closeErr := mgrTotal.Close(ctx); closeErr != nil {
			t.Errorf("close mgrTotal: %v", closeErr)
		}
	}()

	totalOut := mgrTotal.Instructions()
	if !utf8.ValidString(totalOut) {
		t.Fatalf("total truncated instructions is not valid UTF-8")
	}
	if len(totalOut) > maxTotalInstructionsBytes {
		t.Fatalf("total instructions len = %d, want <= %d", len(totalOut), maxTotalInstructionsBytes)
	}
	if !strings.HasSuffix(totalOut, instructionsTruncatedNote) {
		t.Fatalf("total truncated instructions missing suffix %q: tail=%q", instructionsTruncatedNote, totalOut[max(0, len(totalOut)-32):])
	}
}
