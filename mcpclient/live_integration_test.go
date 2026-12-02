package mcpclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
)

const (
	defaultParallelMCPURL = "https://mcp.parallel.ai/mcp"
	defaultControlBinPath = "/Users/boobyyang/project/control/control"
	defaultControlSrcDir  = "/Users/boobyyang/project/control"
)

// TestLiveThreeWayMCP mounts three real/local MCP transports concurrently in one Dura
// Manager process:
//  1. Parallel Search (live HTTP SSE: https://mcp.parallel.ai/mcp)
//  2. Control (live local Stdio binary with isolated /tmp CONTROL_DATA_DIR & CONTROL_MEMORY_DIR)
//  3. CapGate (HTTP JSON: live running CapGate /mcp when available, or local CapGate-spec HTTP JSON handler)
//
// Run with: MCP_LIVE_TEST=1 go test -v ./mcpclient -run TestLiveThreeWayMCP
func TestLiveThreeWayMCP(t *testing.T) {
	if os.Getenv("MCP_LIVE_TEST") != "1" {
		t.Skip("set MCP_LIVE_TEST=1 to run live three-way MCP integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 1. Resolve Control binary (prefer existing binary, fallback to building into TempDir).
	controlBin := resolveControlBinary(t)
	controlDataDir := t.TempDir()
	controlMemDir := t.TempDir()

	// 2. Resolve CapGate endpoint: prefer CAPGATE_MCP_URL or running local CapGate,
	//    otherwise start a local CapGate-compatible HTTP JSON /mcp handler.
	capgateURL, capgateToken, capgateMode, capgateCleanup := resolveCapGateEndpoint(t, ctx)
	defer capgateCleanup()

	parallelURL := strings.TrimSpace(os.Getenv("PARALLEL_MCP_URL"))
	if parallelURL == "" {
		parallelURL = defaultParallelMCPURL
	}

	mgr, err := NewManager(ctx, map[string]Config{
		"parallel": {
			Transport:  "http",
			Endpoint:   parallelURL,
			Trusted:    true,
			Required:   true,
			HTTPClient: &http.Client{Timeout: 30 * time.Second},
		},
		"control": {
			Transport: "stdio",
			Command:   controlBin,
			Args:      []string{"mcp"},
			Env: map[string]string{
				"CONTROL_DATA_DIR":   controlDataDir,
				"CONTROL_MEMORY_DIR": controlMemDir,
			},
			Trusted: true,
			ReadOnlyAllowlist: map[string]string{
				"memory_context": "",
				"memory_recall":  "",
				"memory_trace":   "",
			},
			Required: true,
		},
		"capgate": {
			Transport:       "http",
			Endpoint:        capgateURL,
			BearerToken:     capgateToken,
			Trusted:         true,
			ContractVersion: "v1.3",
			Required:        true,
			HTTPClient:      &http.Client{Timeout: 15 * time.Second},
		},
	})
	if err != nil {
		t.Fatalf("NewManager three-way failed: %v", err)
	}

	byPublicName := make(map[string]agent.Tool)
	for _, tl := range mgr.Tools() {
		byPublicName[tl.Spec().Name] = tl
	}

	// Capture Control subprocess PID before closing to verify zero leftover child processes.
	controlClient, ok := mgr.Client("control")
	if !ok {
		t.Fatal("missing control client in manager")
	}
	controlPID := controlClient.tr.(*stdioTransport).processPID()
	if controlPID <= 0 {
		t.Fatalf("expected positive Control stdio PID, got %d", controlPID)
	}

	// --- Leg 1: Parallel Search (HTTP SSE) ---
	parallelClient, ok := mgr.Client("parallel")
	if !ok {
		t.Fatal("missing parallel client in manager")
	}
	searchTool, ok := byPublicName["parallel__web_search"]
	if !ok {
		t.Fatalf("parallel__web_search not discovered; tools=%v", toolNames(mgr.Tools()))
	}
	searchBlocks, err := searchTool.Execute(ctx, json.RawMessage(`{"objective":"Find the official Model Context Protocol specification summary","search_queries":["Model Context Protocol specification"]}`), nil)
	if err != nil {
		t.Fatalf("parallel__web_search call failed: %v", err)
	}
	parallelSummary := summarizeBlocks(searchBlocks, 200)
	if parallelSummary == "" {
		t.Fatal("parallel__web_search returned empty content")
	}
	t.Logf("[LEG 1: parallel] server=%s public=%s remote=%s protocol=%s response_mode=%s instructions_len=%d summary=%q",
		parallelClient.ServerName(),
		searchTool.Spec().Name,
		searchTool.(RemoteToolInfo).RemoteName(),
		parallelClient.ProtocolVersion(),
		parallelClient.LastResponseMode(),
		len(parallelClient.Instructions()),
		parallelSummary,
	)

	// --- Leg 2: Control (Local Stdio, isolated TempDir) ---
	if strings.TrimSpace(controlClient.Instructions()) == "" {
		t.Fatal("control MCP returned empty instructions")
	}
	for _, roName := range []string{"control__memory_context", "control__memory_recall", "control__memory_trace"} {
		tl, exists := byPublicName[roName]
		if !exists {
			t.Fatalf("control missing tool %q", roName)
		}
		if !tl.(ReadOnlyTool).IsReadOnly() || !tl.(agent.ReplaySafeTool).ReplaySafe() {
			t.Fatalf("control tool %q must be ReadOnly and ReplaySafe", roName)
		}
	}
	for _, rwName := range []string{"control__memory_add", "control__watch_manage", "control__inbox_manage"} {
		tl, exists := byPublicName[rwName]
		if !exists {
			t.Fatalf("control missing tool %q", rwName)
		}
		if tl.(ReadOnlyTool).IsReadOnly() || tl.(agent.ReplaySafeTool).ReplaySafe() {
			t.Fatalf("control write tool %q must NOT be ReadOnly/ReplaySafe", rwName)
		}
	}
	memCtxTool := byPublicName["control__memory_context"]
	memCtxBlocks, err := memCtxTool.Execute(ctx, json.RawMessage(`{"scope":"global"}`), nil)
	if err != nil {
		t.Fatalf("control__memory_context failed: %v", err)
	}
	memRecallTool := byPublicName["control__memory_recall"]
	memRecallBlocks, err := memRecallTool.Execute(ctx, json.RawMessage(`{"query":"mcp integration smoke"}`), nil)
	if err != nil {
		t.Fatalf("control__memory_recall failed: %v", err)
	}
	controlSummary := fmt.Sprintf("context=%q recall=%q", summarizeBlocks(memCtxBlocks, 120), summarizeBlocks(memRecallBlocks, 120))
	t.Logf("[LEG 2: control] server=%s public=%s remote=%s protocol=%s response_mode=%s pid=%d instructions_len=%d summary=%s",
		controlClient.ServerName(),
		memCtxTool.Spec().Name,
		memCtxTool.(RemoteToolInfo).RemoteName(),
		controlClient.ProtocolVersion(),
		controlClient.LastResponseMode(),
		controlPID,
		len(controlClient.Instructions()),
		controlSummary,
	)

	// --- Leg 3: CapGate (HTTP JSON) ---
	capgateClient, ok := mgr.Client("capgate")
	if !ok {
		t.Fatal("missing capgate client in manager")
	}
	listKBTool, ok := byPublicName["capgate__list_knowledge"]
	if !ok {
		t.Fatalf("capgate__list_knowledge not discovered; tools=%v", toolNames(mgr.Tools()))
	}
	searchKBTool, ok := byPublicName["capgate__search_knowledge"]
	if !ok {
		t.Fatalf("capgate__search_knowledge not discovered; tools=%v", toolNames(mgr.Tools()))
	}
	callCtx := agent.WithIdentity(ctx, agent.RequestIdentity{
		TraceID:    "tr-live-three-way",
		AgentID:    "root",
		ToolCallID: "tc-capgate-1",
		IntentID:   "intent-capgate-1",
	})
	listBlocks, err := listKBTool.Execute(callCtx, json.RawMessage(`{}`), nil)
	if err != nil {
		t.Fatalf("capgate__list_knowledge failed: %v", err)
	}
	kbSearchBlocks, err := searchKBTool.Execute(callCtx, json.RawMessage(`{"query":"mcp architecture"}`), nil)
	if err != nil {
		t.Fatalf("capgate__search_knowledge failed: %v", err)
	}
	capgateSummary := fmt.Sprintf("list=%q search=%q", summarizeBlocks(listBlocks, 120), summarizeBlocks(kbSearchBlocks, 120))
	t.Logf("[LEG 3: capgate] mode=%s server=%s public=%s remote=%s protocol=%s response_mode=%s instructions_len=%d summary=%s",
		capgateMode,
		capgateClient.ServerName(),
		listKBTool.Spec().Name,
		listKBTool.(RemoteToolInfo).RemoteName(),
		capgateClient.ProtocolVersion(),
		capgateClient.LastResponseMode(),
		len(capgateClient.Instructions()),
		capgateSummary,
	)

	// Verify merged instructions include all 3 servers.
	mergedInstr := mgr.Instructions()
	if !strings.Contains(mergedInstr, "## MCP server: parallel") ||
		!strings.Contains(mergedInstr, "## MCP server: control") ||
		!strings.Contains(mergedInstr, "## MCP server: capgate") {
		t.Fatalf("merged manager instructions missing expected server headers:\n%s", mergedInstr)
	}

	// Close all 3 transports and assert Control child process exited cleanly with zero leftovers.
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer closeCancel()
	if err := mgr.Close(closeCtx); err != nil {
		t.Fatalf("Manager.Close failed: %v", err)
	}
	assertProcessExited(t, controlPID)
	t.Logf("[CLOSE] Manager.Close()=ok control_pid=%d reaped=true", controlPID)
}

func resolveControlBinary(t *testing.T) string {
	t.Helper()
	if custom := strings.TrimSpace(os.Getenv("CONTROL_MCP_BIN")); custom != "" {
		return custom
	}
	if info, err := os.Stat(defaultControlBinPath); err == nil && !info.IsDir() {
		return defaultControlBinPath
	}
	outBin := filepath.Join(t.TempDir(), "control")
	cmd := exec.Command("go", "build", "-o", outBin, ".")
	cmd.Dir = defaultControlSrcDir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("failed to build control binary from %s: %v\n%s", defaultControlSrcDir, err, string(out))
	}
	return outBin
}

func resolveCapGateEndpoint(t *testing.T, ctx context.Context) (urlStr, token, mode string, cleanup func()) {
	t.Helper()
	if envURL := strings.TrimSpace(os.Getenv("CAPGATE_MCP_URL")); envURL != "" {
		return envURL, strings.TrimSpace(os.Getenv("CAPGATE_MCP_TOKEN")), "live-capgate-env", func() {}
	}
	// Probe standard local CapGate /mcp endpoint (skip cleanly if not running or non-MCP).
	probeCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	if c, tools, err := ProbeSameOrigin(probeCtx, "http://127.0.0.1:8080/v1", Config{Trusted: true}); err == nil && c != nil && len(tools) > 0 {
		_ = c.Close(probeCtx)
		return "http://127.0.0.1:8080/mcp", "", "live-capgate-local", func() {}
	}

	// Local CapGate service is not running on this host; spin up a local CapGate-spec HTTP JSON /mcp
	// handler mirroring gateway/internal/server/mcp.go (stateless JSON, Bearer auth, progressive KB tools).
	const testBearer = "capgate-live-smoke-bearer-token"
	const capgateInstructions = "Knowledge base over kb:// virtual paths. Follow progressive disclosure: call list_knowledge (L0) to discover directories and documents, use search_knowledge or grep_knowledge to locate hits, and call read_document (L2) to read specific chunk ranges."

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/mcp" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+testBearer {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			ID     *int64          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result": map[string]any{
					"protocolVersion": "2025-03-26",
					"instructions":    capgateInstructions,
					"serverInfo":      map[string]string{"name": "gateway", "version": "1.3.0-local-handler"},
				},
			})
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{"name": "list_knowledge", "description": "List immediate subdirectories and documents.", "inputSchema": map[string]any{"type": "object", "properties": map[string]any{"prefix": map[string]any{"type": "string"}}}, "annotations": map[string]any{"readOnlyHint": true}},
						{"name": "search_knowledge", "description": "Search the knowledge base for relevant passages.", "inputSchema": map[string]any{"type": "object", "required": []string{"query"}, "properties": map[string]any{"query": map[string]any{"type": "string"}}}, "annotations": map[string]any{"readOnlyHint": true}},
						{"name": "grep_knowledge", "description": "Find exact text in the knowledge base.", "inputSchema": map[string]any{"type": "object", "required": []string{"pattern"}, "properties": map[string]any{"pattern": map[string]any{"type": "string"}}}, "annotations": map[string]any{"readOnlyHint": true}},
						{"name": "read_document", "description": "Read chunks from a kb:// citation.", "inputSchema": map[string]any{"type": "object", "required": []string{"uri"}, "properties": map[string]any{"uri": map[string]any{"type": "string"}}}, "annotations": map[string]any{"readOnlyHint": true}},
						{"name": "save_knowledge", "description": "Submit a Markdown note for indexing.", "inputSchema": map[string]any{"type": "object", "required": []string{"path", "content"}, "properties": map[string]any{"path": map[string]any{"type": "string"}, "content": map[string]any{"type": "string"}}}},
						{"name": "get_job_status", "description": "Check an indexing job status.", "inputSchema": map[string]any{"type": "object", "required": []string{"job_id"}, "properties": map[string]any{"job_id": map[string]any{"type": "string"}}}, "annotations": map[string]any{"readOnlyHint": true}},
					},
				},
			})
		case "tools/call":
			var p struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			}
			_ = json.Unmarshal(req.Params, &p)
			var payload string
			switch p.Name {
			case "list_knowledge":
				payload = `{"directories":["architecture/"],"documents":[{"uri":"kb://architecture/mcp-gateway.md","title":"CapGate MCP Architecture"}]}`
			case "search_knowledge":
				payload = `{"results":[{"uri":"kb://architecture/mcp-gateway.md#chunk-0","score":0.92,"text":"CapGate exposes stateless JSON-RPC 2.0 Streamable HTTP MCP over /mcp with Bearer auth and progressive KB disclosure."}]}`
			default:
				payload = fmt.Sprintf(`{"tool":%q,"status":"ok"}`, p.Name)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result": map[string]any{
					"content": []map[string]string{{"type": "text", "text": payload}},
				},
			})
		}
	}))
	return srv.URL + "/mcp", testBearer, "local-capgate-http-json-handler", srv.Close
}

func summarizeBlocks(blocks []agent.Block, maxLen int) string {
	var parts []string
	for _, b := range blocks {
		if t := strings.TrimSpace(b.Text); t != "" {
			parts = append(parts, t)
		}
	}
	joined := strings.Join(parts, " | ")
	joined = strings.ReplaceAll(joined, "\n", " ")
	joined = strings.ReplaceAll(joined, "\r", " ")
	runes := []rune(joined)
	if len(runes) > maxLen {
		return string(runes[:maxLen]) + "..."
	}
	return joined
}

func toolNames(tools []agent.Tool) []string {
	out := make([]string, 0, len(tools))
	for _, tl := range tools {
		out = append(out, tl.Spec().Name)
	}
	return out
}

func assertProcessExited(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("Control subprocess pid=%d still alive after Manager.Close()", pid)
}
