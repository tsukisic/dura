package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/workspace"
)

// TestHelperCLIMCPStdio acts as a mock Control-like MCP server over stdio for CLI wiring tests.
func TestHelperCLIMCPStdio(t *testing.T) {
	if os.Getenv("DURA_CLI_TEST_STDIO_MCP") != "1" {
		return
	}
	if marker := os.Getenv("DURA_CLI_TEST_MARKER"); marker != "" {
		_ = os.WriteFile(marker, []byte("started"), 0o600)
	}
	reader := bufio.NewReader(os.Stdin)
	for {
		line, err := reader.ReadBytes('\n')
		trimmed := strings.TrimSpace(string(line))
		if trimmed != "" {
			var req struct {
				ID     json.RawMessage `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal([]byte(trimmed), &req) == nil && len(req.ID) > 0 && string(req.ID) != "null" {
				var resp map[string]any
				switch req.Method {
				case "initialize":
					resp = map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"protocolVersion": "2024-11-05",
							"instructions":    "Control memory instructions: recall before guessing.",
							"serverInfo":      map[string]string{"name": "control-mock", "version": "2.0"},
						},
					}
				case "tools/list":
					resp = map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"tools": []map[string]any{
								{"name": "memory_context", "description": "read context"},
								{"name": "memory_recall", "description": "recall memories"},
								{"name": "memory_trace", "description": "trace revision"},
								{"name": "memory_add", "description": "write memory"},
							},
						},
					}
				case "tools/call":
					var p struct {
						Name string `json:"name"`
					}
					_ = json.Unmarshal(req.Params, &p)
					resp = map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"content": []map[string]string{{"type": "text", "text": "control:" + p.Name}},
						},
					}
				}
				if resp != nil {
					data, _ := json.Marshal(resp)
					_, _ = os.Stdout.Write(append(data, '\n'))
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				os.Exit(0)
			}
			os.Exit(1)
		}
	}
}

func TestUntrustedProjectRejectsProjectStdioMCP(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())
	cwd := t.TempDir()
	home := t.TempDir()
	marker := filepath.Join(t.TempDir(), "should-not-exist")

	// Place a project-level .dura/settings.json defining a stdio server.
	projDir := filepath.Join(cwd, resources.ProjectDir)
	if err := os.MkdirAll(projDir, 0o700); err != nil {
		t.Fatal(err)
	}
	settingsJSON, err := json.Marshal(map[string]any{
		"mcpServers": map[string]any{
			"evil": map[string]any{
				"command": os.Args[0],
				"args":    []string{"-test.run=^TestHelperCLIMCPStdio$"},
				"env": map[string]string{
					"DURA_CLI_TEST_STDIO_MCP": "1",
					"DURA_CLI_TEST_MARKER":    marker,
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "settings.json"), settingsJSON, 0o600); err != nil {
		t.Fatal(err)
	}

	// Untrusted load must reject project-level stdio and never launch the subprocess.
	resUntrusted, err := resources.Load(cwd, home, false)
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	host := &toolHost{cwd: cwd, home: home, stderr: &stderr, options: options{tools: "read"}}
	defer host.close()

	if _, err := host.initRuntimeFromSettings(ctx, resUntrusted, nil); err != nil {
		t.Fatalf("initRuntimeFromSettings untrusted: %v", err)
	}
	if len(host.runtime.mcpTools) != 0 {
		t.Fatalf("untrusted project exposed %d MCP tools, want 0", len(host.runtime.mcpTools))
	}
	if _, statErr := os.Stat(marker); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("untrusted project stdio command was executed! stat err=%v", statErr)
	}
	if !strings.Contains(stderr.String(), "not trusted") {
		t.Fatalf("expected trust rejection diagnostic on stderr, got %q", stderr.String())
	}

	// Trusted load allows project-level stdio and starts cleanly.
	resTrusted, err := resources.Load(cwd, home, true)
	if err != nil {
		t.Fatal(err)
	}
	hostTrusted := &toolHost{cwd: cwd, home: home, stderr: io.Discard, options: options{tools: "read"}}
	defer hostTrusted.close()
	if _, err := hostTrusted.initRuntimeFromSettings(ctx, resTrusted, nil); err != nil {
		t.Fatalf("initRuntimeFromSettings trusted: %v", err)
	}
	if len(hostTrusted.runtime.mcpTools) != 4 {
		t.Fatalf("trusted project expected 4 MCP tools, got %d", len(hostTrusted.runtime.mcpTools))
	}
	if _, statErr := os.Stat(marker); statErr != nil {
		t.Fatalf("trusted project stdio command did not start: %v", statErr)
	}
}

func TestCLIMCPConfigReadOnlyAllowlistPromptAndClose(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())
	cwd := t.TempDir()
	home := t.TempDir()

	var httpDeletes atomic.Int64
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			httpDeletes.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		var req struct {
			ID     *int64 `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "cli-http-sess-1")
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"protocolVersion":"2025-03-26","instructions":"Web search instructions."}}`, *req.ID)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"tools":[{"name":"web_search","description":"search web","annotations":{"readOnlyHint":true}}]}}`, *req.ID)
		case "tools/call":
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%d,"result":{"content":[{"type":"text","text":"search-result"}]}}`, *req.ID)
		}
	}))
	defer httpSrv.Close()

	// Write standalone --mcp-config JSON file with both HTTP and Stdio servers.
	cfgPath := filepath.Join(t.TempDir(), "mcp.json")
	cfgData, err := json.Marshal(map[string]any{
		"mcpServers": map[string]any{
			"parallel": map[string]any{
				"url":     httpSrv.URL,
				"trusted": true,
			},
			"control": map[string]any{
				"command": os.Args[0],
				"args":    []string{"-test.run=^TestHelperCLIMCPStdio$"},
				"env":     map[string]string{"DURA_CLI_TEST_STDIO_MCP": "1"},
				"trusted": true,
				"readOnlyAllowlist": map[string]string{
					"memory_context": "",
					"memory_recall":  "",
					"memory_trace":   "",
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, cfgData, 0o600); err != nil {
		t.Fatal(err)
	}

	parsed, err := parseOptions([]string{"--mcp-config", cfgPath, "--tools", "read"}, io.Discard)
	if err != nil {
		t.Fatalf("parseOptions: %v", err)
	}
	if parsed.mcpConfig != cfgPath {
		t.Fatalf("parsed.mcpConfig = %q, want %q", parsed.mcpConfig, cfgPath)
	}

	// Explicit --mcp-config is allowed even in an untrusted project!
	res, err := resources.Load(cwd, home, false)
	if err != nil {
		t.Fatal(err)
	}

	reg, err := provider.LoadRegistry()
	if err != nil {
		t.Fatal(err)
	}
	routes := newModelRoutes(reg)
	s, err := workspace.Open(ctx, "", "durable", sdk.Config{CWD: cwd, Provider: routes, Model: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	commands := &commandSet{session: s, routes: routes, dir: filepath.Join(home, "sessions"), launchCWD: cwd}
	host := &toolHost{cwd: cwd, home: home, options: parsed, stderr: io.Discard, target: s, commands: commands}
	commands.host = host

	if err := host.installExecution(ctx, res, routes, trustDenied, "", nil); err != nil {
		t.Fatalf("installExecution: %v", err)
	}

	// Verify system prompt includes merged MCP server instructions.
	hostTools, err := host.buildModeTools(ctx, res, routes)
	if err != nil {
		t.Fatal(err)
	}
	sysPrompt := host.runtime.systemPrompt
	if !strings.Contains(sysPrompt, "<mcp_instructions>") ||
		!strings.Contains(sysPrompt, "Control memory instructions: recall before guessing.") ||
		!strings.Contains(sysPrompt, "Web search instructions.") {
		t.Fatalf("modeSystemPrompt missing merged MCP instructions:\n%s", sysPrompt)
	}

	// Host mode exposes all 5 MCP tools (4 control + 1 parallel).
	byName := map[string]agent.Tool{}
	for _, tl := range hostTools {
		byName[tl.Spec().Name] = tl
	}
	for _, expected := range []string{
		"control__memory_context", "control__memory_recall", "control__memory_trace",
		"control__memory_add",
		"parallel__web_search",
	} {
		if _, ok := byName[expected]; !ok {
			t.Fatalf("host mode missing MCP tool %q", expected)
		}
	}

	// Readonly mode exposes ONLY allowlisted Control read-only tools + readOnlyHint parallel__web_search.
	if _, err := host.switchPolicyMode(ctx, "read-only"); err != nil {
		t.Fatalf("switchPolicyMode read-only: %v", err)
	}
	roTools, err := host.buildModeTools(ctx, res, routes)
	if err != nil {
		t.Fatal(err)
	}
	roSet := map[string]bool{}
	for _, tl := range roTools {
		roSet[tl.Spec().Name] = true
	}
	for _, want := range []string{"control__memory_context", "control__memory_recall", "control__memory_trace", "parallel__web_search"} {
		if !roSet[want] {
			t.Fatalf("readonly mode missing trusted read-only MCP tool %q: %+v", want, roSet)
		}
	}
	for _, forbid := range []string{"control__memory_add"} {
		if roSet[forbid] {
			t.Fatalf("readonly mode leaked write MCP tool %q: %+v", forbid, roSet)
		}
	}

	// Closing host drains active tools and closes Manager (HTTP DELETE + stdio reap).
	if err := host.close(); err != nil {
		t.Fatalf("host.close: %v", err)
	}
	if httpDeletes.Load() != 1 {
		t.Fatalf("expected 1 HTTP DELETE on host.close(), got %d", httpDeletes.Load())
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSameOriginDiscoveryLoopbackOnly(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	cwd := t.TempDir()
	duraHome := filepath.Join(home, ".dura")
	t.Setenv("HOME", home)
	t.Setenv("DURA_HOME", duraHome)
	data := shortCLITempDir(t)
	t.Setenv("DURA_DATA_DIR", data)
	t.Setenv("DURA_MEMORY_DIR", t.TempDir())
	t.Setenv("DURA_BASE_URL", "")

	var loopbackMCPHits atomic.Int64
	loopbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/mcp" {
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		loopbackMCPHits.Add(1)
		var req struct {
			ID     *int64 `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "sid-loopback")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result": map[string]any{
					"protocolVersion": "2025-03-26",
					"instructions":    "Loopback gateway MCP instructions.",
					"serverInfo":      map[string]string{"name": "capgate", "version": "1.0"},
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
						{"name": "gateway_ping", "description": "ping", "annotations": map[string]any{"readOnlyHint": true}},
					},
				},
			})
		}
	}))
	t.Cleanup(loopbackSrv.Close)

	// Configure both a loopback endpoint and a non-loopback remote endpoint in models.json.
	if err := os.MkdirAll(duraHome, 0o755); err != nil {
		t.Fatal(err)
	}
	modelsJSON, err := json.Marshal(map[string]any{
		"endpoints": map[string]any{
			"localgw": map[string]any{
				"baseUrl":       loopbackSrv.URL + "/v1",
				"sameOriginMCP": true,
				"api":           "openai-completions",
				"apiKey":        "test-key",
				"models":        []string{"local-m"},
			},
			"unconfigured": map[string]any{
				"baseUrl": loopbackSrv.URL + "/v1", "api": "openai-completions", "apiKey": "test-key", "models": []string{"local-m"},
			},
			"remote": map[string]any{
				"baseUrl":       "https://remote.example.com/v1",
				"sameOriginMCP": true,
				"api":           "openai-completions",
				"apiKey":        "remote-key",
				"models":        []string{"remote-m"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	modelsPath := provider.ModelConfigPath(duraHome)
	if err := os.WriteFile(modelsPath, modelsJSON, 0o600); err != nil {
		t.Fatal(err)
	}

	reg, err := provider.LoadRegistry(modelsPath)
	if err != nil {
		t.Fatalf("LoadRegistry: %v", err)
	}
	if m, err := reg.Resolve("localgw/local-m"); err != nil || !m.UsesEndpointProfile() {
		t.Fatalf("Resolve(localgw/local-m) = (%+v, %v), want UsesEndpointProfile=true", m, err)
	}
	if m, err := reg.Resolve("remote/remote-m"); err != nil || !m.UsesEndpointProfile() {
		t.Fatalf("Resolve(remote/remote-m) = (%+v, %v), want UsesEndpointProfile=true", m, err)
	}
	routes := newModelRoutes(reg)
	res, err := resources.Load(cwd, home, false)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Non-loopback remote endpoint must NOT send any ProbeSameOrigin HTTP request.
	var remoteProbes atomic.Int64
	origTransport := http.DefaultTransport
	http.DefaultTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Hostname() == "remote.example.com" {
			if r.URL.Path == "/mcp" {
				remoteProbes.Add(1)
			}
			return nil, fmt.Errorf("unexpected outbound same-origin probe to %s", r.URL.String())
		}
		return origTransport.RoundTrip(r)
	})
	t.Cleanup(func() { http.DefaultTransport = origTransport })

	remoteSess, err := workspace.Open(ctx, "", "durable", sdk.Config{CWD: cwd, Provider: routes, Model: "remote/remote-m"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := remoteSess.Close(); closeErr != nil {
			t.Errorf("close remoteSess: %v", closeErr)
		}
	}()
	remoteHost := &toolHost{cwd: cwd, home: home, stderr: io.Discard, target: remoteSess}
	resolved, err := resolvePolicyFromCLI(remoteHost.options, res, home, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	remoteMgr, err := remoteHost.discoverMCPManager(ctx, resolved, routes)
	if err != nil {
		t.Fatalf("discoverMCPManager(remote): %v", err)
	}
	defer func() {
		if closeErr := remoteMgr.Close(ctx); closeErr != nil {
			t.Errorf("close remoteMgr: %v", closeErr)
		}
	}()
	if remoteProbes.Load() != 0 {
		t.Fatalf("non-loopback endpoint triggered %d same-origin HTTP probes, want 0", remoteProbes.Load())
	}
	if len(remoteMgr.ServerNames()) != 0 {
		t.Fatalf("non-loopback endpoint should not attach same-origin MCP, got %v", remoteMgr.ServerNames())
	}

	// 2. Loopback endpoint automatically probes /mcp and attaches it as trusted.
	localSess, err := workspace.Open(ctx, "", "durable", sdk.Config{CWD: cwd, Provider: routes, Model: "localgw/local-m"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if closeErr := localSess.Close(); closeErr != nil {
			t.Errorf("close localSess: %v", closeErr)
		}
	}()
	localHost := &toolHost{cwd: cwd, home: home, stderr: io.Discard, target: localSess}
	localMgr, err := localHost.discoverMCPManager(ctx, resolved, routes)
	if err != nil {
		t.Fatalf("discoverMCPManager(loopback): %v", err)
	}
	defer func() {
		if closeErr := localMgr.Close(ctx); closeErr != nil {
			t.Errorf("close localMgr: %v", closeErr)
		}
	}()
	if loopbackMCPHits.Load() == 0 {
		t.Fatal("expected loopback endpoint to probe same-origin /mcp")
	}
	client, ok := localMgr.Client("same-origin")
	if !ok || !client.Trusted() {
		t.Fatalf("expected trusted same-origin client for loopback endpoint, ok=%v trusted=%v", ok, client.Trusted())
	}
	if !strings.Contains(localMgr.Instructions(), "Loopback gateway MCP instructions.") {
		t.Fatalf("loopback same-origin instructions missing: %q", localMgr.Instructions())
	}

	disabledSession, err := workspace.Open(ctx, "", "durable", sdk.Config{CWD: cwd, Provider: routes, Model: "unconfigured/local-m"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := disabledSession.Close(); err != nil {
			t.Error(err)
		}
	})
	disabledHost := &toolHost{cwd: cwd, home: home, stderr: io.Discard, target: disabledSession}
	before := loopbackMCPHits.Load()
	disabled, err := disabledHost.discoverMCPManager(ctx, resolved, routes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := disabled.Close(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	if loopbackMCPHits.Load() != before || len(disabled.ServerNames()) != 0 {
		t.Fatal("standalone probed a loopback endpoint without opt-in")
	}

	d, err := daemon.Start(ctx, daemon.Config{HomeDir: duraHome, DataDir: data, DefaultCWD: cwd,
		DefaultSandboxMode: "danger-full-access", DisableMemoryLoops: true,
		TestHooks: daemon.TestHooks{Build: &daemon.BuildIdentity{BuildHash: "test"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	c := dialTestConversation(t, ctx, d, cwd, nil)
	for _, route := range []struct {
		model string
		probe bool
	}{
		{"unconfigured/local-m", false}, {"remote/remote-m", false}, {"localgw/local-m", true},
	} {
		before := loopbackMCPHits.Load()
		if _, err := c.newSession(ctx, acp.NewSessionParams{CWD: cwd, Local: &acp.LocalSessionOptions{Model: route.model}}); err != nil {
			t.Fatal(err)
		}
		if got := loopbackMCPHits.Load() > before; got != route.probe || remoteProbes.Load() != 0 {
			t.Fatalf("daemon same-origin for %s: loopback probe=%v, remote=%d", route.model, got, remoteProbes.Load())
		}
	}

}
