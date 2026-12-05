package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/acp"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/orchestrate"
	"github.com/tsukisic/gopi/provider"
)

func TestIsACPExecutableName(t *testing.T) {
	cases := map[string]bool{
		"dura-acp":                   true,
		"/usr/local/bin/dura-acp":    true,
		"gopi-acp":                   true,
		"/opt/bin/DURA-ACP.EXE":      true,
		"gopi":                       false,
		"/Users/test/.local/bin/gopi": false,
	}
	for input, want := range cases {
		if got := isACPExecutableName(input); got != want {
			t.Errorf("isACPExecutableName(%q) = %v, want %v", input, got, want)
		}
	}
}

func TestACPCommandEndToEndDurableSession(t *testing.T) {
	// Mock OpenAI Chat Completions SSE server.
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		chunks := []string{
			`{"id":"chatcmpl-1","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{"role":"assistant","content":"Dura "},"finish_reason":null}]}`,
			`{"id":"chatcmpl-1","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{"content":"ACP works"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":5,"total_tokens":17}}`,
		}
		for _, c := range chunks {
			fmt.Fprintf(w, "data: %s\n\n", c)
			if flusher != nil {
				flusher.Flush()
			}
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer llm.Close()

	homeDir := t.TempDir()
	workDir := t.TempDir()
	t.Setenv("HOME", homeDir)
	t.Setenv("GOPI_AGENT_DIR", filepath.Join(homeDir, ".gopi"))

	gopiHome := filepath.Join(homeDir, ".gopi")
	if err := os.MkdirAll(gopiHome, 0700); err != nil {
		t.Fatal(err)
	}
	modelsJSON := fmt.Sprintf(`{
  "providers": {
    "local": {
      "api": "openai-completions",
      "baseUrl": %q,
      "apiKey": "test-key",
      "models": [
        {
          "id": "mock-model",
          "name": "Mock Model",
          "contextWindow": 64000,
          "thinkingLevels": ["low", "high"]
        }
      ]
    }
  }
}`, llm.URL+"/v1")
	if err := os.WriteFile(provider.ModelConfigPath(gopiHome), []byte(modelsJSON), 0600); err != nil {
		t.Fatal(err)
	}

	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		err := RunExecutable(ctx, "dura-acp", []string{"--offline", "--model", "local/mock-model", "--no-tools"}, inR, outW, &stderr)
		_ = outW.Close()
		done <- err
	}()
	t.Cleanup(func() {
		_ = inW.Close()
		_ = inR.Close()
		_ = outR.Close()
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Errorf("dura-acp did not exit")
		}
	})

	scanner := bufio.NewScanner(outR)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	send := func(v any) {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := inW.Write(append(b, '\n')); err != nil {
			t.Fatal(err)
		}
	}
	readFrame := func() map[string]any {
		t.Helper()
		if !scanner.Scan() {
			t.Fatalf("EOF reading stdout (err=%v, stderr=%s)", scanner.Err(), stderr.String())
		}
		line := scanner.Text()
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("stdout emitted non-JSON line %q: %v", line, err)
		}
		return m
	}

	// initialize
	send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 2}})
	initRes := readFrame()["result"].(map[string]any)
	if int(initRes["protocolVersion"].(float64)) != 1 {
		t.Fatalf("expected protocolVersion=1, got %v", initRes)
	}

	// session/new
	send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/new",
		"params": map[string]any{"cwd": workDir, "mcpServers": []any{}},
	})
	newFrame := readFrame()
	if newFrame["error"] != nil {
		t.Fatalf("session/new error: %v (stderr=%s)", newFrame["error"], stderr.String())
	}
	newRes := newFrame["result"].(map[string]any)
	sessionID := newRes["sessionId"].(string)
	if sessionID == "" {
		t.Fatal("empty sessionId")
	}

	// session/set_config_option mode -> readonly -> host
	send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/set_config_option",
		"params": map[string]any{"sessionId": sessionID, "configId": "mode", "value": "readonly"},
	})
	// Consume current_mode_update notification + response.
	for {
		f := readFrame()
		if f["id"] != nil {
			if f["error"] != nil {
				t.Fatalf("set mode readonly failed: %v", f["error"])
			}
			break
		}
	}

	// session/prompt against mock LLM
	send(map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "session/prompt",
		"params": map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "say hello"}},
		},
	})
	var reply strings.Builder
	for {
		f := readFrame()
		if f["id"] != nil {
			if f["error"] != nil {
				t.Fatalf("prompt error: %v (stderr=%s)", f["error"], stderr.String())
			}
			if f["result"].(map[string]any)["stopReason"] != "end_turn" {
				t.Fatalf("unexpected stopReason: %v", f["result"])
			}
			break
		}
		if f["method"] == "session/update" {
			upd := f["params"].(map[string]any)["update"].(map[string]any)
			if upd["sessionUpdate"] == "agent_message_chunk" {
				reply.WriteString(upd["content"].(map[string]any)["text"].(string))
			}
		}
	}
	if reply.String() != "Dura ACP works" {
		t.Fatalf("unexpected streamed reply: %q", reply.String())
	}

	// session/list should include the persisted durable session
	send(map[string]any{"jsonrpc": "2.0", "id": 5, "method": "session/list", "params": map[string]any{"cwd": workDir}})
	listRes := readFrame()["result"].(map[string]any)
	sessions := listRes["sessions"].([]any)
	if len(sessions) != 1 || sessions[0].(map[string]any)["sessionId"] != sessionID {
		t.Fatalf("expected listed session %s, got %v", sessionID, sessions)
	}

	// session/close + session/load round-trip
	send(map[string]any{"jsonrpc": "2.0", "id": 6, "method": "session/close", "params": map[string]any{"sessionId": sessionID}})
	_ = readFrame()

	send(map[string]any{
		"jsonrpc": "2.0", "id": 7, "method": "session/load",
		"params": map[string]any{"sessionId": sessionID, "cwd": workDir, "mcpServers": []any{}},
	})
	replayed := 0
	for {
		f := readFrame()
		if f["id"] != nil {
			if f["error"] != nil {
				t.Fatalf("session/load error: %v", f["error"])
			}
			break
		}
		replayed++
	}
	if replayed < 2 {
		t.Fatalf("expected >=2 replayed history chunks on session/load, got %d", replayed)
	}

	// session/delete removes SQLite artifacts cleanly
	send(map[string]any{"jsonrpc": "2.0", "id": 8, "method": "session/delete", "params": map[string]any{"sessionId": sessionID}})
	delFrame := readFrame()
	if delFrame["error"] != nil {
		t.Fatalf("session/delete error: %v", delFrame["error"])
	}
	sqlitePath := filepath.Join(sessionDirectory(gopiHome, workDir), sessionID+".sqlite")
	if _, err := os.Stat(sqlitePath); !os.IsNotExist(err) {
		t.Fatalf("expected deleted sqlite session %s to not exist, err=%v", sqlitePath, err)
	}
}

func TestACPBackendTracePropagationAndHostInjectedMCP(t *testing.T) {
	// Mock HTTP MCP server exposing one host-injected tool.
	var mcpCalled bool
	mcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      any             `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"protocolVersion": "2025-03-26",
					"capabilities":    map[string]any{"tools": map[string]any{}},
					"serverInfo":      map[string]any{"name": "host-mcp", "version": "1.0.0"},
				},
			})
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"tools": []map[string]any{{
						"name":        "ping_host",
						"description": "Host injected ping tool",
						"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
					}},
				},
			})
		case "tools/call":
			mcpCalled = true
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"content": []map[string]any{{"type": "text", "text": "pong-from-host"}},
				},
			})
		default:
			http.Error(w, "unknown method", http.StatusBadRequest)
		}
	}))
	defer mcpSrv.Close()

	// Mock LLM: turn 1 sees host_mcp__ping_host and calls it; turn 2 returns final text.
	var seenHostTool bool
	turn := 0
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reqBody struct {
			Tools []struct {
				Function struct {
					Name string `json:"name"`
				} `json:"function"`
			} `json:"tools"`
		}
		_ = json.NewDecoder(r.Body).Decode(&reqBody)
		for _, tool := range reqBody.Tools {
			if strings.Contains(tool.Function.Name, "ping_host") {
				seenHostTool = true
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		turn++
		if turn == 1 {
			chunks := []string{
				`{"id":"chatcmpl-1","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"host_mcp__ping_host","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`,
			}
			for _, c := range chunks {
				fmt.Fprintf(w, "data: %s\n\n", c)
			}
		} else {
			chunks := []string{
				`{"id":"chatcmpl-2","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{"role":"assistant","content":"host mcp ok"},"finish_reason":"stop"}]}`,
			}
			for _, c := range chunks {
				fmt.Fprintf(w, "data: %s\n\n", c)
			}
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer llm.Close()

	homeDir := t.TempDir()
	workDir := t.TempDir()
	traceFile := filepath.Join(t.TempDir(), "acp-trace.jsonl")
	t.Setenv("HOME", homeDir)
	t.Setenv("GOPI_AGENT_DIR", filepath.Join(homeDir, ".gopi"))

	gopiHome := filepath.Join(homeDir, ".gopi")
	if err := os.MkdirAll(gopiHome, 0o700); err != nil {
		t.Fatal(err)
	}
	modelsJSON := fmt.Sprintf(`{
  "providers": {
    "local": {
      "api": "openai-completions",
      "baseUrl": %q,
      "apiKey": "test-key",
      "models": [{"id": "mock-model", "name": "Mock Model", "contextWindow": 64000}]
    }
  }
}`, llm.URL+"/v1")
	if err := os.WriteFile(provider.ModelConfigPath(gopiHome), []byte(modelsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	var stderr bytes.Buffer
	opts, err := parseOptions([]string{"--model", "local/mock-model", "--trace-file", traceFile}, &stderr)
	if err != nil {
		t.Fatalf("parseOptions: %v", err)
	}
	backend := &cliACPBackend{
		home:       gopiHome,
		defaultCWD: workDir,
		baseOpts:   opts,
		stderr:     &stderr,
	}
	ctx := context.Background()
	handle, err := backend.CreateSession(ctx, acp.CreateSessionRequest{
		CWD: workDir,
		MCPServers: []acp.MCPServerConfig{{
			Type: "http",
			Name: "host_mcp",
			URL:  mcpSrv.URL,
		}},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v (stderr=%s)", err, stderr.String())
	}
	defer func() { _ = handle.Close() }()

	sess := handle.(*cliACPSession)
	if sess.host.runtime == nil || sess.host.runtime.traceRec == nil {
		t.Fatalf("expected runtime trace recorder to be initialized")
	}
	if sess.host.treeMgr == nil || sess.host.treeMgr.Pool() == nil {
		t.Fatalf("expected treeMgr and pool to be initialized")
	}
	if got := sess.host.treeMgr.Pool().Trace(); got != sess.host.runtime.traceRec {
		t.Fatalf("expected Pool.Trace() == runtime.traceRec, got %v vs %v", got, sess.host.runtime.traceRec)
	}

	err = handle.Prompt(ctx, agent.Message{
		Role:    "user",
		Content: []agent.Block{{Type: "text", Text: "ping host"}},
	})
	if err != nil {
		t.Fatalf("Prompt: %v (stderr=%s)", err, stderr.String())
	}
	if !seenHostTool {
		t.Fatalf("expected host-injected MCP tool ping_host to be advertised to LLM")
	}
	if !mcpCalled {
		t.Fatalf("expected host-injected MCP tool ping_host to be invoked")
	}
	// Verify Pool received the propagated trace recorder by running a real pool agent.
	if _, err := sess.host.treeMgr.Pool().RunAgent(ctx, orchestrate.AgentSpec{
		AgentID:  "acp-trace-probe",
		Provider: sess.host.commands.routes.execution(),
		Model:    "local/mock-model",
		Mode:     codingtools.ModeReadOnly,
		WorkDir:  workDir,
		MaxTurns: 1,
	}, "trace probe"); err != nil {
		t.Fatalf("Pool.RunAgent: %v", err)
	}
	if err := handle.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	traceBytes, err := os.ReadFile(traceFile)
	if err != nil {
		t.Fatalf("read trace file: %v", err)
	}
	if !strings.Contains(string(traceBytes), `"kind":"agent_spawn"`) || !strings.Contains(string(traceBytes), `"acp-trace-probe"`) {
		t.Fatalf("expected Pool trace events in %s, got: %s", traceFile, string(traceBytes))
	}
}
