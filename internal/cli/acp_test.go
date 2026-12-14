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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/provider"
)

func TestIsACPExecutableName(t *testing.T) {
	cases := map[string]bool{
		"dura-acp":                    true,
		"/usr/local/bin/dura-acp":     true,
		"/opt/bin/DURA-ACP.EXE":       true,
		"dura":                        false,
		"/Users/test/.local/bin/dura": false,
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

	root := shortCLITempDir(t)
	homeDir := filepath.Join(root, "home")
	dataDir := filepath.Join(root, "data")
	workDir := filepath.Join(root, "work")
	for _, dir := range []string{homeDir, workDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("HOME", root)
	t.Setenv("DURA_HOME", homeDir)
	t.Setenv("DURA_DATA_DIR", dataDir)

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
	if err := os.WriteFile(provider.ModelConfigPath(homeDir), []byte(modelsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:      dataDir,
		HomeDir:      homeDir,
		DefaultCWD:   workDir,
		Model:        "local/mock-model",
		API:          "openai-completions",
		BaseURL:      llm.URL + "/v1",
		APIKey:       "test-key",
		TickInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer d.Close()

	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer

	done := make(chan error, 1)
	go func() {
		err := RunExecutable(ctx, "dura-acp", []string{"--data-dir", dataDir}, inR, outW, &stderr)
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
	send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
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

	// Verify session/new exposes all 3 standard modes in both modes and configOptions.
	modesState := newRes["modes"].(map[string]any)
	var availModes []string
	for _, raw := range modesState["availableModes"].([]any) {
		availModes = append(availModes, raw.(map[string]any)["id"].(string))
	}
	for _, want := range []string{"workspace-write", "read-only", "danger-full-access"} {
		if !slices.Contains(availModes, want) {
			t.Fatalf("session/new availableModes missing %q: %v", want, availModes)
		}
	}

	// session/set_config_option mode -> read-only
	send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/set_config_option",
		"params": map[string]any{"sessionId": sessionID, "configId": "mode", "value": "read-only"},
	})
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

	// Close session, then simulate an external process holding the SQLite owner lock:
	// session/delete MUST refuse while the lock is held.
	send(map[string]any{"jsonrpc": "2.0", "id": 8, "method": "session/close", "params": map[string]any{"sessionId": sessionID}})
	for {
		f := readFrame()
		if f["id"] != nil {
			if f["error"] != nil {
				t.Fatalf("session/close error: %v", f["error"])
			}
			break
		}
	}

	sqlitePath := filepath.Join(sessionDirectory(homeDir, workDir), sessionID+".sqlite")
	if _, err := os.Stat(sqlitePath); err != nil {
		t.Fatalf("expected session sqlite at unified bucket %s: %v", sqlitePath, err)
	}
	externalOwner, err := durable.AcquireOwnership(sqlitePath)
	if err != nil {
		t.Fatalf("external AcquireOwnership: %v", err)
	}
	send(map[string]any{"jsonrpc": "2.0", "id": 9, "method": "session/delete", "params": map[string]any{"sessionId": sessionID}})
	lockedDelFrame := readFrame()
	if lockedDelFrame["error"] == nil {
		_ = externalOwner.Close()
		t.Fatalf("expected session/delete to fail while external owner lock is held, got %+v", lockedDelFrame)
	}
	if _, err := os.Stat(sqlitePath); err != nil {
		_ = externalOwner.Close()
		t.Fatalf("session file should still exist after refused delete: %v", err)
	}
	if err := externalOwner.Close(); err != nil {
		t.Fatalf("close external owner: %v", err)
	}

	// Once lock is released, session/delete removes SQLite artifacts cleanly.
	send(map[string]any{"jsonrpc": "2.0", "id": 10, "method": "session/delete", "params": map[string]any{"sessionId": sessionID}})
	delFrame := readFrame()
	if delFrame["error"] != nil {
		t.Fatalf("session/delete error: %v", delFrame["error"])
	}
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

	// Mock LLM:
	// - Parent turn 1: sees host_mcp__ping_host and calls it.
	// - Parent turn 2: calls spawn_subagent to exercise TreeManager trace propagation.
	// - Child turn (identified by prompt containing "trace probe"): returns text.
	// - Parent turn 3: returns final text.
	var seenHostTool bool
	parentTurn := 0
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reqBody struct {
			Messages []struct {
				Role    string `json:"role"`
				Content any    `json:"content"`
			} `json:"messages"`
			Tools []struct {
				Function struct {
					Name string `json:"name"`
				} `json:"function"`
			} `json:"tools"`
		}
		_ = json.NewDecoder(r.Body).Decode(&reqBody)
		isChild := false
		for _, m := range reqBody.Messages {
			if m.Role == "user" && strings.Contains(fmt.Sprint(m.Content), "trace probe") {
				isChild = true
			}
		}
		for _, tool := range reqBody.Tools {
			if strings.Contains(tool.Function.Name, "ping_host") {
				seenHostTool = true
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		if isChild {
			fmt.Fprint(w, `data: {"id":"chatcmpl-child","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{"role":"assistant","content":"child ok"},"finish_reason":"stop"}]}`+"\n\n")
			fmt.Fprint(w, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			return
		}
		parentTurn++
		switch parentTurn {
		case 1:
			fmt.Fprint(w, `data: {"id":"chatcmpl-1","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"host_mcp__ping_host","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`+"\n\n")
		case 2:
			fmt.Fprint(w, `data: {"id":"chatcmpl-2","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_2","type":"function","function":{"name":"spawn_subagent","arguments":"{\"role\":\"explorer\",\"prompt\":\"trace probe\"}"}}]},"finish_reason":"tool_calls"}]}`+"\n\n")
		default:
			fmt.Fprint(w, `data: {"id":"chatcmpl-3","object":"chat.completion.chunk","model":"mock-model","choices":[{"index":0,"delta":{"role":"assistant","content":"host mcp ok"},"finish_reason":"stop"}]}`+"\n\n")
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer llm.Close()

	root := shortCLITempDir(t)
	homeDir := filepath.Join(root, "home")
	dataDir := filepath.Join(root, "data")
	workDir := filepath.Join(root, "work")
	traceFile := filepath.Join(root, "acp-trace.jsonl")
	for _, dir := range []string{homeDir, workDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("HOME", root)
	t.Setenv("DURA_HOME", homeDir)
	t.Setenv("DURA_DATA_DIR", dataDir)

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
	if err := os.WriteFile(provider.ModelConfigPath(homeDir), []byte(modelsJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	settingsJSON, err := json.Marshal(map[string]any{
		"sandboxMode": "danger-full-access",
		"traceFile":   traceFile,
		"agents":      map[string]any{"enabled": true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(homeDir, "settings.json"), settingsJSON, 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:      dataDir,
		HomeDir:      homeDir,
		DefaultCWD:   workDir,
		Model:        "local/mock-model",
		API:          "openai-completions",
		BaseURL:      llm.URL + "/v1",
		APIKey:       "test-key",
		TickInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer d.Close()

	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	done := make(chan error, 1)
	go func() {
		err := RunExecutable(ctx, "dura-acp", []string{"--data-dir", dataDir}, inR, outW, &stderr)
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

	sc := bufio.NewScanner(outR)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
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
		if !sc.Scan() {
			t.Fatalf("EOF reading stdout (err=%v, stderr=%s)", sc.Err(), stderr.String())
		}
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("non-JSON stdout %q: %v", sc.Text(), err)
		}
		return m
	}

	send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	_ = readFrame()

	send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/new",
		"params": map[string]any{
			"cwd": workDir,
			"mcpServers": []map[string]any{{
				"type": "http",
				"name": "host_mcp",
				"url":  mcpSrv.URL,
			}},
		},
	})
	newFrame := readFrame()
	if newFrame["error"] != nil {
		t.Fatalf("session/new error: %v (stderr=%s)", newFrame["error"], stderr.String())
	}
	sessionID := newFrame["result"].(map[string]any)["sessionId"].(string)

	send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "ping host and spawn child"}},
		},
	})
	permRequests := 0
	for {
		f := readFrame()
		if f["method"] == "session/request_permission" && f["id"] != nil {
			permRequests++
			send(map[string]any{
				"jsonrpc": "2.0",
				"id":      f["id"],
				"result": map[string]any{
					"outcome": map[string]any{
						"outcome":  "selected",
						"optionId": "allow_once",
					},
				},
			})
			continue
		}
		if f["id"] != nil {
			if f["error"] != nil {
				t.Fatalf("prompt error: %v (stderr=%s)", f["error"], stderr.String())
			}
			break
		}
	}
	if permRequests != 1 {
		t.Fatalf("expected 1 permission request for non-read-only host MCP tool (and 0 for spawn_subagent in external mode), got %d", permRequests)
	}
	if !seenHostTool {
		t.Fatalf("expected host-injected MCP tool ping_host to be advertised to LLM")
	}
	if !mcpCalled {
		t.Fatalf("expected host-injected MCP tool ping_host to be invoked")
	}

	send(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{"sessionId": sessionID}})
	_ = readFrame()

	traceBytes, err := os.ReadFile(traceFile)
	if err != nil {
		t.Fatalf("read trace file: %v", err)
	}
	if !strings.Contains(string(traceBytes), `"kind":"subagent_spawn"`) {
		t.Fatalf("expected TreeManager subagent_spawn trace event in %s, got: %s", traceFile, string(traceBytes))
	}
}
