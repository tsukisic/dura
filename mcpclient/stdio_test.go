package mcpclient

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// TestHelperStdioMCPProcess is invoked as a subprocess by stdio transport tests.
func TestHelperStdioMCPProcess(t *testing.T) {
	t.Parallel()
	mode := os.Getenv("DURA_TEST_STDIO_MCP")
	if mode == "" {
		return
	}
	if mode == "stubborn" {
		// Ignore SIGTERM and stdin EOF so Close() must escalate to SIGKILL.
		signal.Ignore(syscall.SIGTERM)
	}

	// Emit non-JSON startup noise on stdout to verify client skips noise cleanly.
	fmt.Fprintln(os.Stdout, "mock-stdio-mcp: booting...")

	var writeMu sync.Mutex
	sendLine := func(v any) {
		data, _ := json.Marshal(v)
		writeMu.Lock()
		_, _ = os.Stdout.Write(append(data, '\n'))
		writeMu.Unlock()
	}

	reader := bufio.NewReader(os.Stdin)
	for {
		line, err := reader.ReadBytes('\n')
		trimmed := strings.TrimSpace(string(line))
		if trimmed != "" {
			var req struct {
				JSONRPC string          `json:"jsonrpc"`
				ID      json.RawMessage `json:"id"`
				Method  string          `json:"method"`
				Params  json.RawMessage `json:"params"`
			}
			if json.Unmarshal([]byte(trimmed), &req) == nil && len(req.ID) > 0 && string(req.ID) != "null" {
				switch req.Method {
				case "initialize":
					// Also emit a notification before the response.
					sendLine(map[string]any{"jsonrpc": "2.0", "method": "notifications/message", "params": map[string]any{"data": "hello"}})
					sendLine(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"protocolVersion": "2024-11-05",
							"instructions":    "Always check memory_context first.",
							"serverInfo":      map[string]string{"name": "mock-stdio", "version": "2.0"},
						},
					})
				case "tools/list":
					sendLine(map[string]any{
						"jsonrpc": "2.0",
						"id":      req.ID,
						"result": map[string]any{
							"tools": []map[string]any{
								{"name": "echo", "description": "echo input", "inputSchema": map[string]any{"type": "object"}},
								{"name": "slow", "description": "sleeps", "inputSchema": map[string]any{"type": "object"}},
								{"name": "huge", "description": "oversized", "inputSchema": map[string]any{"type": "object"}},
								{"name": "crash", "description": "exits abruptly", "inputSchema": map[string]any{"type": "object"}},
							},
						},
					})
				case "tools/call":
					var p struct {
						Name      string          `json:"name"`
						Arguments json.RawMessage `json:"arguments"`
					}
					_ = json.Unmarshal(req.Params, &p)
					switch p.Name {
					case "echo":
						var args struct {
							Msg     string `json:"msg"`
							DelayMS int    `json:"delayMs"`
						}
						_ = json.Unmarshal(p.Arguments, &args)
						go func(id json.RawMessage, msg string, delay int) {
							if delay > 0 {
								time.Sleep(time.Duration(delay) * time.Millisecond)
							}
							sendLine(map[string]any{
								"jsonrpc": "2.0",
								"id":      id,
								"result": map[string]any{
									"content": []map[string]string{{"type": "text", "text": msg + "|env=" + os.Getenv("TEST_STDIO_ENV") + "|leaked=" + os.Getenv("FAKE_API_KEY")}},
								},
							})
						}(req.ID, args.Msg, args.DelayMS)
					case "slow":
						// Deliberately never replies so caller context timeout triggers.
					case "huge":
						big := strings.Repeat("x", 8192)
						sendLine(map[string]any{
							"jsonrpc": "2.0",
							"id":      req.ID,
							"result": map[string]any{
								"content": []map[string]string{{"type": "text", "text": big}},
							},
						})
					case "crash":
						fmt.Fprintln(os.Stderr, "fatal boom: database locked secret=top-secret-env-val")
						os.Exit(42)
					default:
						sendLine(map[string]any{
							"jsonrpc": "2.0",
							"id":      req.ID,
							"error":   map[string]any{"code": -32601, "message": "unknown tool"},
						})
					}
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if mode == "stubborn" {
					// Stay alive even after stdin EOF until SIGKILL.
					time.Sleep(10 * time.Second)
				}
				os.Exit(0)
			}
			os.Exit(1)
		}
	}
}

func helperStdioConfig(t *testing.T, mode string) Config {
	t.Helper()
	return Config{
		ServerName:        "mockstdio",
		Transport:         "stdio",
		Command:           os.Args[0],
		Args:              []string{"-test.run=^TestHelperStdioMCPProcess$"},
		Env:               map[string]string{"DURA_TEST_STDIO_MCP": mode, "TEST_STDIO_ENV": "custom-ok", "MOCK_SECRET_TOKEN": "top-secret-env-val"},
		Trusted:           true,
		ReadOnlyAllowlist: map[string]string{"echo": ""},
	}
}

func assertProcessGone(t *testing.T, pid int) {
	t.Helper()
	if pid <= 0 {
		t.Fatalf("expected positive child PID, got %d", pid)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("child process pid=%d is still alive after Close()", pid)
}

func TestStdioFullLifecycleConcurrencyTimeoutAndClose(t *testing.T) {
	// Ensure sensitive host env is NOT leaked to stdio subprocess unless explicitly passed.
	t.Setenv("FAKE_API_KEY", "host-secret-must-not-leak")

	c, err := New(helperStdioConfig(t, "normal"))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close(context.Background())

	if err := c.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if c.ProtocolVersion() != "2024-11-05" {
		t.Fatalf("ProtocolVersion = %q, want 2024-11-05", c.ProtocolVersion())
	}
	if c.Instructions() != "Always check memory_context first." {
		t.Fatalf("Instructions = %q", c.Instructions())
	}
	if c.ServerInfo() != "mock-stdio@2.0" {
		t.Fatalf("ServerInfo = %q", c.ServerInfo())
	}
	if c.LastResponseMode() != "stdio" {
		t.Fatalf("LastResponseMode = %q, want stdio", c.LastResponseMode())
	}

	tools, err := c.Tools(context.Background())
	if err != nil {
		t.Fatalf("Tools: %v", err)
	}
	if len(tools) != 4 {
		t.Fatalf("expected 4 tools, got %d", len(tools))
	}
	var echoTool, slowTool any
	for _, tl := range tools {
		if tl.Spec().Name == "mockstdio__echo" {
			echoTool = tl
		}
		if tl.Spec().Name == "mockstdio__slow" {
			slowTool = tl
		}
	}
	if echoTool == nil || slowTool == nil {
		t.Fatalf("missing prefixed tools: %+v", tools)
	}
	rtInfo := echoTool.(RemoteToolInfo)
	if rtInfo.RemoteName() != "echo" || rtInfo.ServerName() != "mockstdio" {
		t.Fatalf("RemoteToolInfo = (%q, %q)", rtInfo.RemoteName(), rtInfo.ServerName())
	}
	if !echoTool.(ReadOnlyTool).IsReadOnly() {
		t.Fatal("allowlisted echo tool must be ReadOnly")
	}
	if slowTool.(ReadOnlyTool).IsReadOnly() {
		t.Fatal("non-allowlisted slow tool must not be ReadOnly")
	}

	// Out-of-order concurrent calls route accurately by JSON-RPC id.
	var wg sync.WaitGroup
	resA := make(chan string, 1)
	resB := make(chan string, 1)
	wg.Add(2)
	go func() {
		defer wg.Done()
		blocks, err := c.CallTool(context.Background(), "echo", json.RawMessage(`{"msg":"slow-first","delayMs":80}`))
		if err != nil {
			t.Errorf("call A: %v", err)
			return
		}
		resA <- blocks[0].Text
	}()
	go func() {
		defer wg.Done()
		blocks, err := c.CallTool(context.Background(), "echo", json.RawMessage(`{"msg":"fast-second","delayMs":5}`))
		if err != nil {
			t.Errorf("call B: %v", err)
			return
		}
		resB <- blocks[0].Text
	}()
	wg.Wait()
	if got := <-resA; got != "slow-first|env=custom-ok|leaked=" {
		t.Fatalf("call A = %q", got)
	}
	if got := <-resB; got != "fast-second|env=custom-ok|leaked=" {
		t.Fatalf("call B = %q", got)
	}

	// Context timeout removes pending waiter cleanly without leaking.
	timeoutCtx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	_, err = c.CallTool(timeoutCtx, "slow", json.RawMessage(`{}`))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
	st := c.tr.(*stdioTransport)
	st.mu.Lock()
	pendingCount := len(st.pending)
	st.mu.Unlock()
	if pendingCount != 0 {
		t.Fatalf("pending map leaked %d waiter(s) after ctx timeout", pendingCount)
	}

	pid := st.processPID()
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Idempotent second Close.
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	assertProcessGone(t, pid)
}

func TestStdioOversizedLineCrashWakesAllWaitersAndStubbornKill(t *testing.T) {
	t.Parallel()
	t.Run("oversized response line returns size limit error", func(t *testing.T) {
		cfg := helperStdioConfig(t, "normal")
		cfg.MaxResponseBytes = 1024
		c, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(context.Background())
		if err := c.Initialize(context.Background()); err != nil {
			t.Fatal(err)
		}
		_, err = c.CallTool(context.Background(), "huge", json.RawMessage(`{}`))
		if err == nil || !strings.Contains(err.Error(), "exceeded size limit") {
			t.Fatalf("expected size limit error, got %v", err)
		}
		// Stream stays synchronized for subsequent valid requests.
		blocks, err := c.CallTool(context.Background(), "echo", json.RawMessage(`{"msg":"still-alive"}`))
		if err != nil || len(blocks) == 0 || !strings.HasPrefix(blocks[0].Text, "still-alive|") {
			t.Fatalf("expected recovery after oversized line, blocks=%+v err=%v", blocks, err)
		}
	})

	t.Run("child crash wakes all pending waiters with redacted stderr tail", func(t *testing.T) {
		c, err := New(helperStdioConfig(t, "normal"))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(context.Background())
		if err := c.Initialize(context.Background()); err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		waiterErrs := make([]error, 3)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, waiterErrs[idx] = c.CallTool(context.Background(), "slow", json.RawMessage(`{}`))
			}(i)
		}
		// Give the two slow requests a moment to register in pending map.
		time.Sleep(40 * time.Millisecond)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, waiterErrs[2] = c.CallTool(context.Background(), "crash", json.RawMessage(`{}`))
		}()
		wg.Wait()

		for i, werr := range waiterErrs {
			if werr == nil {
				t.Fatalf("waiter %d did not fail on child crash", i)
			}
			if !strings.Contains(werr.Error(), "fatal boom: database locked") {
				t.Fatalf("waiter %d missing stderr tail: %v", i, werr)
			}
			if strings.Contains(werr.Error(), "top-secret-env-val") {
				t.Fatalf("waiter %d leaked secret env value in stderr error: %v", i, werr)
			}
		}
	})

	t.Run("stubborn process ignoring stdin EOF and SIGTERM is killed and reaped", func(t *testing.T) {
		c, err := New(helperStdioConfig(t, "stubborn"))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Initialize(context.Background()); err != nil {
			t.Fatal(err)
		}
		pid := c.tr.(*stdioTransport).processPID()
		if err := c.Close(context.Background()); err != nil {
			t.Fatalf("Close stubborn: %v", err)
		}
		assertProcessGone(t, pid)
	})
}
