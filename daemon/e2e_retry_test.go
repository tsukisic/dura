package daemon_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durablesession"
)

// newFakeOpenAIHTTPServer creates a real local HTTP SSE OpenAI-completions
// server whose handler returns status codes (e.g., 429, 503, 401, 200) per attempt.
func newFakeOpenAIHTTPServer(t *testing.T, fn func(attempt int32) (status int, text string)) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		status, text := fn(n)
		if status != http.StatusOK {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			fmt.Fprintf(w, `{"error":{"message":%q,"type":"api_error"}}`, text)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		chunk := fmt.Sprintf(`{"id":"chatcmpl-%d","object":"chat.completion.chunk","model":"fake-model","choices":[{"index":0,"delta":{"role":"assistant","content":%q},"finish_reason":"stop"}]}`, n, text)
		fmt.Fprintf(w, "data: %s\n\n", chunk)
		fmt.Fprint(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &attempts
}

type acpRPCClient struct {
	t       *testing.T
	conn    net.Conn
	scanner *bufio.Scanner
	nextID  int
}

func dialACPClient(t *testing.T, sockPath string) *acpRPCClient {
	t.Helper()
	conn, err := net.DialTimeout("unix", sockPath, 3*time.Second)
	if err != nil {
		t.Fatalf("dial acp.sock %s: %v", sockPath, err)
	}
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	return &acpRPCClient{t: t, conn: conn, scanner: sc}
}

func (c *acpRPCClient) close() {
	if c.conn != nil {
		if err := c.conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			c.t.Error(err)
		}
		c.conn = nil
	}
}

func (c *acpRPCClient) sendRaw(payload map[string]any) {
	c.t.Helper()
	b, err := json.Marshal(payload)
	if err != nil {
		c.t.Fatalf("marshal RPC: %v", err)
	}
	b = append(b, '\n')
	if _, err := c.conn.Write(b); err != nil {
		c.t.Fatalf("write RPC: %v", err)
	}
}

func (c *acpRPCClient) call(method string, params any) map[string]any {
	c.t.Helper()
	c.nextID++
	id := c.nextID
	c.sendRaw(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	for {
		if !c.scanner.Scan() {
			c.t.Fatalf("EOF waiting for response id=%d method=%s (err=%v)", id, method, c.scanner.Err())
		}
		var frame map[string]any
		if err := json.Unmarshal(c.scanner.Bytes(), &frame); err != nil {
			c.t.Fatalf("unmarshal frame: %v", err)
		}
		if rawID, ok := frame["id"]; ok && rawID != nil {
			if fID, ok := rawID.(float64); ok && int(fID) == id {
				return frame
			}
		}
	}
}

func (c *acpRPCClient) notify(method string, params any) {
	c.t.Helper()
	c.sendRaw(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
}

func TestE2E3_Transient429RetriesInlineOnACP(t *testing.T) {
	ctx := t.Context()
	t.Setenv("HOME", t.TempDir())
	root := shortTempDir(t)
	srv, attempts := newFakeOpenAIHTTPServer(t, func(attempt int32) (int, string) {
		if attempt == 1 {
			return http.StatusTooManyRequests, "rate limit exceeded"
		}
		return http.StatusOK, "acp-retry-succeeded"
	})
	daemonInstance, err := daemon.Start(ctx, daemon.Config{
		DataDir: filepath.Join(root, "data"), MemoryDir: filepath.Join(root, "mem"),
		HomeDir: filepath.Join(root, "home"), DefaultCWD: root,
		DefaultSandboxMode: "danger-full-access",
		API:                "openai-completions", BaseURL: srv.URL + "/v1", APIKey: "test-key", Model: "fake-model",
		DisableMemoryLoops: true, TickInterval: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := daemonInstance.Close(); err != nil {
			t.Error(err)
		}
	})
	client := dialACPClient(t, daemonInstance.ACPSocketPath())
	defer client.close()
	newSession := client.call("session/new", map[string]any{"cwd": root})
	if newSession["error"] != nil {
		t.Fatal(newSession)
	}
	sessionID := newSession["result"].(map[string]any)["sessionId"].(string)
	result := client.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []map[string]string{{"type": "text", "text": "retry this turn"}},
	})
	if result["error"] != nil || result["result"].(map[string]any)["stopReason"] != "end_turn" || attempts.Load() != 2 {
		t.Fatalf("prompt response = %v, HTTP calls = %d", result, attempts.Load())
	}
	run, ok, err := daemonInstance.Store().GetSupervisedRun(ctx, sessionID)
	if err != nil || !ok || run.State != daemon.RunStateCompleted {
		t.Fatalf("supervised run = %+v, %v", run, err)
	}
	snapshot, err := durablesession.InspectSnapshot(ctx, run.SessionDB)
	if err != nil || len(snapshot.Turns) != 1 || snapshot.Turns[run.BaseTurnKey].Status != "completed" {
		t.Fatalf("turns = %+v, %v", snapshot.Turns, err)
	}
}

func TestE2E3_Transient503RetryAcrossRestart_QueuePath(t *testing.T) {
	ctx := t.Context()
	t.Setenv("HOME", t.TempDir())
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")
	homeDir := filepath.Join(root, "home")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	srv, attempts := newFakeOpenAIHTTPServer(t, func(n int32) (int, string) {
		if n == 1 {
			return http.StatusServiceUnavailable, "upstream 503 unavailable"
		}
		return http.StatusOK, "queue-retry-succeeded"
	})

	cfg := daemon.Config{
		DataDir:            dataDir,
		MemoryDir:          memDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		API:                "openai-completions",
		BaseURL:            srv.URL + "/v1",
		APIKey:             "test-key",
		Model:              "fake-model",
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	}

	d1, err := daemon.Start(ctx, cfg)
	if err != nil {
		t.Fatalf("daemon.Start #1: %v", err)
	}
	// Schedule a due job (next_run_at in the past).
	dueAt := time.Now().UTC().Add(-time.Second).Format(time.RFC3339Nano)
	if _, err := d1.Store().AddScheduledJob(ctx, daemon.ScheduledJob{
		ID:        "job-503",
		Name:      "503 retry test",
		Schedule:  "@every 1h",
		CWD:       workDir,
		Prompt:    "run scheduled 503 test",
		ExecMode:  "danger-full-access",
		Enabled:   true,
		NextRunAt: dueAt,
	}); err != nil {
		t.Fatal(err)
	}

	eventID := "job:job-503:" + dueAt
	waitForCondition(t, 5*time.Second, "queue generation checkpointed in retry", func() bool {
		ev, ok, err := d1.Store().GetQueueEvent(ctx, eventID)
		if err != nil {
			t.Fatal(err)
		}
		if !ok || ev.Status != daemon.QueueStatusRunning || ev.SessionDB == "" {
			return false
		}
		snapshot, err := durablesession.InspectSnapshot(ctx, ev.SessionDB)
		return err == nil && snapshot.ActivePhase == "retry"
	})

	// Restart daemon DURING backoff!
	if err := d1.Close(); err != nil {
		t.Fatalf("d1.Close: %v", err)
	}
	d2, err := daemon.Start(ctx, cfg)
	if err != nil {
		t.Fatalf("daemon.Start #2: %v", err)
	}
	defer func() {
		if err := d2.Close(); err != nil {
			t.Error(err)
		}
	}()

	waitForCondition(t, 6*time.Second, "queue event completed after restart backoff", func() bool {
		ev, ok, _ := d2.Store().GetQueueEvent(ctx, eventID)
		return ok && ev.Status == daemon.QueueStatusCompleted && ev.SettledAt != ""
	})

	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected strictly 2 HTTP calls for 503 queue retry, got %d", got)
	}
	ev, _, _ := d2.Store().GetQueueEvent(ctx, eventID)
	entries, err := durablesession.ReadTranscript(ctx, ev.SessionDB)
	if err != nil {
		t.Fatal(err)
	}
	userMsgs := 0
	for _, e := range entries {
		if e.Message != nil && e.Message.Role == "user" {
			userMsgs++
		}
	}
	if userMsgs != 1 {
		t.Fatalf("expected strictly 1 user turn in queue session, got %d", userMsgs)
	}
}

// E2E-3C: Permanent 401 -> immediate needs_attention on supervised_runs (zero retries!).
func TestE2E3_Permanent401ImmediateNeedsAttention(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")
	homeDir := filepath.Join(root, "home")
	workDir := filepath.Join(root, "work")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	srv, attempts := newFakeOpenAIHTTPServer(t, func(n int32) (int, string) {
		return http.StatusUnauthorized, "invalid api key"
	})

	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            dataDir,
		MemoryDir:          memDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		API:                "openai-completions",
		BaseURL:            srv.URL + "/v1",
		APIKey:             "bad-key",
		Model:              "fake-model",
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()

	if _, err := d.Store().EnqueueEvent(ctx, daemon.QueueEvent{
		ID:       "ev-401",
		CWD:      workDir,
		Prompt:   "trigger 401",
		ExecMode: "danger-full-access",
	}); err != nil {
		t.Fatal(err)
	}

	waitForCondition(t, 5*time.Second, "ev-401 settled as needs_attention", func() bool {
		ev, ok, _ := d.Store().GetQueueEvent(ctx, "ev-401")
		return ok && ev.Status == daemon.QueueStatusNeedsAttention
	})

	if got := attempts.Load(); got != 1 {
		t.Fatalf("expected strictly 1 HTTP call (no retry on 401), got %d", got)
	}
	ev, ok, err := d.Store().GetQueueEvent(ctx, "ev-401")
	if err != nil || !ok {
		t.Fatalf("GetQueueEvent(ev-401): ok=%v err=%v", ok, err)
	}
	run, ok, err := d.Store().GetSupervisedRun(ctx, ev.SessionID)
	if err != nil || !ok || run.State != daemon.RunStateNeedsAttention || run.Reason != "auth_or_config_error" || run.IncidentSeq != 1 {
		t.Fatalf("expected needs_attention incident_seq=1 for 401, got ok=%v run=%+v err=%v", ok, run, err)
	}
}
