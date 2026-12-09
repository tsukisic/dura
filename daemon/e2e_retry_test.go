package daemon_test

import (
	"bufio"
	"context"
	"encoding/json"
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
	_ = c.conn.Close()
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

// E2E-3A: Transient 429 on ACP path -> backoff -> restart daemon mid-backoff ->
// RetryFailedTurn sends real 2nd HTTP request -> succeeds with original failed
// turn preserved and strictly 1 user turn!
func TestE2E3_Transient429RetryAcrossRestart_ACPPath(t *testing.T) {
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
		if n == 1 {
			return http.StatusTooManyRequests, "rate limit exceeded"
		}
		return http.StatusOK, "acp-retry-succeeded"
	})

	cfg := daemon.Config{
		DataDir:            dataDir,
		MemoryDir:          memDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		DefaultSandboxMode: "danger-full-access",
		API:                "openai-completions",
		BaseURL:            srv.URL + "/v1",
		APIKey:             "test-key",
		Model:              "fake-model",
		DisableMemoryLoops: true,
		RetryBaseDelay:     350 * time.Millisecond, // long enough to restart mid-backoff
		TickInterval:       25 * time.Millisecond,
	}

	// 1. Start daemon #1, send ACP session/prompt -> hits HTTP 429 -> enters backoff.
	d1, err := daemon.Start(ctx, cfg)
	if err != nil {
		t.Fatalf("daemon.Start #1: %v", err)
	}
	client := dialACPClient(t, d1.ACPSocketPath())
	_ = client.call("initialize", map[string]any{"protocolVersion": 1})
	newRes := client.call("session/new", map[string]any{"cwd": workDir})
	if newRes["error"] != nil {
		t.Fatalf("session/new error: %v", newRes["error"])
	}
	sessionID := newRes["result"].(map[string]any)["sessionId"].(string)

	promptRes := client.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "hello transient 429"}},
	})
	if promptRes["error"] == nil {
		t.Fatalf("expected 429 error on first ACP prompt attempt, got %+v", promptRes)
	}
	client.close()

	// Verify run entered backoff before restart.
	runBefore, ok, err := d1.Store().GetSupervisedRun(ctx, sessionID)
	if err != nil || !ok || runBefore.State != daemon.RunStateBackoff || runBefore.AttemptCount != 1 {
		t.Fatalf("expected backoff after 429, got ok=%v run=%+v err=%v", ok, runBefore, err)
	}
	if attempts.Load() != 1 {
		t.Fatalf("expected strictly 1 HTTP call before restart, got %d", attempts.Load())
	}

	// 2. Restart daemon #1 -> daemon #2 DURING backoff!
	if err := d1.Close(); err != nil {
		t.Fatalf("d1.Close: %v", err)
	}
	d2, err := daemon.Start(ctx, cfg)
	if err != nil {
		t.Fatalf("daemon.Start #2: %v", err)
	}
	defer d2.Close()

	// 3. Wait for backoff deadline -> Supervisor runs RetryFailedTurn -> real 2nd HTTP request succeeds!
	waitForCondition(t, 5*time.Second, "ACP run completed after backoff restart", func() bool {
		r, ok, _ := d2.Store().GetSupervisedRun(ctx, sessionID)
		return ok && r.State == daemon.RunStateCompleted
	})

	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected strictly 2 HTTP calls (1 failed 429 + 1 retry), got %d", got)
	}
	// Verify original failed turn preserved, retry attempt completed, and strictly 1 user message in transcript.
	snap, err := durablesession.InspectSnapshot(ctx, runBefore.SessionDB)
	if err != nil {
		t.Fatalf("InspectSnapshot: %v", err)
	}
	if snap.Turns[runBefore.BaseTurnKey].Status != "failed" {
		t.Fatalf("original failed turn not preserved: %+v", snap.Turns)
	}
	retryKey := runBefore.BaseTurnKey + ":retry:1"
	if snap.Turns[retryKey].Status != "completed" {
		t.Fatalf("retry turn %s not completed: %+v", retryKey, snap.Turns)
	}
	entries, err := durablesession.ReadTranscript(ctx, runBefore.SessionDB)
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
		t.Fatalf("expected strictly 1 user message in transcript, got %d", userMsgs)
	}
}

// E2E-3B: Transient 503 on scheduled queue path -> backoff -> restart daemon mid-backoff ->
// event_queue NOT prematurely settled -> RetryFailedTurn sends real 2nd HTTP request ->
// succeeds and settles event_queue ONCE!
func TestE2E3_Transient503RetryAcrossRestart_QueuePath(t *testing.T) {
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
		RetryBaseDelay:     400 * time.Millisecond,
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
	// Wait until event is running AND supervised_run entered backoff (after 503).
	var sessionID string
	waitForCondition(t, 5*time.Second, "queue event running and run in backoff", func() bool {
		ev, ok, _ := d1.Store().GetQueueEvent(ctx, eventID)
		if !ok || ev.Status != daemon.QueueStatusRunning || ev.SessionID == "" {
			return false
		}
		sessionID = ev.SessionID
		r, rok, _ := d1.Store().GetSupervisedRun(ctx, sessionID)
		return rok && r.State == daemon.RunStateBackoff
	})

	// Restart daemon DURING backoff!
	if err := d1.Close(); err != nil {
		t.Fatalf("d1.Close: %v", err)
	}
	d2, err := daemon.Start(ctx, cfg)
	if err != nil {
		t.Fatalf("daemon.Start #2: %v", err)
	}
	defer d2.Close()

	// Wait for Supervisor RetryFailedTurn to succeed and Scheduler State ④ to settle queue event!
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
		RetryBaseDelay:     50 * time.Millisecond,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer d.Close()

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
