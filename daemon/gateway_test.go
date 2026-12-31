package daemon_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk/durabletool"
)

func isolateGatewayTestEnv(t *testing.T) (dataDir, homeDir, workDir string) {
	t.Helper()
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	t.Setenv("DURA_DATA_DIR", "")
	t.Setenv("DURA_HOME", "")

	sockRoot := shortTempDir(t)
	dataDir = filepath.Join(sockRoot, "data")
	homeDir = filepath.Join(fakeHome, ".dura")
	workDir = filepath.Join(fakeHome, "work")
	for _, dir := range []string{dataDir, homeDir, workDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	return dataDir, homeDir, workDir
}

func startGatewayTestDaemon(t *testing.T, cfg daemon.Config) (*daemon.Daemon, string) {
	t.Helper()
	dataDir, homeDir, workDir := isolateGatewayTestEnv(t)
	if cfg.DataDir == "" {
		cfg.DataDir = dataDir
	}
	if cfg.HomeDir == "" {
		cfg.HomeDir = homeDir
	}
	if cfg.DefaultCWD == "" {
		cfg.DefaultCWD = workDir
	}
	if cfg.Model == "" {
		cfg.Model = "test-model"
	}
	cfg.DisableMemoryLoops = true
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = 25 * time.Millisecond
	}

	d, err := daemon.Start(t.Context(), cfg)
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Errorf("daemon.Close: %v", err)
		}
	})
	return d, workDir
}

func gatewayHTTPDo(t *testing.T, method, url, token string, headers map[string]string, body []byte) (int, http.Header, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, reader)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("HTTP %s %s: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp.StatusCode, resp.Header.Clone(), raw
}

func udsHTTPDo(t *testing.T, sockPath, method, path string, headers map[string]string, body []byte) (int, http.Header, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, "http://durad"+path, reader)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", sockPath)
			},
			DisableKeepAlives: true,
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("UDS %s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		t.Fatalf("read UDS response body: %v", err)
	}
	return resp.StatusCode, resp.Header.Clone(), raw
}

func TestGatewayDisabledByDefault(t *testing.T) {
	d, _ := startGatewayTestDaemon(t, daemon.Config{})

	if got := d.GatewayAddr(); got != "" {
		t.Fatalf("GatewayAddr() = %q, want empty", got)
	}
	status, err := d.Status(t.Context())
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if status.GatewayAddr != "" {
		t.Fatalf("Status.GatewayAddr = %q, want empty", status.GatewayAddr)
	}
	tokenPath := daemon.DefaultGatewayTokenPath(d.DataDir())
	if _, err := os.Stat(tokenPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("gateway.token must not be created when gateway is disabled: stat err = %v", err)
	}
}

func TestGatewayRejectsNonLoopbackWithoutAllowRemote(t *testing.T) {
	dataDir, homeDir, workDir := isolateGatewayTestEnv(t)

	for _, addr := range []string{"0.0.0.0:0", ":0", "[::]:0", "192.168.1.50:8080"} {
		_, err := daemon.Start(t.Context(), daemon.Config{
			DataDir:            dataDir,
			HomeDir:            homeDir,
			DefaultCWD:         workDir,
			GatewayAddr:        addr,
			DisableMemoryLoops: true,
		})
		if err == nil {
			t.Fatalf("Start with non-loopback GatewayAddr=%q unexpectedly succeeded", addr)
		}
		if !strings.Contains(err.Error(), "--allow-remote") {
			t.Fatalf("Start(%q) error = %v, want message mentioning --allow-remote", addr, err)
		}
	}

	// Verify no leaked lock, sockets, or token file after rejected starts.
	if _, err := os.Stat(daemon.DefaultGatewayTokenPath(dataDir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("gateway.token should not exist after failed start: %v", err)
	}
	if _, err := os.Stat(daemon.DefaultDaemonSocketPath(dataDir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("durad.sock should not exist after failed start: %v", err)
	}

	// Subsequent valid start on the same dataDir succeeds cleanly (lock not leaked).
	d, err := daemon.Start(t.Context(), daemon.Config{
		DataDir:            dataDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		GatewayAddr:        "127.0.0.1:0",
		DisableMemoryLoops: true,
	})
	if err != nil {
		t.Fatalf("valid Start after rejected non-loopback failed: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestGatewayTokenProvisioningAndBearerAuth(t *testing.T) {
	dataDir, homeDir, workDir := isolateGatewayTestEnv(t)

	d, err := daemon.Start(t.Context(), daemon.Config{
		DataDir:            dataDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		GatewayAddr:        "127.0.0.1:0",
		DisableMemoryLoops: true,
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	addr := d.GatewayAddr()
	token := d.GatewayToken()
	if addr == "" || len(token) != 64 {
		t.Fatalf("addr=%q tokenLen=%d, want non-empty addr and 64-char hex token", addr, len(token))
	}

	tokenPath := daemon.DefaultGatewayTokenPath(dataDir)
	info, err := os.Stat(tokenPath)
	if err != nil {
		t.Fatalf("Stat gateway.token: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("gateway.token perm = %o, want 0600", perm)
	}
	rawTok, err := os.ReadFile(tokenPath)
	if err != nil {
		t.Fatalf("ReadFile gateway.token: %v", err)
	}
	if strings.TrimSpace(string(rawTok)) != token {
		t.Fatalf("gateway.token content mismatch")
	}

	baseURL := "http://" + addr

	// Missing Authorization -> 401 + WWW-Authenticate: Bearer.
	statusCode, hdr, _ := gatewayHTTPDo(t, http.MethodGet, baseURL+"/daemon/status", "", nil, nil)
	if statusCode != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d, want 401", statusCode)
	}
	if got := hdr.Get("WWW-Authenticate"); got != "Bearer" {
		t.Fatalf("WWW-Authenticate = %q, want Bearer", got)
	}

	// Wrong Bearer token -> 401.
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodGet, baseURL+"/daemon/status", "wrong-token", nil, nil)
	if statusCode != http.StatusUnauthorized {
		t.Fatalf("wrong token status = %d, want 401", statusCode)
	}

	// Valid Bearer token -> 200 and token NEVER leaks in StatusResponse or daemon_events.
	statusCode, _, body := gatewayHTTPDo(t, http.MethodGet, baseURL+"/daemon/status", token, nil, nil)
	if statusCode != http.StatusOK {
		t.Fatalf("valid token status = %d, want 200 (%s)", statusCode, string(body))
	}
	if strings.Contains(string(body), token) {
		t.Fatalf("gateway token leaked in StatusResponse JSON")
	}
	var st daemon.StatusResponse
	if err := json.Unmarshal(body, &st); err != nil {
		t.Fatalf("unmarshal StatusResponse: %v", err)
	}
	if st.GatewayAddr != addr {
		t.Fatalf("StatusResponse.GatewayAddr = %q, want %q", st.GatewayAddr, addr)
	}

	events, err := d.Store().ListDaemonEvents(t.Context(), 100, "")
	if err != nil {
		t.Fatalf("ListDaemonEvents: %v", err)
	}
	var sawGatewayAddr bool
	for _, ev := range events {
		if strings.Contains(ev.Message, token) || strings.Contains(ev.Error, token) || strings.Contains(ev.MetaJSON, token) {
			t.Fatalf("gateway token leaked in daemon_events: %+v", ev)
		}
		if ev.Component == "daemon" && ev.Kind == "started" && strings.Contains(ev.MetaJSON, addr) {
			sawGatewayAddr = true
		}
	}
	if !sawGatewayAddr {
		t.Fatalf("daemon started event missing gatewayAddr %q", addr)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close first daemon: %v", err)
	}

	// Restarting reuses the persisted gateway.token.
	d2, err := daemon.Start(t.Context(), daemon.Config{
		DataDir:            dataDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		GatewayAddr:        "127.0.0.1:0",
		DisableMemoryLoops: true,
	})
	if err != nil {
		t.Fatalf("Start second daemon: %v", err)
	}
	defer func() {
		if err := d2.Close(); err != nil {
			t.Errorf("Close second daemon: %v", err)
		}
	}()
	if d2.GatewayToken() != token {
		t.Fatalf("restarted daemon did not reuse persisted gateway.token")
	}
}

func TestGatewayWebSocketOriginCSWSHAndBinaryReject(t *testing.T) {
	d, _ := startGatewayTestDaemon(t, daemon.Config{
		GatewayAddr:           "127.0.0.1:0",
		GatewayAllowedOrigins: []string{"https://gui.local:3000"},
	})
	addr := d.GatewayAddr()
	token := d.GatewayToken()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("SplitHostPort(%q): %v", addr, err)
	}
	wsURL := "ws://" + addr + "/v1/ws"

	// Missing Bearer token -> 401 before upgrade.
	_, resp, err := websocket.Dial(t.Context(), wsURL, nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err == nil || resp == nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated WS dial: err=%v resp=%v, want 401", err, resp)
	}

	// Rejected origins -> 403 Forbidden.
	for _, badOrigin := range []string{
		"https://evil.example",
		"null",
		"http://127.0.0.1:1",
		"http://localhost:1",
	} {
		hdr := http.Header{
			"Authorization": {"Bearer " + token},
			"Origin":        {badOrigin},
		}
		conn, resp, err := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{HTTPHeader: hdr})
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if conn != nil {
			_ = conn.CloseNow()
		}
		if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
			t.Fatalf("Origin=%q: err=%v resp=%v, want 403", badOrigin, err, resp)
		}
	}

	// Allowed origins -> upgrade succeeds.
	for _, goodOrigin := range []string{
		"",
		"http://127.0.0.1:" + port,
		"http://localhost:" + port,
		"https://gui.local:3000",
	} {
		hdr := http.Header{"Authorization": {"Bearer " + token}}
		if goodOrigin != "" {
			hdr.Set("Origin", goodOrigin)
		}
		conn, resp, err := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{HTTPHeader: hdr})
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if err != nil {
			t.Fatalf("Origin=%q dial failed: %v", goodOrigin, err)
		}
		if err := conn.Close(websocket.StatusNormalClosure, "ok"); err != nil {
			t.Fatalf("Origin=%q close: %v", goodOrigin, err)
		}
	}

	// Binary frame -> rejected with StatusUnsupportedData.
	conn, resp, err := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer " + token}},
	})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial for binary test: %v", err)
	}
	if err := conn.Write(t.Context(), websocket.MessageBinary, []byte{0x01, 0x02}); err != nil {
		t.Fatalf("write binary frame: %v", err)
	}
	_, _, readErr := conn.Read(t.Context())
	if status := websocket.CloseStatus(readErr); status != websocket.StatusUnsupportedData {
		t.Fatalf("binary frame close status = %v (err=%v), want StatusUnsupportedData", status, readErr)
	}
}

type wsACPClient struct {
	t      *testing.T
	conn   *websocket.Conn
	nextID int
}

func dialWSACPClient(t *testing.T, wsURL, token string) *wsACPClient {
	t.Helper()
	conn, resp, err := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer " + token}},
	})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("websocket.Dial %s: %v", wsURL, err)
	}
	conn.SetReadLimit(16 << 20)
	return &wsACPClient{t: t, conn: conn, nextID: 1}
}

func (c *wsACPClient) close() {
	_ = c.conn.Close(websocket.StatusNormalClosure, "done")
}

func (c *wsACPClient) readFrame() map[string]any {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(c.t.Context(), 10*time.Second)
	defer cancel()
	msgType, data, err := c.conn.Read(ctx)
	if err != nil {
		c.t.Fatalf("ws read frame: %v", err)
	}
	if msgType != websocket.MessageText {
		c.t.Fatalf("ws frame type = %v, want text", msgType)
	}
	var frame map[string]any
	if err := json.Unmarshal(data, &frame); err != nil {
		c.t.Fatalf("unmarshal ws frame %q: %v", string(data), err)
	}
	return frame
}

func (c *wsACPClient) call(method string, params any) (map[string]any, []map[string]any) {
	c.t.Helper()
	id := c.nextID
	c.nextID++
	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	raw, err := json.Marshal(req)
	if err != nil {
		c.t.Fatalf("marshal rpc request: %v", err)
	}
	if err := c.conn.Write(c.t.Context(), websocket.MessageText, raw); err != nil {
		c.t.Fatalf("ws write %s: %v", method, err)
	}
	var notifs []map[string]any
	for {
		frame := c.readFrame()
		if rawID, ok := frame["id"]; ok && rawID != nil {
			if fID, ok := rawID.(float64); ok && int(fID) == id {
				return frame, notifs
			}
		}
		notifs = append(notifs, frame)
	}
}

func TestGatewayWebSocketDualClientsObserverAndFollowUp(t *testing.T) {
	entered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var enteredOnce sync.Once

	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
			last := lastUserText(req)
			if last == "first-from-ws-A" {
				enteredOnce.Do(func() { close(entered) })
				select {
				case <-releaseFirst:
				case <-ctx.Done():
					return agent.Reply{}, ctx.Err()
				}
			}
			return textReply("reply:" + last), nil
		},
	}

	dataDir, homeDir, workDir := isolateGatewayTestEnv(t)
	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:            homeDir,
		DataDir:            dataDir,
		Provider:           prov,
		Model:              "test-model",
		DefaultSandboxMode: "danger-full-access",
		AutoRetry:          false,
	})
	d, err := daemon.Start(t.Context(), daemon.Config{
		DataDir:            dataDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		Model:              "test-model",
		SessionFactory:     factory,
		GatewayAddr:        "127.0.0.1:0",
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	wsURL := "ws://" + d.GatewayAddr() + "/v1/ws"
	clientA := dialWSACPClient(t, wsURL, d.GatewayToken())
	defer clientA.close()
	clientB := dialWSACPClient(t, wsURL, d.GatewayToken())
	defer clientB.close()

	for _, c := range []*wsACPClient{clientA, clientB} {
		resp, _ := c.call("initialize", map[string]any{"protocolVersion": 2})
		if resp["error"] != nil {
			t.Fatalf("initialize v2: %v", resp["error"])
		}
	}

	newResp, _ := clientA.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	if newResp["error"] != nil {
		t.Fatalf("session/new: %v", newResp["error"])
	}
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

	resumeResp, _ := clientB.call("session/resume", map[string]any{"sessionId": sessionID, "cwd": workDir})
	if resumeResp["error"] != nil {
		t.Fatalf("B session/resume: %v", resumeResp["error"])
	}

	// Client A drives first prompt.
	promptA, preA := clientA.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "first-from-ws-A"}},
	})
	if promptA["error"] != nil {
		t.Fatalf("A prompt: %v", promptA["error"])
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("A prompt never reached provider")
	}

	// Client B queues a follow-up while A is actively driving.
	fuResp, preB := clientB.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"delivery":  "follow_up",
		"prompt":    []any{map[string]any{"type": "text", "text": "followup-from-ws-B"}},
	})
	if fuResp["error"] != nil {
		t.Fatalf("B follow_up rejected: %v", fuResp["error"])
	}
	fuMsgID, _ := fuResp["result"].(map[string]any)["messageId"].(string)
	if fuMsgID == "" {
		t.Fatalf("B follow_up missing messageId: %v", fuResp)
	}

	// Non-driver steer from B is still rejected.
	steerResp, preB2 := clientB.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"delivery":  "steer",
		"prompt":    []any{map[string]any{"type": "text", "text": "illegal-steer"}},
	})
	if steerResp["error"] == nil {
		t.Fatalf("expected non-driver steer rejected, got %+v", steerResp)
	}
	preB = append(preB, preB2...)

	close(releaseFirst)

	type wsView struct {
		answers strings.Builder
		sawEcho bool
		idles   int
	}
	collect := func(c *wsACPClient, pre []map[string]any, wantEchoID string) wsView {
		var view wsView
		handle := func(frame map[string]any) {
			kind, update := v2Update(t, frame)
			switch kind {
			case "user_message_chunk":
				if wantEchoID != "" && update["messageId"] == wantEchoID {
					view.sawEcho = true
				}
			case "agent_message_chunk":
				if content, ok := update["content"].(map[string]any); ok {
					if txt, _ := content["text"].(string); txt != "" {
						view.answers.WriteString(txt)
					}
				}
			case "state_update":
				if update["state"] == "idle" {
					view.idles++
				}
			}
		}
		for _, frame := range pre {
			handle(frame)
		}
		for {
			s := view.answers.String()
			if strings.Contains(s, "reply:first-from-ws-A") &&
				strings.Contains(s, "reply:followup-from-ws-B") &&
				view.idles > 0 {
				return view
			}
			handle(c.readFrame())
		}
	}

	aCh := make(chan wsView, 1)
	bCh := make(chan wsView, 1)
	go func() { aCh <- collect(clientA, preA, "") }()
	go func() { bCh <- collect(clientB, preB, fuMsgID) }()

	var viewA, viewB wsView
	select {
	case viewA = <-aCh:
	case <-time.After(10 * time.Second):
		t.Fatal("WS client A did not receive both streamed answers")
	}
	select {
	case viewB = <-bCh:
	case <-time.After(10 * time.Second):
		t.Fatal("WS client B did not receive both streamed answers")
	}

	if !viewB.sawEcho {
		t.Fatalf("WS observer B missed user_message_chunk echo for queued follow-up")
	}
	for name, txt := range map[string]string{"A": viewA.answers.String(), "B": viewB.answers.String()} {
		if !strings.Contains(txt, "reply:first-from-ws-A") || !strings.Contains(txt, "reply:followup-from-ws-B") {
			t.Fatalf("WS client %s answers = %q, missing expected replies", name, txt)
		}
	}
}

func TestEventsBusOverflowAndClose(t *testing.T) {
	bus := daemon.NewEventBus(4)
	sub, unsub := bus.Subscribe("alpha")
	defer unsub()

	// Publish matching and non-matching events past capacity without blocking.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := int64(1); i <= 20; i++ {
			bus.Publish(daemon.DaemonEvent{ID: i, Component: "alpha", Kind: "tick"})
			bus.Publish(daemon.DaemonEvent{ID: 100 + i, Component: "beta", Kind: "ignored"})
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("EventBus.Publish blocked on slow subscriber")
	}

	select {
	case <-sub.Resync:
	case <-time.After(time.Second):
		t.Fatal("expected resync notification after buffer overflow")
	}
	if dropped := sub.TakeDropped(); dropped != 16 {
		t.Fatalf("dropped = %d, want 16", dropped)
	}
	if dropped := sub.TakeDropped(); dropped != 0 {
		t.Fatalf("second TakeDropped = %d, want 0", dropped)
	}

	var got []int64
	for range 4 {
		ev := <-sub.Events
		if ev.Component != "alpha" {
			t.Fatalf("unexpected component %q", ev.Component)
		}
		got = append(got, ev.ID)
	}
	if len(got) != 4 || got[0] != 1 || got[3] != 4 {
		t.Fatalf("buffered events = %v, want [1 2 3 4]", got)
	}

	bus.Close()
	if _, ok := <-sub.Events; ok {
		t.Fatalf("expected subscriber channel closed on EventBus.Close")
	}
}

type sseFrame struct {
	ID    string
	Event string
	Data  string
}

func readSSEFrame(r *bufio.Reader) (sseFrame, error) {
	var f sseFrame
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return sseFrame{}, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if f.ID != "" || f.Event != "" || f.Data != "" {
				return f, nil
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if val, ok := strings.CutPrefix(line, "id:"); ok {
			f.ID = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "event:"); ok {
			f.Event = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "data:"); ok {
			f.Data = strings.TrimSpace(val)
		}
	}
}

func TestSSELiveBackfillSlowConsumerAndShutdown(t *testing.T) {
	d, _ := startGatewayTestDaemon(t, daemon.Config{
		GatewayAddr: "127.0.0.1:0",
	})
	baseURL := "http://" + d.GatewayAddr()
	token := d.GatewayToken()

	// Invalid Last-Event-ID / after -> 400.
	statusCode, _, _ := gatewayHTTPDo(t, http.MethodGet, baseURL+"/v1/events?after=-5", token, nil, nil)
	if statusCode != http.StatusBadRequest {
		t.Fatalf("negative after status = %d, want 400", statusCode)
	}
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodGet, baseURL+"/v1/events", token, map[string]string{"Last-Event-ID": "not-an-int"}, nil)
	if statusCode != http.StatusBadRequest {
		t.Fatalf("non-int Last-Event-ID status = %d, want 400", statusCode)
	}

	// Record 3 baseline events, remember the first ID, then reconnect with Last-Event-ID = firstID.
	d.Store().RecordEvent(t.Context(), "sse_test", "ev1", "", "m1", "", nil)
	d.Store().RecordEvent(t.Context(), "sse_test", "ev2", "", "m2", "", nil)
	d.Store().RecordEvent(t.Context(), "sse_test", "ev3", "", "m3", "", nil)
	hist, err := d.Store().ListDaemonEvents(t.Context(), 10, "sse_test")
	if err != nil || len(hist) != 3 {
		t.Fatalf("ListDaemonEvents(sse_test): len=%d err=%v", len(hist), err)
	}
	firstID := hist[0].ID

	// Connect to Gateway GET /v1/events with Last-Event-ID = firstID and component filter.
	sseCtx, sseCancel := context.WithCancel(t.Context())
	defer sseCancel()
	req, err := http.NewRequestWithContext(sseCtx, http.MethodGet, baseURL+"/v1/events?component=sse_test", nil)
	if err != nil {
		t.Fatalf("NewRequest SSE: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Last-Event-ID", strconv.FormatInt(firstID, 10))
	sseResp, err := (&http.Client{}).Do(req)
	if err != nil {
		t.Fatalf("connect SSE: %v", err)
	}
	defer func() { _ = sseResp.Body.Close() }()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", sseResp.StatusCode)
	}
	if ct := sseResp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("SSE Content-Type = %q", ct)
	}

	reader := bufio.NewReader(sseResp.Body)
	// Backfill should deliver ev2 and ev3 with strictly increasing IDs and no duplicates.
	f2, err := readSSEFrame(reader)
	if err != nil {
		t.Fatalf("read backfill f2: %v", err)
	}
	f3, err := readSSEFrame(reader)
	if err != nil {
		t.Fatalf("read backfill f3: %v", err)
	}
	if f2.Event != "sse_test.ev2" || f3.Event != "sse_test.ev3" {
		t.Fatalf("backfill events = %q, %q; want sse_test.ev2, sse_test.ev3", f2.Event, f3.Event)
	}

	// Live event arrives immediately after backfill.
	d.Store().RecordEvent(t.Context(), "sse_test", "ev4_live", "", "m4", "", nil)
	f4, err := readSSEFrame(reader)
	if err != nil {
		t.Fatalf("read live f4: %v", err)
	}
	if f4.Event != "sse_test.ev4_live" {
		t.Fatalf("live event = %q, want sse_test.ev4_live", f4.Event)
	}
	id2, _ := strconv.ParseInt(f2.ID, 10, 64)
	id3, _ := strconv.ParseInt(f3.ID, 10, 64)
	id4, _ := strconv.ParseInt(f4.ID, 10, 64)
	if firstID >= id2 || id2 >= id3 || id3 >= id4 {
		t.Fatalf("SSE IDs not strictly increasing: %d, %d, %d, %d", firstID, id2, id3, id4)
	}
	sseCancel()

	// Test UDS GET /daemon/events + slow consumer resync without blocking RecordEvent.
	udsCtx, udsCancel := context.WithCancel(t.Context())
	defer udsCancel()
	udsClient := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var dialer net.Dialer
				return dialer.DialContext(ctx, "unix", d.DaemonSocketPath())
			},
		},
	}
	udsReq, err := http.NewRequestWithContext(udsCtx, http.MethodGet, "http://durad/daemon/events?component=burst", nil)
	if err != nil {
		t.Fatalf("NewRequest UDS SSE: %v", err)
	}
	udsResp, err := udsClient.Do(udsReq)
	if err != nil {
		t.Fatalf("connect UDS SSE: %v", err)
	}
	defer func() { _ = udsResp.Body.Close() }()
	if udsResp.StatusCode != http.StatusOK {
		t.Fatalf("UDS SSE status = %d, want 200", udsResp.StatusCode)
	}

	// Publish > 256 events rapidly while NOT reading from udsResp.Body.
	// Store.RecordEvent must not block, and the SSE stream must emit event: resync.
	burstStart := time.Now()
	for i := range 320 {
		d.Store().RecordEvent(t.Context(), "burst", "item", "", fmt.Sprintf("n=%d", i), "", nil)
	}
	if elapsed := time.Since(burstStart); elapsed > 5*time.Second {
		t.Fatalf("RecordEvent burst took %v, possible slow-consumer blocking", elapsed)
	}

	udsReader := bufio.NewReader(udsResp.Body)
	var sawResync bool
	for range 400 {
		frame, rErr := readSSEFrame(udsReader)
		if rErr != nil {
			t.Fatalf("read UDS SSE frame: %v", rErr)
		}
		if frame.Event == "resync" {
			var payload struct {
				Dropped int64 `json:"dropped"`
			}
			if err := json.Unmarshal([]byte(frame.Data), &payload); err != nil {
				t.Fatalf("unmarshal resync payload %q: %v", frame.Data, err)
			}
			if payload.Dropped <= 0 {
				t.Fatalf("resync dropped = %d, want > 0", payload.Dropped)
			}
			sawResync = true
			break
		}
	}
	if !sawResync {
		t.Fatal("did not observe event: resync on overflowed SSE subscriber")
	}

	// Keep the UDS SSE connection open and verify d.Close() exits promptly!
	closeStart := time.Now()
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close with active SSE stream: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed > 2*time.Second {
		t.Fatalf("d.Close took %v with open SSE stream, want prompt shutdown", elapsed)
	}
}

func computeWebhookHMAC(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func TestLoopHTTPCRUDAndWebhookAuthAndDedup(t *testing.T) {
	d, workDir := startGatewayTestDaemon(t, daemon.Config{
		GatewayAddr:  "127.0.0.1:0",
		TickInterval: time.Hour, // keep loops parked while testing HTTP/webhook semantics
	})
	baseURL := "http://" + d.GatewayAddr()
	gwToken := d.GatewayToken()

	// 1. Create a signal loop without webhookSecret -> auto-generated secret returned once.
	created, err := daemon.CreateLoopHTTP(t.Context(), d.DataDir(), daemon.CreateLoopRequest{
		ID:          "wh-loop-1",
		Name:        "github-hook",
		TriggerKind: daemon.LoopTriggerSignal,
		CWD:         workDir,
		Prompt:      "handle webhook",
	})
	if err != nil {
		t.Fatalf("CreateLoopHTTP: %v", err)
	}
	if created.Loop.ID != "wh-loop-1" || !created.Loop.HasWebhookSecret || len(created.WebhookSecret) != 64 {
		t.Fatalf("created loop = %+v, secretLen=%d", created.Loop, len(created.WebhookSecret))
	}
	loopSecret := created.WebhookSecret

	// ListLoops must NOT expose webhookSecret in JSON.
	statusCode, _, rawList := gatewayHTTPDo(t, http.MethodGet, baseURL+"/daemon/loops/list", gwToken, nil, nil)
	if statusCode != http.StatusOK {
		t.Fatalf("GET /daemon/loops/list = %d (%s)", statusCode, string(rawList))
	}
	if strings.Contains(string(rawList), loopSecret) {
		t.Fatalf("webhookSecret leaked in GET /daemon/loops/list response")
	}
	listed, err := daemon.ListLoopsHTTP(t.Context(), d.DataDir(), daemon.LoopStateWaitingSignal)
	if err != nil || len(listed) != 1 || listed[0].ID != "wh-loop-1" {
		t.Fatalf("ListLoopsHTTP = %+v, err=%v", listed, err)
	}

	// 2. Pause -> signal rejected with 409 -> Resume.
	paused, err := daemon.PauseLoopHTTP(t.Context(), d.DataDir(), "wh-loop-1")
	if err != nil || paused.State != daemon.LoopStatePaused {
		t.Fatalf("PauseLoopHTTP: %+v err=%v", paused, err)
	}
	sigBody, _ := json.Marshal(daemon.SignalLoopRequest{ID: "wh-loop-1", Payload: "hi"})
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/loops/signal", gwToken, nil, sigBody)
	if statusCode != http.StatusConflict {
		t.Fatalf("signal paused loop status = %d, want 409", statusCode)
	}
	resumed, err := daemon.ResumeLoopHTTP(t.Context(), d.DataDir(), "wh-loop-1")
	if err != nil || resumed.State != daemon.LoopStateWaitingSignal {
		t.Fatalf("ResumeLoopHTTP: %+v err=%v", resumed, err)
	}

	// 3. Webhook auth checks over TCP Gateway.
	payload := []byte(`{"event":"push","sha":"abc123"}`)

	// Missing auth -> 401.
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/webhooks/wh-loop-1", "", nil, payload)
	if statusCode != http.StatusUnauthorized {
		t.Fatalf("webhook missing auth = %d, want 401", statusCode)
	}

	// Invalid HMAC -> 401.
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/webhooks/wh-loop-1", "", map[string]string{
		"X-Dura-Signature": "sha256=deadbeef",
	}, payload)
	if statusCode != http.StatusUnauthorized {
		t.Fatalf("webhook invalid HMAC = %d, want 401", statusCode)
	}

	// Non-existent loop without auth on TCP Gateway -> 401 (no existence leak).
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/webhooks/no-such-loop", "", nil, payload)
	if statusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated unknown webhook = %d, want 401", statusCode)
	}

	// Non-existent loop WITH Gateway Bearer on TCP Gateway -> 404.
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/webhooks/no-such-loop", gwToken, nil, payload)
	if statusCode != http.StatusNotFound {
		t.Fatalf("authenticated unknown webhook = %d, want 404", statusCode)
	}

	// Valid HMAC + Idempotency-Key -> 200 accepted.
	sig := computeWebhookHMAC(loopSecret, payload)
	statusCode, _, raw := gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/webhooks/wh-loop-1", "", map[string]string{
		"X-Dura-Signature": sig,
		"Idempotency-Key":  "delivery-1",
	}, payload)
	if statusCode != http.StatusOK {
		t.Fatalf("valid HMAC webhook = %d (%s)", statusCode, string(raw))
	}
	var sigRes daemon.SignalLoopResult
	if err := json.Unmarshal(raw, &sigRes); err != nil {
		t.Fatalf("unmarshal webhook result: %v", err)
	}
	if !sigRes.Accepted || sigRes.Duplicate || sigRes.Loop.PendingSignalPayload != string(payload) {
		t.Fatalf("first webhook result = %+v", sigRes)
	}

	// Duplicate Idempotency-Key -> 200 duplicate:true, accepted:false.
	statusCode, _, raw = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/webhooks/wh-loop-1", "", map[string]string{
		"X-Dura-Signature": sig,
		"Idempotency-Key":  "delivery-1",
	}, payload)
	if statusCode != http.StatusOK {
		t.Fatalf("duplicate HMAC webhook = %d (%s)", statusCode, string(raw))
	}
	if err := json.Unmarshal(raw, &sigRes); err != nil {
		t.Fatalf("unmarshal dup webhook result: %v", err)
	}
	if sigRes.Accepted || !sigRes.Duplicate {
		t.Fatalf("duplicate webhook result = %+v, want accepted=false duplicate=true", sigRes)
	}

	// Valid per-loop Bearer secret -> 200 accepted.
	payload2 := []byte(`{"event":"release"}`)
	statusCode, _, raw = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/webhooks/wh-loop-1", loopSecret, map[string]string{
		"Idempotency-Key": "delivery-2",
	}, payload2)
	if statusCode != http.StatusOK {
		t.Fatalf("valid Bearer secret webhook = %d (%s)", statusCode, string(raw))
	}
	if err := json.Unmarshal(raw, &sigRes); err != nil {
		t.Fatalf("unmarshal bearer webhook result: %v", err)
	}
	if !sigRes.Accepted || sigRes.Duplicate {
		t.Fatalf("bearer webhook result = %+v, want accepted=true", sigRes)
	}

	// Oversized body (> 64 KiB) -> 413 Request Entity Too Large.
	bigBody := bytes.Repeat([]byte("a"), daemon.MaxLoopPayloadBytes+1)
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/webhooks/wh-loop-1", loopSecret, nil, bigBody)
	if statusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized webhook body = %d, want 413", statusCode)
	}

	// Loop WITHOUT webhookSecret: TCP Gateway requires Gateway Bearer, UDS allows local call.
	_, err = daemon.CreateLoopHTTP(t.Context(), d.DataDir(), daemon.CreateLoopRequest{
		ID:          "sched-no-secret",
		TriggerKind: daemon.LoopTriggerSchedule,
		Schedule:    "*/30 * * * *",
		CWD:         workDir,
		Prompt:      "cron task",
	})
	if err != nil {
		t.Fatalf("CreateLoopHTTP(schedule): %v", err)
	}
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/webhooks/sched-no-secret", "", nil, []byte("no-auth"))
	if statusCode != http.StatusUnauthorized {
		t.Fatalf("no-secret loop over TCP without gateway token = %d, want 401", statusCode)
	}
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/webhooks/sched-no-secret", gwToken, nil, []byte("gw-ok"))
	if statusCode != http.StatusOK {
		t.Fatalf("no-secret loop over TCP with gateway token = %d, want 200", statusCode)
	}
	statusCode, _, _ = udsHTTPDo(t, d.DaemonSocketPath(), http.MethodPost, "/daemon/webhooks/sched-no-secret", nil, []byte("uds-ok"))
	if statusCode != http.StatusOK {
		t.Fatalf("no-secret loop over UDS = %d, want 200", statusCode)
	}

	// Delete loop -> deleted:true.
	deleted, err := daemon.DeleteLoopHTTP(t.Context(), d.DataDir(), "wh-loop-1")
	if err != nil || !deleted {
		t.Fatalf("DeleteLoopHTTP = %v, err=%v", deleted, err)
	}
	deletedAgain, err := daemon.DeleteLoopHTTP(t.Context(), d.DataDir(), "wh-loop-1")
	if err != nil || deletedAgain {
		t.Fatalf("second DeleteLoopHTTP = %v, err=%v", deletedAgain, err)
	}
}

func TestSessionSignalWakesZeroMemoryParkedSession(t *testing.T) {
	dataDir, homeDir, workDir := isolateGatewayTestEnv(t)

	deadline := time.Now().Add(time.Hour)
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "gate_approval"},
		Run: func(_ context.Context, invocation durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if invocation.Wake == nil {
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{Until: deadline, Signals: []string{"approve"}}}, nil
			}
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{
				Output: []agent.Block{{Type: "text", Text: "woken:" + string(invocation.Wake.Reason)}},
			}}, nil
		},
	}
	factory := &customToolSessionFactory{
		tools: []agent.Tool{tool},
		prov: &scriptedProvider{handler: func(_ int, req agent.Request) (agent.Reply, error) {
			if req.Messages[len(req.Messages)-1].Role == "tool" {
				return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "all-clear"}}}, nil
			}
			return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
				Type: "tool_call", ID: "gate-call-1", Name: "gate_approval", Arguments: json.RawMessage("{}"),
			}}}, nil
		}},
	}

	d, err := daemon.Start(t.Context(), daemon.Config{
		DataDir:            dataDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		Model:              "test-model",
		SessionFactory:     factory,
		GatewayAddr:        "127.0.0.1:0",
		DisableMemoryLoops: true,
		TickInterval:       20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	// Create session and park it over WebSocket ACP v1.
	wsURL := "ws://" + d.GatewayAddr() + "/v1/ws"
	client := dialWSACPClient(t, wsURL, d.GatewayToken())
	newResp, _ := client.call("session/new", map[string]any{"cwd": workDir})
	if newResp["error"] != nil {
		t.Fatalf("session/new: %v", newResp["error"])
	}
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

	promptResp, _ := client.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []map[string]string{{"type": "text", "text": "need approval"}},
	})
	if promptResp["error"] != nil || promptResp["result"].(map[string]any)["stopReason"] != "parked" {
		t.Fatalf("expected parked prompt, got %+v", promptResp)
	}
	tasksResp, _ := client.call("session/tasks", map[string]any{"sessionId": sessionID})
	if tasksResp["error"] != nil {
		t.Fatalf("session/tasks: %v", tasksResp["error"])
	}
	tasks := tasksResp["result"].(map[string]any)["tasks"].([]any)
	taskID := int64(tasks[0].(map[string]any)["taskId"].(float64))

	// Disconnect client so the session is completely unloaded (0-memory parked).
	client.close()
	waitForCondition(t, 5*time.Second, "session unloaded from registry at 0 memory", func() bool {
		if d.Registry().HasOpenSession(sessionID) {
			return false
		}
		run, ok, err := d.Store().GetSupervisedRun(t.Context(), sessionID)
		if err != nil || !ok || run.State != daemon.RunStateParked {
			return false
		}
		owner, err := durable.AcquireOwnership(run.SessionDB)
		if errors.Is(err, durable.ErrOwnerLocked) {
			return false
		}
		if err != nil {
			t.Fatal(err)
		}
		_ = owner.Close()
		return true
	})

	// Validation checks: bad request -> 400, unknown session -> 404.
	baseURL := "http://" + d.GatewayAddr()
	statusCode, _, _ := gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/sessions/"+sessionID+"/signal", d.GatewayToken(), nil, []byte(`{"taskId":0,"key":"approve"}`))
	if statusCode != http.StatusBadRequest {
		t.Fatalf("invalid taskId status = %d, want 400", statusCode)
	}
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/sessions/unknown-session/signal", d.GatewayToken(), nil, []byte(`{"taskId":1,"key":"approve","value":true}`))
	if statusCode != http.StatusNotFound {
		t.Fatalf("unknown session status = %d, want 404", statusCode)
	}

	// Signal the 0-memory parked session over Gateway HTTP.
	reqBody, _ := json.Marshal(daemon.SignalSessionRequest{
		TaskID: taskID,
		Key:    "approve",
		Value:  json.RawMessage("true"),
	})
	statusCode, _, raw := gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/sessions/"+sessionID+"/signal", d.GatewayToken(), nil, reqBody)
	if statusCode != http.StatusOK {
		t.Fatalf("POST /daemon/sessions/%s/signal = %d (%s)", sessionID, statusCode, string(raw))
	}
	var sigOut daemon.SignalSessionResponse
	if err := json.Unmarshal(raw, &sigOut); err != nil {
		t.Fatalf("unmarshal SignalSessionResponse: %v", err)
	}
	if sigOut.Result != "delivered" || sigOut.SessionID != sessionID || sigOut.TaskID != taskID {
		t.Fatalf("SignalSessionResponse = %+v", sigOut)
	}

	// Supervisor wakes the 0-memory parked run and drives it to completion.
	waitForCondition(t, 5*time.Second, "parked session resumed and completed after HTTP signal", func() bool {
		run, ok, err := d.Store().GetSupervisedRun(t.Context(), sessionID)
		if err != nil {
			t.Fatal(err)
		}
		return ok && run.State == daemon.RunStateCompleted
	})
}

func TestLoopHTTPJobsCronInterruptedPolicyAndSchedulerTickLoops(t *testing.T) {
	var calls atomic.Int32
	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
			calls.Add(1)
			return textReply("done:" + lastUserText(req)), nil
		},
	}

	dataDir, homeDir, workDir := isolateGatewayTestEnv(t)
	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:            homeDir,
		DataDir:            dataDir,
		Provider:           prov,
		Model:              "test-model",
		DefaultSandboxMode: "danger-full-access",
		AutoRetry:          false,
	})
	d, err := daemon.Start(t.Context(), daemon.Config{
		DataDir:            dataDir,
		HomeDir:            homeDir,
		DefaultCWD:         workDir,
		Model:              "test-model",
		SessionFactory:     factory,
		GatewayAddr:        "127.0.0.1:0",
		DisableMemoryLoops: true,
		TickInterval:       30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	baseURL := "http://" + d.GatewayAddr()
	token := d.GatewayToken()

	// 1. POST /daemon/jobs/add with 5-field Cron and interruptedPolicy: auto-continue.
	jobBody, _ := json.Marshal(map[string]any{
		"id":                "cron-job-1",
		"name":              "every-15m",
		"schedule":          "*/15 * * * *",
		"cwd":               workDir,
		"prompt":            "check status",
		"interruptedPolicy": "auto-continue",
	})
	statusCode, _, raw := gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/jobs/add", token, nil, jobBody)
	if statusCode != http.StatusOK {
		t.Fatalf("POST /daemon/jobs/add = %d (%s)", statusCode, string(raw))
	}
	var job daemon.ScheduledJob
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatalf("unmarshal ScheduledJob: %v", err)
	}
	if job.Schedule != "*/15 * * * *" || job.InterruptedPolicy != daemon.InterruptedPolicyAutoContinue {
		t.Fatalf("job = %+v", job)
	}
	nextAt, err := time.Parse(time.RFC3339Nano, job.NextRunAt)
	if err != nil || nextAt.Minute()%15 != 0 || nextAt.Second() != 0 {
		t.Fatalf("NextRunAt = %q, want 15-minute UTC boundary", job.NextRunAt)
	}

	// Invalid interruptedPolicy -> 400 on both jobs/add and queue/enqueue.
	badJobBody, _ := json.Marshal(map[string]any{
		"schedule":          "*/15 * * * *",
		"cwd":               workDir,
		"prompt":            "bad",
		"interruptedPolicy": "bogus-policy",
	})
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/jobs/add", token, nil, badJobBody)
	if statusCode != http.StatusBadRequest {
		t.Fatalf("invalid jobs/add interruptedPolicy = %d, want 400", statusCode)
	}
	badQueueBody, _ := json.Marshal(map[string]any{
		"cwd":               workDir,
		"prompt":            "bad",
		"interruptedPolicy": "bogus-policy",
	})
	statusCode, _, _ = gatewayHTTPDo(t, http.MethodPost, baseURL+"/daemon/queue/enqueue", token, nil, badQueueBody)
	if statusCode != http.StatusBadRequest {
		t.Fatalf("invalid queue/enqueue interruptedPolicy = %d, want 400", statusCode)
	}

	// 2. Create an immediate loop (maxRuns: 1) and verify TickScheduler drives TickLoops end-to-end.
	_, err = daemon.CreateLoopHTTP(t.Context(), d.DataDir(), daemon.CreateLoopRequest{
		ID:          "e2e-imm-loop",
		TriggerKind: daemon.LoopTriggerImmediate,
		CWD:         workDir,
		Prompt:      "run immediate loop once",
		ExecMode:    "danger-full-access",
		MaxRuns:     1,
	})
	if err != nil {
		t.Fatalf("CreateLoopHTTP(immediate): %v", err)
	}

	waitForCondition(t, 5*time.Second, "immediate loop driven to completion by TickScheduler", func() bool {
		loop, ok, err := d.Store().GetLoop(t.Context(), "e2e-imm-loop")
		if err != nil {
			t.Fatal(err)
		}
		return ok && loop.State == daemon.LoopStateCompleted && loop.RunCount == 1
	})
	if calls.Load() != 1 {
		t.Fatalf("provider calls = %d, want 1", calls.Load())
	}

	status, err := d.Status(t.Context())
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if status.LoopsCount != 1 {
		t.Fatalf("Status.LoopsCount = %d, want 1", status.LoopsCount)
	}

	// 3. Verify ClaimNextQueuedEvent respects active durable_loops CWD serialization guard
	// and does not get stuck behind claimEmptyOK once the active loop completes.
	cwdGuard := filepath.Join(workDir, "cwd-guard")
	if err := os.MkdirAll(cwdGuard, 0o700); err != nil {
		t.Fatalf("mkdir cwd-guard: %v", err)
	}
	guardStore, err := daemon.OpenStore(t.Context(), filepath.Join(t.TempDir(), "guard.db"))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() {
		if err := guardStore.Close(); err != nil {
			t.Errorf("Close guardStore: %v", err)
		}
	}()
	if _, err := guardStore.CreateLoop(t.Context(), daemon.DurableLoop{
		ID:          "cwd-lock-loop",
		TriggerKind: daemon.LoopTriggerImmediate,
		CWD:         cwdGuard,
		Prompt:      "hold cwd",
	}); err != nil {
		t.Fatalf("CreateLoop: %v", err)
	}
	claimedLoop, ok, err := guardStore.ClaimNextDueLoop(t.Context(), time.Now().UTC(), func(l daemon.DurableLoop, n int64) (string, string, string, string) {
		return "sess-" + l.ID, filepath.Join(cwdGuard, "s.sqlite"), filepath.Join(cwdGuard, "j"), fmt.Sprintf("loop:%s:c%d", l.ID, n)
	})
	if err != nil || !ok || claimedLoop.State != daemon.LoopStateActive {
		t.Fatalf("ClaimNextDueLoop: ok=%v state=%q err=%v", ok, claimedLoop.State, err)
	}
	if created, err := guardStore.EnqueueEvent(t.Context(), daemon.QueueEvent{
		ID:     "ev-blocked-by-loop",
		CWD:    cwdGuard,
		Prompt: "wait for loop",
	}); err != nil || !created {
		t.Fatalf("EnqueueEvent: created=%v err=%v", created, err)
	}
	// While loop is active on cwdGuard, ClaimNextQueuedEvent must NOT claim the event.
	if _, claimed, err := guardStore.ClaimNextQueuedEvent(t.Context(), func(id, cwd string) (string, string, string) {
		return "q-" + id, filepath.Join(cwd, "q.sqlite"), filepath.Join(cwd, "qj")
	}); err != nil || claimed {
		t.Fatalf("ClaimNextQueuedEvent while loop active: claimed=%v err=%v, want false", claimed, err)
	}
	// Complete the loop -> ClaimNextQueuedEvent must now claim the queued event immediately!
	if settled, err := guardStore.CompleteLoopTick(t.Context(), claimedLoop.ID, claimedLoop.ActiveTurnKey, daemon.LoopStateCompleted, "", "", "", false, true); err != nil || !settled {
		t.Fatalf("CompleteLoopTick: settled=%v err=%v", settled, err)
	}
	ev, claimed, err := guardStore.ClaimNextQueuedEvent(t.Context(), func(id, cwd string) (string, string, string) {
		return "q-" + id, filepath.Join(cwd, "q.sqlite"), filepath.Join(cwd, "qj")
	})
	if err != nil || !claimed || ev.ID != "ev-blocked-by-loop" {
		t.Fatalf("ClaimNextQueuedEvent after loop completed: claimed=%v ev=%+v err=%v", claimed, ev, err)
	}
}

func TestGatewayWSPrettyPrintedMultilineJSON(t *testing.T) {
	d, _ := startGatewayTestDaemon(t, daemon.Config{
		GatewayAddr: "127.0.0.1:0",
	})

	wsURL := "ws://" + d.GatewayAddr() + "/v1/ws"
	conn, resp, err := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + d.GatewayToken()}},
	})
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("websocket.Dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	prettyInit := "{\n  \"jsonrpc\": \"2.0\",\n  \"id\": 42,\n  \"method\": \"initialize\",\n  \"params\": {\n    \"protocolVersion\": 2\n  }\n}\n"
	if err := conn.Write(t.Context(), websocket.MessageText, []byte(prettyInit)); err != nil {
		t.Fatalf("Write pretty JSON: %v", err)
	}
	msgType, raw, err := conn.Read(t.Context())
	if err != nil {
		t.Fatalf("Read response: %v", err)
	}
	if msgType != websocket.MessageText {
		t.Fatalf("response type = %v, want MessageText", msgType)
	}
	var frame map[string]any
	if err := json.Unmarshal(raw, &frame); err != nil {
		t.Fatalf("Unmarshal response: %v (%s)", err, string(raw))
	}
	if frame["error"] != nil {
		t.Fatalf("pretty-printed WS JSON-RPC failed: %v", frame["error"])
	}
	if gotID, _ := frame["id"].(float64); int(gotID) != 42 {
		t.Fatalf("response id = %v, want 42", frame["id"])
	}
}

func TestRecordEventPublishesInStrictInsertionOrder(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	store, err := daemon.OpenStore(t.Context(), filepath.Join(dir, "daemon.db"))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Errorf("Close store: %v", err)
		}
	}()

	var (
		mu       sync.Mutex
		observed []int64
	)
	store.SetEventObserver(func(ev daemon.DaemonEvent) {
		// Querying store inside observer proves observer executes outside s.mu
		// without deadlocking while still preserving strict insertion order.
		if _, err := store.ListDaemonEventsAfter(t.Context(), ev.ID-1, 1, ""); err != nil {
			t.Errorf("ListDaemonEventsAfter(%d): %v", ev.ID, err)
		}
		if ev.ID%2 == 1 {
			time.Sleep(time.Millisecond)
		}
		mu.Lock()
		observed = append(observed, ev.ID)
		mu.Unlock()
	})

	const workers = 8
	const perWorker = 10
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := range perWorker {
				store.RecordEvent(t.Context(), "test", "ordered", "", fmt.Sprintf("w%d-i%d", workerID, i), "", nil)
			}
		}(w)
	}
	wg.Wait()

	wantTotal := workers * perWorker
	mu.Lock()
	defer mu.Unlock()
	if len(observed) != wantTotal {
		t.Fatalf("observed %d events, want %d", len(observed), wantTotal)
	}
	for i := range observed {
		wantID := int64(i + 1)
		if observed[i] != wantID {
			t.Fatalf("out-of-order event publication at index %d: got ID %d, want %d (all=%v)", i, observed[i], wantID, observed)
		}
	}
}
