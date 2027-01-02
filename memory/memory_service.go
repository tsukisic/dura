package memory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// One dispatch table serves both transports: the running app's Unix socket and
// the offline CLI/MCP path that opens the same database itself. A caller
// therefore sees identical behaviour whether or not the menu bar app is up.

// memoryPathPrefixes are the surfaces the local service exposes.
var memoryPathPrefixes = []string{"/memory/"}

const memorySocketFilename = "memory.sock"

// DefaultMemorySocketPath returns <dataDir>/memory.sock, the dedicated Unix
// socket served by durad when the memory host is mounted.
func DefaultMemorySocketPath(dataDir string) string {
	return filepath.Join(dataDir, memorySocketFilename)
}

func dispatchJSON[In, Out any](body []byte, fn func(In) (Out, error)) (any, error) {
	var in In
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, errors.New("请求不是有效的 JSON 对象")
		}
	}
	return fn(in)
}

func dispatchStrictJSON[In, Out any](body []byte, badParamMsg string, fn func(In) (Out, error)) (any, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) > 0 && !json.Valid(trimmed) {
		return nil, errors.New("请求不是有效的 JSON 对象")
	}
	var in In
	if err := json.Unmarshal(trimmed, &in); err != nil {
		return nil, errors.New(badParamMsg)
	}
	return fn(in)
}

// memoryDispatch runs one request against an engine.
func (e *MemoryEngine) memoryDispatch(ctx context.Context, path string, body []byte) (any, error) {
	if e == nil {
		return nil, errors.New("记忆引擎未启动")
	}
	ctx = contextOrBackground(ctx)
	switch path {
	case "/memory/add":
		return dispatchJSON(body, func(in MemoryAddInput) (MemoryAddResult, error) { return e.AddMemory(ctx, in) })
	case "/memory/context":
		return dispatchJSON(body, func(in ContextInput) (MemoryContextResult, error) { return e.ContextForSessionWithContext(ctx, in) })
	case "/memory/route-topics":
		return dispatchJSON(body, func(in TopicRouteInput) (TopicRouteResult, error) { return e.RouteTopics(ctx, in) })
	case "/memory/topic":
		return dispatchJSON(body, func(in TopicManageInput) (TopicManageResult, error) { return e.ManageTopic(ctx, in) })
	case "/memory/recall":
		return dispatchStrictJSON(body, "召回参数不是有效的 JSON 对象", func(in MemoryRecallInput) (MemoryRecallResult, error) { return e.Recall(ctx, in) })
	case "/memory/read":
		return dispatchJSON(body, func(in struct {
			Target string `json:"target"`
		}) (MemoryReadResult, error) {
			return e.ReadWithContext(ctx, in.Target)
		})
	case "/memory/consolidate":
		return dispatchJSON(body, func(in ConsolidateInput) (ConsolidateReport, error) { return e.RunConsolidateOnce(ctx, in) })
	case "/memory/ingest-turn":
		return dispatchJSON(body, func(in IngestTurnInput) (IngestTurnResult, error) { return e.IngestTurn(ctx, in) })

	}
	return nil, fmt.Errorf("未知的记忆接口 %s", path)
}

func contextOrBackground(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// RegisterHTTPHandlers mounts the memory surface onto an HTTP mux served over
// durad's private Unix socket. Only POST is accepted: every endpoint can write.
func (e *MemoryEngine) RegisterHTTPHandlers(mux *http.ServeMux) {
	registerMemoryHandlers(mux, e)
}

// registerMemoryHandlers puts the memory surface on the daemon's private socket.
// Only POST is accepted: every one of these can write.
func registerMemoryHandlers(mux *http.ServeMux, engine *MemoryEngine) {
	handler := func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			http.Error(w, "请求过大", http.StatusRequestEntityTooLarge)
			return
		}
		value, err := engine.memoryDispatch(r.Context(), r.URL.Path, body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, value)
	}
	for _, prefix := range memoryPathPrefixes {
		mux.HandleFunc("POST "+prefix, handler)
	}
}

// memoryAccess is how the CLI, hook, and MCP server reach memory: through
// durad's dedicated memory.sock when it is up, else through an exclusive-locked
// private engine of their own, so offline `dura memory add` works safely with
// zero concurrent direct-open against a live durad daemon.
type memoryAccess struct {
	engine *MemoryEngine
	store  *Store
	lock   *WriterLock
	socket string
}

const (
	offlineLockRetryBudget = 1500 * time.Millisecond
	offlineLockRetryStep   = 25 * time.Millisecond
)

func openMemoryAccess() (*memoryAccess, error) {
	root, err := dataRoot()
	if err != nil {
		return nil, err
	}
	if socket, ok := runningSocketIn(root); ok {
		return &memoryAccess{socket: socket}, nil
	}
	deadline := time.Now().Add(offlineLockRetryBudget)
	var lock *WriterLock
	for {
		lock, err = AcquireWriterLock(root)
		if err == nil {
			break
		}
		if !errors.Is(err, ErrWriterLocked) {
			return nil, err
		}
		// Another process (likely durad starting up or shutting down, or a
		// peer offline CLI) holds memory-writer.lock. Re-probe memory.sock
		// before retrying; never concurrently direct-open memory.db.
		if socket, ok := runningSocketIn(root); ok {
			return &memoryAccess{socket: socket}, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("无法离线直开记忆库（durad 或另一进程正持有 %s 且 %s 不可达）：%w",
				WriterLockPath(root), DefaultMemorySocketPath(root), ErrWriterLocked)
		}
		time.Sleep(offlineLockRetryStep)
	}
	// Re-probe memory.sock while holding memory-writer.lock to close any race
	// window where durad became reachable before we obtained the lock.
	if socket, ok := runningSocketIn(root); ok {
		if err := lock.Release(); err != nil {
			return nil, fmt.Errorf("释放离线记忆写锁: %w", err)
		}
		return &memoryAccess{socket: socket}, nil
	}
	memRoot, err := memoryRoot()
	if err != nil {
		return nil, errors.Join(err, lock.Release())
	}
	cfg, err := LoadConfig(root)
	if err != nil {
		return nil, errors.Join(err, lock.Release())
	}
	cfg.DataDir = root
	cfg.MemoryDir = memRoot
	cfg.DBPath = storePath(root)
	cfg.SocketPath = DefaultMemorySocketPath(root)
	if strings.TrimSpace(cfg.JevEndpoint) == "" {
		if strings.TrimSpace(cfg.APIBaseURL) != "" {
			cfg.JevEndpoint = jevEndpointOf(cfg.APIBaseURL)
		} else {
			cfg.JevEndpoint = jevEndpoint
		}
	}
	store, files, err := openMemory(memRoot, cfg.DBPath)
	if err != nil {
		return nil, errors.Join(err, lock.Release())
	}
	engine := newMemoryEngine(store, files, memRoot, cfg)
	return &memoryAccess{engine: engine, store: store, lock: lock}, nil
}

func (m *memoryAccess) close() {
	if m == nil {
		return
	}
	if m.store != nil {
		if err := m.store.close(); err != nil {
			slog.Warn("关闭离线记忆数据库失败", "error", err)
		}
		m.store = nil
	}
	if m.lock != nil {
		if err := m.lock.Release(); err != nil {
			slog.Warn("释放离线记忆写锁失败", "path", m.lock.Path(), "error", err)
		}
		m.lock = nil
	}
}

// runningSocket reports whether durad is serving the dedicated memory socket.
func runningSocket() (string, bool) {
	root, err := dataRoot()
	if err != nil {
		return "", false
	}
	return runningSocketIn(root)
}

func runningSocketIn(root string) (string, bool) {
	path := DefaultMemorySocketPath(root)
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSocket == 0 {
		return "", false
	}
	conn, err := net.DialTimeout("unix", path, 300*time.Millisecond)
	if err != nil {
		return "", false
	}
	_ = conn.Close()
	return path, true
}

// call runs one request and decodes the reply into out.
func (m *memoryAccess) call(ctx context.Context, path string, in any, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	var raw []byte
	if m.engine != nil {
		value, err := m.engine.memoryDispatch(ctx, path, body)
		if err != nil {
			return err
		}
		if raw, err = json.Marshal(value); err != nil {
			return err
		}
	} else if raw, err = m.socketCall(ctx, path, body); err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}

// socketCall posts to the app's socket and returns the JSON reply.
func (m *memoryAccess) socketCall(ctx context.Context, path string, body []byte) ([]byte, error) {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "unix", m.socket)
		},
	}
	defer transport.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://dura"+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	timeout := socketCallTimeout(path)
	resp, err := (&http.Client{Transport: transport, Timeout: timeout, CheckRedirect: denyRedirect}).Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || os.IsTimeout(err) {
			return nil, fmt.Errorf("dura 请求超时（%s，等待超过 %s）", path, timeout)
		}
		return nil, errors.New("dura 后台已退出，请重试")
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		message := strings.TrimSpace(string(data))
		if message == "" {
			message = fmt.Sprintf("Dura 返回 HTTP %d", resp.StatusCode)
		}
		return nil, errors.New(message)
	}
	return data, nil
}

// socketCallTimeout chooses the HTTP-over-Unix-socket client timeout per route.
// Consolidation (35m > consolidateRunTimeout=30m) and topic LLM merge wait on a
// model and can take minutes; every other call is a fast local read/write.
func socketCallTimeout(path string) time.Duration {
	switch path {
	case "/memory/consolidate":
		return 35 * time.Minute
	case "/memory/topic":
		return 5 * time.Minute
	default:
		return 30 * time.Second
	}
}
