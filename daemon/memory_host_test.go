package daemon_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
)

func TestDaemonWithoutMemoryHost(t *testing.T) {
	prov := &cwScriptedProvider{}
	d, cwd := startSlashTestDaemon(t, prov, "read-only", false)
	status, err := daemon.FetchStatus(t.Context(), d.DataDir())
	if err != nil || status.WriterLockHeld || status.Memory != nil || status.MemoryActiveRevisions() != 0 {
		t.Fatalf("status without memory = %+v, %v", status, err)
	}
	for _, name := range []string{"memory.db", "memory-writer.lock"} {
		if _, err := os.Stat(filepath.Join(d.DataDir(), name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s should be absent, stat error = %v", name, err)
		}
	}

	client := dialSlashACPClient(t, d.ACPSocketPath())
	defer client.close()
	_, _ = client.call("initialize", map[string]any{"protocolVersion": 1})
	id := client.newSession(cwd)
	response, _, _ := client.promptText(id, "/recall previous decision")
	failure, ok := response["error"].(map[string]any)
	if !ok || failure["message"] != "memory engine is not available" {
		t.Fatalf("/recall without memory = %v", response)
	}
}

type stubMemoryHost struct {
	sink    func(daemon.MemoryEvent)
	started chan struct{}
	stopped chan struct{}
	close   func() error
}

func (h *stubMemoryHost) WriterLockHeld() bool                       { return true }
func (h *stubMemoryHost) SetEventSink(sink func(daemon.MemoryEvent)) { h.sink = sink }
func (h *stubMemoryHost) RegisterHTTPHandlers(mux *http.ServeMux) {
	mux.HandleFunc("GET /memory/test", func(w http.ResponseWriter, _ *http.Request) {
		h.sink(daemon.MemoryEvent{Component: "memory-test", Kind: "ping", Message: "bridged", Err: "detail"})
		w.WriteHeader(http.StatusNoContent)
	})
}
func (h *stubMemoryHost) RunBackgroundLoop(ctx context.Context) {
	close(h.started)
	<-ctx.Done()
	close(h.stopped)
}
func (h *stubMemoryHost) StatusSnapshot() (json.RawMessage, error) {
	return json.RawMessage(`{"activeRevisions":17,"memoryDir":"test"}`), nil
}
func (h *stubMemoryHost) ReadOnlyTools(string) []agent.Tool { return nil }
func (h *stubMemoryHost) Close() error                      { return h.close() }

func TestDaemonMemoryHostLifecycle(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dir := shortTempDir(t)
	host := &stubMemoryHost{started: make(chan struct{}), stopped: make(chan struct{})}
	cfg := daemon.Config{
		DataDir: dir,
		OpenMemoryHost: func(ctx context.Context, dataDir string) (daemon.MemoryHost, error) {
			if dataDir != dir {
				t.Errorf("memory opener dataDir = %q, want %q", dataDir, dir)
			}
			_, err := daemon.Start(ctx, daemon.Config{DataDir: dir})
			if !errors.Is(err, daemon.ErrDaemonAlreadyRunning) {
				t.Errorf("durad.lock unavailable at memory open: %v", err)
			}
			if _, err := os.Stat(filepath.Join(dir, daemon.DaemonDBFilename)); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("daemon.db should open after memory host: %v", err)
			}
			return host, nil
		},
	}
	d, err := daemon.Start(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	closeFailure := errors.New("memory host close failure")
	closeCalls := 0
	host.close = func() error {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		closeCalls++
		select {
		case <-host.stopped:
		default:
			t.Error("memory host closed before its loop stopped")
		}
		for _, sock := range []string{d.DaemonSocketPath(), d.ACPSocketPath()} {
			if _, err := os.Stat(sock); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("socket %q should be removed before memory close: %v", sock, err)
			}
		}
		if _, err := d.Store().ListDaemonEvents(cleanupCtx, 1, "daemon"); err != nil {
			t.Errorf("daemon store closed before memory host: %v", err)
		}
		if _, err := daemon.Start(cleanupCtx, daemon.Config{DataDir: dir}); !errors.Is(err, daemon.ErrDaemonAlreadyRunning) {
			t.Errorf("durad.lock released before memory host: %v", err)
		}
		return closeFailure
	}
	t.Cleanup(func() {
		if err := d.Close(); !errors.Is(err, closeFailure) || closeCalls != 1 {
			t.Errorf("repeated Close = %v, host calls = %d", err, closeCalls)
		}
	})
	select {
	case <-host.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	status, err := daemon.FetchStatus(ctx, dir)
	if err != nil || !status.WriterLockHeld || status.MemoryActiveRevisions() != 17 ||
		string(status.Memory) != `{"activeRevisions":17,"memoryDir":"test"}` {
		t.Fatalf("memory status = %+v, %v", status, err)
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", d.DaemonSocketPath())
	}}
	defer transport.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://unix/memory/test", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("memory handler response = %s", resp.Status)
	}
	events, err := daemon.FetchLogs(ctx, dir, 1, "memory-test")
	if err != nil || len(events) != 1 || events[0].Kind != "ping" || events[0].Message != "bridged" || events[0].Error != "detail" {
		t.Fatalf("bridged event = %+v, %v", events, err)
	}
	if err := d.Close(); !errors.Is(err, closeFailure) {
		t.Fatalf("Close = %v, want host error", err)
	}
}

func TestDaemonMemoryHostStartupRollback(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := shortTempDir(t)
	acpPath := daemon.DefaultACPSocketPath(dir)
	if err := os.Mkdir(acpPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(acpPath, "entry"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir: dir,
		OpenMemoryHost: func(context.Context, string) (daemon.MemoryHost, error) {
			return &stubMemoryHost{close: func() error { return io.ErrUnexpectedEOF }}, nil
		},
	})
	var pathErr *os.PathError
	if d != nil || !errors.Is(err, io.ErrUnexpectedEOF) || !errors.As(err, &pathErr) || pathErr.Path != acpPath {
		t.Fatalf("Start = %v, %v, want both bind and host-close errors", d, err)
	}
	for _, path := range []string{daemon.DefaultDaemonSocketPath(dir), filepath.Join(dir, daemon.DaemonLockFilename)} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("startup leaked %q, stat error = %v", path, err)
		}
	}
}
