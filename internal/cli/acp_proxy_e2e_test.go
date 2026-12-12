package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/internal/memoryhost"
)

func shortCLITempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "dura-cli-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

type fakeTimeoutErr struct{}

func (fakeTimeoutErr) Error() string   { return "i/o timeout" }
func (fakeTimeoutErr) Timeout() bool   { return true }
func (fakeTimeoutErr) Temporary() bool { return true }

type simpleTestProvider struct{}

func (simpleTestProvider) Stream(_ context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	blk := agent.Block{Type: "text", Text: "proxied-ok"}
	if emit != nil {
		_ = emit(blk)
	}
	return agent.Reply{Content: []agent.Block{blk}, StopReason: "stop"}, nil
}

// E2E-5E: dura-acp proxy error semantics (no standalone fallback) + durad status --json & durad logs CLI.
func TestE2E5_DuraACPProxyFallbackErrorSemanticsAndDuradCLI(t *testing.T) {
	ctx := context.Background()

	// 1. Live durad: dura-acp proxies stdio <-> acp.sock AND `durad status --json` + `durad logs` work!
	t.Run("live_proxy_and_durad_cli_status_logs", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		root := shortCLITempDir(t)
		dataDir := filepath.Join(root, "data")
		workDir := filepath.Join(root, "work")
		if err := os.MkdirAll(workDir, 0o700); err != nil {
			t.Fatal(err)
		}

		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            dataDir,
			OpenMemoryHost:     memoryhost.Opener(memoryhost.Options{MemoryDir: filepath.Join(root, "mem")}),
			HomeDir:            filepath.Join(root, "home"),
			DefaultCWD:         workDir,
			Model:              "test-model",
			SessionFactory:     daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{Provider: simpleTestProvider{}, Model: "test-model", DefaultSandboxMode: "danger-full-access"}),
			DisableMemoryLoops: true,
			TickInterval:       25 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		// Proxy dura-acp through RunExecutable("dura-acp", ...)
		inR, inW, _ := os.Pipe()
		outR, outW, _ := os.Pipe()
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
		})

		_, _ = inW.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1}}` + "\n"))
		sc := bufio.NewScanner(outR)
		if !sc.Scan() {
			t.Fatalf("proxy EOF: %v (stderr=%s)", sc.Err(), stderr.String())
		}
		var initFrame map[string]any
		if err := json.Unmarshal(sc.Bytes(), &initFrame); err != nil {
			t.Fatal(err)
		}
		info := initFrame["result"].(map[string]any)["agentInfo"].(map[string]any)
		if info["name"] != "durad" {
			t.Fatalf("expected proxied agentInfo.name=durad, got %+v", info)
		}
		_ = inW.Close()
		if err := <-done; err != nil {
			t.Fatalf("clean EOF proxy returned error: %v", err)
		}

		// Verify `durad status --json` via RunExecutable("durad", ...)
		statusFile, err := os.CreateTemp(root, "status-*")
		if err != nil {
			t.Fatal(err)
		}
		if err := RunExecutable(ctx, "durad", []string{"status", "--json", "--data-dir", dataDir}, nil, statusFile, &stderr); err != nil {
			t.Fatalf("durad status --json: %v", err)
		}
		_ = statusFile.Close()
		rawStatus, _ := os.ReadFile(statusFile.Name())
		var st daemon.StatusResponse
		if err := json.Unmarshal(rawStatus, &st); err != nil {
			t.Fatalf("parse status JSON %q: %v", string(rawStatus), err)
		}
		if !st.WriterLockHeld || st.DataDir != dataDir {
			t.Fatalf("unexpected durad status JSON: %+v", st)
		}

		var memStatus struct {
			ActiveRevisions *int `json:"activeRevisions"`
		}
		if err := json.Unmarshal(st.Memory, &memStatus); err != nil || memStatus.ActiveRevisions == nil || *memStatus.ActiveRevisions != 0 {
			t.Fatalf("unexpected durad memory status JSON: %s, %v", st.Memory, err)
		}

		// Verify `durad logs --tail 10 --component daemon` via RunExecutable("durad", ...)
		logsFile, err := os.CreateTemp(root, "logs-*")
		if err != nil {
			t.Fatal(err)
		}
		if err := RunExecutable(ctx, "durad", []string{"logs", "--tail", "10", "--component", "daemon", "--data-dir", dataDir}, nil, logsFile, &stderr); err != nil {
			t.Fatalf("durad logs: %v", err)
		}
		_ = logsFile.Close()
		rawLogs, _ := os.ReadFile(logsFile.Name())
		if !strings.Contains(string(rawLogs), "[daemon/started]") {
			t.Fatalf("expected [daemon/started] in durad logs output, got %q", string(rawLogs))
		}
	})

	// 2. ENOENT -> explicit error with socket path, underlying error, and durad startup hint.
	t.Run("enoent_returns_explicit_error_with_hint", func(t *testing.T) {
		missing := filepath.Join(shortCLITempDir(t), "acp.sock")
		err := proxyACPToDaemon(ctx, missing, 200*time.Millisecond, strings.NewReader(""), &bytes.Buffer{})
		if err == nil {
			t.Fatalf("ENOENT: expected non-nil error, got nil")
		}
		if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("ENOENT: expected underlying ENOENT/ErrNotExist, got %v", err)
		}
		if !strings.Contains(err.Error(), missing) || !strings.Contains(err.Error(), "durad") {
			t.Fatalf("ENOENT: expected socket path and durad hint in error, got %q", err.Error())
		}
	})

	// 3. ECONNREFUSED (stale socket with no listener) -> explicit error with socket path and hint.
	t.Run("econnrefused_returns_explicit_error_with_hint", func(t *testing.T) {
		sockPath := filepath.Join(shortCLITempDir(t), "acp.sock")
		lis, err := net.Listen("unix", sockPath)
		if err != nil {
			t.Fatal(err)
		}
		lis.(*net.UnixListener).SetUnlinkOnClose(false)
		_ = lis.Close()

		err = proxyACPToDaemon(ctx, sockPath, 200*time.Millisecond, strings.NewReader(""), &bytes.Buffer{})
		if err == nil {
			t.Fatalf("ECONNREFUSED: expected non-nil error, got nil")
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("ECONNREFUSED: expected underlying ECONNREFUSED, got %v", err)
		}
		if !strings.Contains(err.Error(), sockPath) || !strings.Contains(err.Error(), "durad") {
			t.Fatalf("ECONNREFUSED: expected socket path and durad hint in error, got %q", err.Error())
		}
	})

	// 4. EACCES -> fails loudly with EACCES.
	t.Run("eacces_fails_loudly", func(t *testing.T) {
		origDial := acpProxyDial
		t.Cleanup(func() { acpProxyDial = origDial })
		acpProxyDial = func(_ context.Context, _ string, _ time.Duration) (net.Conn, error) {
			return nil, &os.PathError{Op: "connect", Path: "acp.sock", Err: syscall.EACCES}
		}
		err := proxyACPToDaemon(ctx, "/tmp/acp.sock", 200*time.Millisecond, strings.NewReader(""), &bytes.Buffer{})
		if !errors.Is(err, syscall.EACCES) {
			t.Fatalf("EACCES: got err=%v, want EACCES", err)
		}
	})

	// 5. Dial timeout -> fails loudly.
	t.Run("timeout_fails_loudly", func(t *testing.T) {
		origDial := acpProxyDial
		t.Cleanup(func() { acpProxyDial = origDial })
		acpProxyDial = func(_ context.Context, _ string, _ time.Duration) (net.Conn, error) {
			return nil, fakeTimeoutErr{}
		}
		err := proxyACPToDaemon(ctx, "/tmp/acp.sock", 50*time.Millisecond, strings.NewReader(""), &bytes.Buffer{})
		if err == nil {
			t.Fatalf("timeout: expected non-nil err")
		}
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Fatalf("timeout: expected timeout error, got %v", err)
		}
	})

	// 6. Mid-stream daemon disconnect (before client EOF) -> fails loudly.
	t.Run("mid_stream_disconnect_fails_loudly", func(t *testing.T) {
		sockPath := filepath.Join(shortCLITempDir(t), "acp.sock")
		lis, err := net.Listen("unix", sockPath)
		if err != nil {
			t.Fatal(err)
		}
		defer lis.Close()

		go func() {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			buf := make([]byte, 256)
			_, _ = conn.Read(buf)
			_, _ = conn.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}` + "\n"))
			_ = conn.Close()
		}()

		inR, inW, _ := os.Pipe()
		defer inW.Close()
		defer inR.Close()
		_, _ = inW.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}` + "\n"))
		var out bytes.Buffer
		proxyErr := proxyACPToDaemon(ctx, sockPath, 500*time.Millisecond, inR, &out)
		if proxyErr == nil || !strings.Contains(proxyErr.Error(), "mid-stream") {
			t.Fatalf("mid-stream disconnect: got err=%v, want mid-stream error", proxyErr)
		}
	})

	// 7. dura-acp dedicated option parsing rejects flags that cannot be forwarded over acp.sock.
	t.Run("rejects_unforwardable_client_flags_and_missing_data_dir", func(t *testing.T) {
		for _, badArgs := range [][]string{
			{"--offline"},
			{"--no-tools"},
			{"--model", "local/mock-model"},
			{"--standalone"},
			{"unexpected-positional"},
		} {
			var stderr bytes.Buffer
			err := RunExecutable(ctx, "dura-acp", badArgs, nil, nil, &stderr)
			if err == nil {
				t.Fatalf("dura-acp %v: expected error, got nil", badArgs)
			}
		}

		// --version succeeds cleanly without contacting durad.
		verFile, err := os.CreateTemp(shortCLITempDir(t), "ver-*")
		if err != nil {
			t.Fatal(err)
		}
		if err := RunExecutable(ctx, "dura-acp", []string{"--version"}, nil, verFile, &bytes.Buffer{}); err != nil {
			t.Fatalf("dura-acp --version: %v", err)
		}
		_ = verFile.Close()
		verBytes, _ := os.ReadFile(verFile.Name())
		if !strings.HasPrefix(string(verBytes), "dura-acp ") {
			t.Fatalf("unexpected --version output: %q", string(verBytes))
		}

		// resolveDaemonDataDir failure surfaces explicitly.
		t.Setenv("DURA_DATA_DIR", "")
		t.Setenv("HOME", "")
		t.Setenv("XDG_CONFIG_HOME", "")
		err = RunExecutable(ctx, "dura-acp", nil, nil, nil, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), "resolve daemon data dir") {
			t.Fatalf("expected resolve daemon data dir error, got %v", err)
		}
	})
}
