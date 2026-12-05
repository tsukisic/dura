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

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/daemon"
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

// E2E-5E: dura-acp proxy fallback & error semantics + durad status --json & durad logs CLI.
func TestE2E5_DuraACPProxyFallbackErrorSemanticsAndDuradCLI(t *testing.T) {
	ctx := context.Background()

	// 1. Live durad: dura-acp proxies stdio <-> acp.sock AND `durad status --json` + `durad logs` work!
	t.Run("live_proxy_and_durad_cli_status_logs", func(t *testing.T) {
		root := shortCLITempDir(t)
		dataDir := filepath.Join(root, "data")
		memDir := filepath.Join(root, "mem")
		workDir := filepath.Join(root, "work")
		if err := os.MkdirAll(workDir, 0o700); err != nil {
			t.Fatal(err)
		}

		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            dataDir,
			MemoryDir:          memDir,
			HomeDir:            filepath.Join(root, "home"),
			DefaultCWD:         workDir,
			Model:              "test-model",
			SessionFactory:     daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{Provider: simpleTestProvider{}, Model: "test-model", DefaultExecMode: "host"}),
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

	// 2. ENOENT -> fallback = true, err = nil
	t.Run("enoent_falls_back_to_standalone", func(t *testing.T) {
		missing := filepath.Join(shortCLITempDir(t), "acp.sock")
		fallback, err := proxyACPToDaemon(ctx, missing, 200*time.Millisecond, strings.NewReader(""), &bytes.Buffer{})
		if err != nil || !fallback {
			t.Fatalf("ENOENT: got fallback=%v err=%v, want fallback=true err=nil", fallback, err)
		}
	})

	// 3. ECONNREFUSED (stale socket with no listener) -> fallback = true, err = nil
	t.Run("econnrefused_falls_back_to_standalone", func(t *testing.T) {
		sockPath := filepath.Join(shortCLITempDir(t), "acp.sock")
		lis, err := net.Listen("unix", sockPath)
		if err != nil {
			t.Fatal(err)
		}
		// Keep the socket file on disk after closing listener by unlinking false via UnixListener.SetUnlinkOnClose(false).
		lis.(*net.UnixListener).SetUnlinkOnClose(false)
		_ = lis.Close()

		fallback, err := proxyACPToDaemon(ctx, sockPath, 200*time.Millisecond, strings.NewReader(""), &bytes.Buffer{})
		if err != nil || !fallback {
			t.Fatalf("ECONNREFUSED: got fallback=%v err=%v, want fallback=true err=nil", fallback, err)
		}
	})

	// 4. EACCES -> MUST fail loudly (fallback = false, err != nil)
	t.Run("eacces_fails_loudly_no_fallback", func(t *testing.T) {
		origDial := acpProxyDial
		t.Cleanup(func() { acpProxyDial = origDial })
		acpProxyDial = func(_ context.Context, _ string, _ time.Duration) (net.Conn, error) {
			return nil, &os.PathError{Op: "connect", Path: "acp.sock", Err: syscall.EACCES}
		}
		fallback, err := proxyACPToDaemon(ctx, "/tmp/acp.sock", 200*time.Millisecond, strings.NewReader(""), &bytes.Buffer{})
		if fallback || !errors.Is(err, syscall.EACCES) {
			t.Fatalf("EACCES: got fallback=%v err=%v, want fallback=false EACCES", fallback, err)
		}
	})

	// 5. Dial timeout -> MUST fail loudly (fallback = false, err != nil)
	t.Run("timeout_fails_loudly_no_fallback", func(t *testing.T) {
		origDial := acpProxyDial
		t.Cleanup(func() { acpProxyDial = origDial })
		acpProxyDial = func(_ context.Context, _ string, _ time.Duration) (net.Conn, error) {
			return nil, fakeTimeoutErr{}
		}
		fallback, err := proxyACPToDaemon(ctx, "/tmp/acp.sock", 50*time.Millisecond, strings.NewReader(""), &bytes.Buffer{})
		if fallback || err == nil {
			t.Fatalf("timeout: got fallback=%v err=%v, want fallback=false non-nil err", fallback, err)
		}
	})

	// 6. Mid-stream daemon disconnect (before client EOF) -> MUST fail loudly (fallback = false, err != nil)
	t.Run("mid_stream_disconnect_fails_loudly_no_fallback", func(t *testing.T) {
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
			// Read first line, write one byte/line, then abruptly close socket mid-stream!
			buf := make([]byte, 256)
			_, _ = conn.Read(buf)
			_, _ = conn.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}` + "\n"))
			_ = conn.Close()
		}()

		inR, inW, _ := os.Pipe()
		defer inW.Close()
		defer inR.Close()
		_, _ = inW.Write([]byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}` + "\n"))
		// Keep inW OPEN (client has NOT reached EOF!) so server close is a mid-stream disconnect.
		var out bytes.Buffer
		fallback, proxyErr := proxyACPToDaemon(ctx, sockPath, 500*time.Millisecond, inR, &out)
		if fallback || proxyErr == nil || !strings.Contains(proxyErr.Error(), "mid-stream") {
			t.Fatalf("mid-stream disconnect: got fallback=%v err=%v, want fallback=false mid-stream error", fallback, proxyErr)
		}
	})
}
