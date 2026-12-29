package daemon_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/internal/memoryhost"
	"github.com/tsukisic/dura/memory"
)

func runMemoryCLI(t *testing.T, args ...string) string {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if err := memory.RunMemoryCLI(t.Context(), args, &stdout, &stderr); err != nil {
		t.Fatalf("memory CLI %v: %v (stderr=%s)", args, err, stderr.String())
	}
	return stdout.String()
}

// Scenario A: durad --no-memory (OpenMemoryHost nil) must not bind
// memory.sock, must not hold memory-writer.lock, and offline memory CLI must
// fall back to the writer lock and succeed instead of hitting a 404 socket.
func TestDaemonWithoutMemoryHostLeavesMemorySocketOffline(t *testing.T) {
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")
	t.Setenv("HOME", filepath.Join(root, "home"))
	t.Setenv("DURA_HOME", filepath.Join(root, "home"))
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", memDir)
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatalf("MkdirAll(dataDir): %v", err)
	}
	memSock := daemon.DefaultMemorySocketPath(dataDir)
	stale, err := net.Listen("unix", memSock)
	if err != nil {
		t.Fatalf("create stale memory.sock: %v", err)
	}
	if unix, ok := stale.(*net.UnixListener); ok {
		unix.SetUnlinkOnClose(false)
	}
	if err := stale.Close(); err != nil {
		t.Fatalf("close stale listener: %v", err)
	}
	if info, err := os.Lstat(memSock); err != nil || info.Mode()&os.ModeSocket == 0 {
		t.Fatalf("expected stale socket before Start, info=%v err=%v", info, err)
	}

	d, err := daemon.Start(t.Context(), daemon.Config{
		DataDir:            dataDir,
		HomeDir:            filepath.Join(root, "home"),
		DefaultCWD:         root,
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("daemon.Close: %v", err)
		}
	}()

	for _, sock := range []string{d.DaemonSocketPath(), d.ACPSocketPath()} {
		if info, err := os.Stat(sock); err != nil || info.Mode()&os.ModeSocket == 0 {
			t.Fatalf("expected socket %s, stat=%v err=%v", sock, info, err)
		}
	}
	if d.MemorySocketPath() != "" {
		t.Fatalf("MemorySocketPath() = %q, want empty", d.MemorySocketPath())
	}
	if _, err := os.Stat(memSock); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("memory.sock should be absent without memory host, stat err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "memory.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("memory.db should be absent before offline CLI, stat err=%v", err)
	}
	if lock, err := memory.AcquireWriterLock(dataDir); err != nil {
		t.Fatalf("writer lock unexpectedly held without memory host: %v", err)
	} else if err := lock.Release(); err != nil {
		t.Fatalf("release writer lock: %v", err)
	}
	status, err := daemon.FetchStatus(t.Context(), dataDir)
	if err != nil {
		t.Fatalf("FetchStatus: %v", err)
	}
	if status.WriterLockHeld || status.MemorySocket != "" || status.Memory != nil {
		t.Fatalf("unexpected status without memory host: %+v", status)
	}

	addOutput := runMemoryCLI(t, "add", "--text", "offline-no404-token 离线写入", "--scope", "global")
	var added memory.MemoryAddResult
	if err := json.Unmarshal([]byte(addOutput), &added); err != nil || added.ID == "" {
		t.Fatalf("offline add = %q, %v", addOutput, err)
	}
	recallOutput := runMemoryCLI(t, "recall", "--query", "offline-no404-token", "--scope", "global")
	var recalled memory.MemoryRecallResult
	if err := json.Unmarshal([]byte(recallOutput), &recalled); err != nil || len(recalled.Hits) == 0 {
		t.Fatalf("offline recall = %q, %v", recallOutput, err)
	}
	if !strings.Contains(recallOutput, "offline-no404-token") {
		t.Fatalf("offline recall missed added memory: %s", recallOutput)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "memory.db")); err != nil {
		t.Fatalf("offline CLI did not create memory.db: %v", err)
	}
}

// Scenario B: default durad with memory host serves memory.sock, memory CLI
// routes through that socket while durad owns memory-writer.lock, and Close
// removes memory.sock and releases the lock.
func TestDaemonWithMemoryHostServesDedicatedMemorySocket(t *testing.T) {
	root := shortTempDir(t)
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")
	t.Setenv("HOME", filepath.Join(root, "home"))
	t.Setenv("DURA_HOME", filepath.Join(root, "home"))
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", memDir)

	d, err := daemon.Start(t.Context(), daemon.Config{
		DataDir:            dataDir,
		HomeDir:            filepath.Join(root, "home"),
		DefaultCWD:         root,
		OpenMemoryHost:     memoryhost.Opener(memoryhost.Options{MemoryDir: memDir}),
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("daemon.Close: %v", err)
		}
	}()

	memSock := daemon.DefaultMemorySocketPath(dataDir)
	if got := d.MemorySocketPath(); got != memSock {
		t.Fatalf("MemorySocketPath() = %q, want %q", got, memSock)
	}
	info, err := os.Stat(memSock)
	if err != nil {
		t.Fatalf("stat memory.sock: %v", err)
	}
	if info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != 0o600 {
		t.Fatalf("memory.sock mode = %v, want 0600 socket", info.Mode())
	}
	status, err := daemon.FetchStatus(t.Context(), dataDir)
	if err != nil {
		t.Fatalf("FetchStatus: %v", err)
	}
	if status.MemorySocket != memSock || !status.WriterLockHeld {
		t.Fatalf("unexpected status with memory host: %+v", status)
	}
	var memStatus struct {
		SocketPath string `json:"socketPath"`
	}
	if err := json.Unmarshal(status.Memory, &memStatus); err != nil || memStatus.SocketPath != memSock {
		t.Fatalf("memory status socketPath = %q (err=%v), want %q; raw=%s", memStatus.SocketPath, err, memSock, status.Memory)
	}
	if _, err := memory.AcquireWriterLock(dataDir); !errors.Is(err, memory.ErrWriterLocked) {
		t.Fatalf("writer lock should be held by daemon, got %v", err)
	}

	addOutput := runMemoryCLI(t, "add", "--text", "socket-route-token 在线写入", "--scope", "global")
	var added memory.MemoryAddResult
	if err := json.Unmarshal([]byte(addOutput), &added); err != nil || added.ID == "" {
		t.Fatalf("socket add = %q, %v", addOutput, err)
	}
	recallOutput := runMemoryCLI(t, "recall", "--query", "socket-route-token", "--scope", "global")
	var recalled memory.MemoryRecallResult
	if err := json.Unmarshal([]byte(recallOutput), &recalled); err != nil || len(recalled.Hits) == 0 {
		t.Fatalf("socket recall = %q, %v", recallOutput, err)
	}
	if !strings.Contains(recallOutput, "socket-route-token") {
		t.Fatalf("socket recall missed added memory: %s", recallOutput)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("daemon.Close: %v", err)
	}
	if _, err := os.Stat(memSock); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("memory.sock should be removed on Close, stat err=%v", err)
	}
	lock, err := memory.AcquireWriterLock(dataDir)
	if err != nil {
		t.Fatalf("writer lock should be released after Close: %v", err)
	}
	if err := lock.Release(); err != nil {
		t.Fatalf("release writer lock: %v", err)
	}
}
