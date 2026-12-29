package daemoncli

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/internal/duraenv"
	"github.com/tsukisic/dura/memory"
)

func TestParseRunFlagsNoMemory(t *testing.T) {
	var stderr bytes.Buffer
	opts, err := parseRunFlags(nil, &stderr)
	if err != nil {
		t.Fatalf("parse default: %v", err)
	}
	if opts.noMemory {
		t.Fatal("no-memory should default to false")
	}
	opts, err = parseRunFlags([]string{"--no-memory"}, &stderr)
	if err != nil {
		t.Fatalf("parse --no-memory: %v", err)
	}
	if !opts.noMemory {
		t.Fatal("--no-memory did not bind to true")
	}
	opts, err = parseRunFlags([]string{"--no-memory=false"}, &stderr)
	if err != nil {
		t.Fatalf("parse --no-memory=false: %v", err)
	}
	if opts.noMemory {
		t.Fatal("--no-memory=false did not bind to false")
	}
}

func TestRunDaemonNoMemoryFlagDisablesMemorySocket(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "dura-dcli-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	dataDir := filepath.Join(root, "data")
	t.Setenv("HOME", filepath.Join(root, "home"))
	t.Setenv("DURA_HOME", filepath.Join(root, "home"))
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", filepath.Join(root, "mem"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stdout, stderr bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- RunDaemon(ctx, []string{"--no-memory", "--data-dir", dataDir, "--tick", "20ms"}, &stdout, &stderr)
	}()

	deadline := time.Now().Add(5 * time.Second)
	var status daemon.StatusResponse
	for {
		status, err = daemon.FetchStatus(ctx, dataDir)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("durad did not start: %v (stderr=%s)", err, stderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if status.MemorySocket != "" || status.WriterLockHeld {
		t.Fatalf("status with --no-memory = %+v", status)
	}
	if _, err := os.Stat(daemon.DefaultMemorySocketPath(dataDir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("memory.sock should be absent with --no-memory, stat err=%v", err)
	}
	if lock, err := memory.AcquireWriterLock(dataDir); err != nil {
		t.Fatalf("writer lock should be free with --no-memory: %v", err)
	} else if err := lock.Release(); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunDaemon returned %v (stderr=%s)", err, stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunDaemon did not stop after context cancel")
	}
	if !bytes.Contains(stdout.Bytes(), []byte("memory disabled")) {
		t.Fatalf("startup log did not report disabled memory: %q", stdout.String())
	}
}

func TestRunVersionShortFlagAndRejectExtraPositionalArgs(t *testing.T) {
	var out, stderr bytes.Buffer
	if err := Run(t.Context(), []string{"-v"}, &out, &stderr); err != nil {
		t.Fatalf("durad -v: %v", err)
	}
	if got, want := out.String(), "durad "+duraenv.BuildVersion()+"\n"; got != want {
		t.Fatalf("durad -v output = %q, want %q", got, want)
	}
	for _, args := range [][]string{
		{"--data-dir", "/tmp/x", "status"},
		{"run", "extra"},
	} {
		out.Reset()
		stderr.Reset()
		err := Run(t.Context(), args, &out, &stderr)
		if err == nil || !strings.Contains(err.Error(), "durad <subcommand> [flags]") {
			t.Fatalf("durad %v error = %v, want usage error containing durad <subcommand> [flags]", args, err)
		}
		if out.Len() != 0 {
			t.Fatalf("durad %v wrote stdout %q before rejecting extra arguments", args, out.String())
		}
	}
}
