package daemon

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/internal/procmanager"
)

func TestDaemonRecoversLostProcessLedger(t *testing.T) {
	home := t.TempDir()
	data, err := os.MkdirTemp("/tmp", "dura-procs-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(data); err != nil {
			t.Error(err)
		}
	})
	t.Setenv("HOME", home)
	t.Setenv("DURA_DATA_DIR", data)
	t.Setenv("DURA_MEMORY_DIR", t.TempDir())
	ctx := t.Context()
	store, err := OpenStore(ctx, filepath.Join(data, DaemonDBFilename))
	if err != nil {
		t.Fatal(err)
	}
	before := procmanager.New(store)
	start := func(manager *procmanager.Manager, command string) procmanager.Result {
		t.Helper()
		res, err := manager.Start(ctx, procmanager.Info{Root: "session", Owner: "root", Command: command, Sandbox: "danger-full-access"}, func(context.Context) (*exec.Cmd, func() error, error) {
			return exec.Command("/bin/bash", "-c", command), nil, nil
		}, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	// Persist a real running entry, then remove the test process and restore
	// the row at the exact pre-crash ledger boundary.
	res := start(before, "exec sleep 30")
	if res.Status != procmanager.Running {
		t.Fatal(res)
	}
	if _, err := before.Kill(ctx, "session", res.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.RegisterProcess(ctx, res.Info); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	d, err := Start(ctx, Config{DataDir: data, HomeDir: home, DisableMemoryLoops: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	status, err := d.Status(ctx)
	if err != nil || status.ActiveProcesses != 0 || len(status.BackgroundProcesses) != 1 ||
		status.BackgroundProcesses[0].ID != res.ID || status.BackgroundProcesses[0].Status != procmanager.Lost {
		t.Fatalf("recovered status: %+v, %v", status, err)
	}
	if _, err := d.processes.Kill(ctx, "other-session", res.ID); err == nil {
		t.Fatal("cross-session lost process lookup succeeded")
	}
	if result, err := d.processes.Poll(ctx, "session", res.ID, time.Second); err != nil || result.Status != procmanager.Lost {
		t.Fatalf("lost result: %+v, %v", result, err)
	}
	current := start(d.processes, "printf fresh")
	if current.ID == res.ID || current.Status != procmanager.Exited || current.Output != "fresh" {
		t.Fatalf("new daemon start: %+v", current)
	}
}
