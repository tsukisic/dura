package daemon_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/daemon"
)

func findDaemonEvent(t *testing.T, store *daemon.Store, kind string) (daemon.DaemonEvent, bool) {
	t.Helper()
	evs, err := store.ListDaemonEvents(t.Context(), 100, "daemon")
	if err != nil {
		t.Fatalf("ListDaemonEvents: %v", err)
	}
	for _, ev := range evs {
		if ev.Kind == kind {
			return ev, true
		}
	}
	return daemon.DaemonEvent{}, false
}

func TestStartupOrphanContainerCleanup_HookBoundedDeadlineAndRecordsEvent(t *testing.T) {
	ctx := t.Context()
	root := shortTempDir(t)
	homeDir := filepath.Join(root, "home")
	t.Setenv("HOME", homeDir)

	var calls atomic.Int32
	deadlineCh := make(chan time.Duration, 1)

	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            filepath.Join(root, "data"),
		MemoryDir:          filepath.Join(root, "mem"),
		HomeDir:            filepath.Join(root, "home"),
		DisableMemoryLoops: true,
		OrphanContainerCleanup: func(gcCtx context.Context) ([]string, error) {
			calls.Add(1)
			deadline, ok := gcCtx.Deadline()
			if !ok {
				deadlineCh <- -1
			} else {
				deadlineCh <- time.Until(deadline)
			}
			return []string{"dura-sbx-orphan-1", "dura-sbx-orphan-2"}, nil
		},
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() { _ = d.Close() }()

	select {
	case rem := <-deadlineCh:
		if rem <= 0 || rem > 10*time.Second {
			t.Fatalf("expected bounded cleanup deadline in (0, 10s], got %v", rem)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for startup orphan container cleanup hook")
	}

	var reapedEv daemon.DaemonEvent
	waitForCondition(t, 3*time.Second, "docker_orphans_reaped event", func() bool {
		ev, ok := findDaemonEvent(t, d.Store(), "docker_orphans_reaped")
		if ok {
			reapedEv = ev
		}
		return ok
	})

	if got := calls.Load(); got != 1 {
		t.Fatalf("cleanup hook called %d times, want 1", got)
	}
	if reapedEv.Error != "" {
		t.Fatalf("unexpected error on docker_orphans_reaped event: %q", reapedEv.Error)
	}
	var meta struct {
		Count      int      `json:"count"`
		Containers []string `json:"containers"`
	}
	if err := json.Unmarshal([]byte(reapedEv.MetaJSON), &meta); err != nil {
		t.Fatalf("unmarshal metaJson %q: %v", reapedEv.MetaJSON, err)
	}
	if meta.Count != 2 || len(meta.Containers) != 2 || meta.Containers[0] != "dura-sbx-orphan-1" || meta.Containers[1] != "dura-sbx-orphan-2" {
		t.Fatalf("unexpected reaped meta: %+v", meta)
	}
	if _, hasErr := findDaemonEvent(t, d.Store(), "docker_gc_error"); hasErr {
		t.Fatal("unexpected docker_gc_error event on successful cleanup")
	}
}

func TestStartupOrphanContainerCleanup_GracefulNoOpAndErrorDegradation(t *testing.T) {
	t.Run("daemon_unavailable_is_noop", func(t *testing.T) {
		ctx := t.Context()
		root := shortTempDir(t)
		t.Setenv("HOME", filepath.Join(root, "home"))
		done := make(chan struct{})
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            filepath.Join(root, "data"),
			MemoryDir:          filepath.Join(root, "mem"),
			HomeDir:            filepath.Join(root, "home"),
			DisableMemoryLoops: true,
			OrphanContainerCleanup: func(_ context.Context) ([]string, error) {
				defer close(done)
				return nil, fmt.Errorf("%w: Cannot connect to the Docker daemon", codingtools.ErrDockerDaemonUnavailable)
			},
		})
		if err != nil {
			t.Fatalf("daemon.Start should succeed when Docker daemon is unavailable: %v", err)
		}
		<-done
		if err := d.Close(); err != nil {
			t.Fatalf("daemon.Close: %v", err)
		}

		store, err := daemon.OpenStore(filepath.Join(root, "data", daemon.DaemonDBFilename))
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer func() { _ = store.Close() }()
		if ev, ok := findDaemonEvent(t, store, "docker_gc_error"); ok {
			t.Fatalf("expected no docker_gc_error for unavailable Docker daemon, got %+v", ev)
		}
		if ev, ok := findDaemonEvent(t, store, "docker_orphans_reaped"); ok {
			t.Fatalf("expected no docker_orphans_reaped for 0 containers, got %+v", ev)
		}
	})

	t.Run("missing_docker_binary_err_is_noop", func(t *testing.T) {
		ctx := t.Context()
		root := shortTempDir(t)
		t.Setenv("HOME", filepath.Join(root, "home"))
		done := make(chan struct{})
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            filepath.Join(root, "data"),
			MemoryDir:          filepath.Join(root, "mem"),
			HomeDir:            filepath.Join(root, "home"),
			DisableMemoryLoops: true,
			OrphanContainerCleanup: func(_ context.Context) ([]string, error) {
				defer close(done)
				return nil, fmt.Errorf("docker: %w", exec.ErrNotFound)
			},
		})
		if err != nil {
			t.Fatalf("daemon.Start should succeed when docker binary is missing: %v", err)
		}
		<-done
		if err := d.Close(); err != nil {
			t.Fatalf("daemon.Close: %v", err)
		}

		store, err := daemon.OpenStore(filepath.Join(root, "data", daemon.DaemonDBFilename))
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer func() { _ = store.Close() }()
		if ev, ok := findDaemonEvent(t, store, "docker_gc_error"); ok {
			t.Fatalf("expected no docker_gc_error for exec.ErrNotFound, got %+v", ev)
		}
	})

	t.Run("unexpected_error_records_event_without_failing_start", func(t *testing.T) {
		ctx := t.Context()
		root := shortTempDir(t)
		t.Setenv("HOME", filepath.Join(root, "home"))
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:            filepath.Join(root, "data"),
			MemoryDir:          filepath.Join(root, "mem"),
			HomeDir:            filepath.Join(root, "home"),
			DisableMemoryLoops: true,
			OrphanContainerCleanup: func(_ context.Context) ([]string, error) {
				return []string{"dura-sbx-partial-0"}, errors.New("permission denied on docker socket")
			},
		})
		if err != nil {
			t.Fatalf("daemon.Start must not fail on unexpected cleanup error: %v", err)
		}
		defer func() { _ = d.Close() }()

		var errEv daemon.DaemonEvent
		waitForCondition(t, 3*time.Second, "docker_gc_error event", func() bool {
			ev, ok := findDaemonEvent(t, d.Store(), "docker_gc_error")
			if ok {
				errEv = ev
			}
			return ok
		})
		if !strings.Contains(errEv.Error, "permission denied on docker socket") {
			t.Fatalf("unexpected docker_gc_error error field: %q", errEv.Error)
		}
		if _, ok := findDaemonEvent(t, d.Store(), "docker_orphans_reaped"); !ok {
			t.Fatal("expected docker_orphans_reaped event for partially reaped container")
		}
	})

	t.Run("hung_cleanup_hits_bounded_timeout", func(t *testing.T) {
		ctx := t.Context()
		root := shortTempDir(t)
		t.Setenv("HOME", filepath.Join(root, "home"))
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir:                       filepath.Join(root, "data"),
			MemoryDir:                     filepath.Join(root, "mem"),
			HomeDir:                       filepath.Join(root, "home"),
			DisableMemoryLoops:            true,
			OrphanContainerCleanupTimeout: 80 * time.Millisecond,
			OrphanContainerCleanup: func(gcCtx context.Context) ([]string, error) {
				<-gcCtx.Done()
				return nil, gcCtx.Err()
			},
		})
		if err != nil {
			t.Fatalf("daemon.Start must not block or fail on hung cleanup: %v", err)
		}
		defer func() { _ = d.Close() }()

		var errEv daemon.DaemonEvent
		waitForCondition(t, 3*time.Second, "docker_gc_error deadline event", func() bool {
			ev, ok := findDaemonEvent(t, d.Store(), "docker_gc_error")
			if ok {
				errEv = ev
			}
			return ok
		})
		if !strings.Contains(errEv.Error, context.DeadlineExceeded.Error()) {
			t.Fatalf("expected deadline exceeded error in event, got %q", errEv.Error)
		}
	})
}

func TestStartupOrphanContainerCleanup_SlowCleanupCancelsOnCloseWithoutHang(t *testing.T) {
	ctx := t.Context()
	root := shortTempDir(t)
	t.Setenv("HOME", filepath.Join(root, "home"))

	started := make(chan struct{})
	exited := make(chan struct{})

	startTime := time.Now()
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:                       filepath.Join(root, "data"),
		MemoryDir:                     filepath.Join(root, "mem"),
		HomeDir:                       filepath.Join(root, "home"),
		DisableMemoryLoops:            true,
		OrphanContainerCleanupTimeout: 30 * time.Second,
		OrphanContainerCleanup: func(gcCtx context.Context) ([]string, error) {
			close(started)
			<-gcCtx.Done()
			close(exited)
			return nil, gcCtx.Err()
		},
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	if elapsed := time.Since(startTime); elapsed > 2*time.Second {
		t.Fatalf("daemon.Start blocked on slow cleanup (%v)", elapsed)
	}

	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("cleanup goroutine did not start")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- d.Close()
	}()

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("daemon.Close: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("daemon.Close hung waiting on slow orphan container cleanup")
	}

	// d.wg.Wait() inside Close must have waited for the cleanup goroutine to exit.
	select {
	case <-exited:
	default:
		t.Fatal("cleanup goroutine was still running after daemon.Close returned")
	}

	// Clean shutdown cancellation must not record a spurious docker_gc_error.
	store, err := daemon.OpenStore(filepath.Join(root, "data", daemon.DaemonDBFilename))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = store.Close() }()
	if ev, ok := findDaemonEvent(t, store, "docker_gc_error"); ok {
		t.Fatalf("unexpected docker_gc_error on clean shutdown cancel: %+v", ev)
	}
}

func TestStartupOrphanContainerCleanup_DefaultProductionWiring(t *testing.T) {
	ctx := t.Context()
	root := shortTempDir(t)
	t.Setenv("HOME", filepath.Join(root, "home"))

	// Obtain a guaranteed-dead PID by running a short-lived child process to completion.
	deadCmd := exec.Command("/bin/sh", "-c", "exit 0")
	if err := deadCmd.Run(); err != nil {
		t.Fatalf("spawn probe process: %v", err)
	}
	deadPID := deadCmd.Process.Pid
	if err := syscall.Kill(deadPID, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("probe PID %d unexpectedly still exists: %v", deadPID, err)
	}

	host, err := os.Hostname()
	if err != nil || strings.TrimSpace(host) == "" {
		t.Fatalf("os.Hostname: %q err=%v", host, err)
	}
	pidNS := runtime.GOOS
	if runtime.GOOS == "linux" {
		ns, nsErr := os.Readlink("/proc/self/ns/pid")
		if nsErr != nil {
			t.Fatalf("readlink /proc/self/ns/pid: %v", nsErr)
		}
		pidNS = ns
	}

	fakeBinDir := filepath.Join(root, "bin")
	if err := os.MkdirAll(fakeBinDir, 0o700); err != nil {
		t.Fatal(err)
	}
	logFile := filepath.Join(root, "docker.log")
	deadCID := strings.Repeat("d", 64)
	liveCID := strings.Repeat("a", 64)
	foreignCID := strings.Repeat("f", 64)
	psOutput := strings.Join([]string{
		fmt.Sprintf("%s\tdura-sbx-dead-0\tinst-old\t%d\t%s\t%s", deadCID, deadPID, host, pidNS),
		fmt.Sprintf("%s\tdura-sbx-live-0\tinst-live\t%d\t%s\t%s", liveCID, os.Getpid(), host, pidNS),
		fmt.Sprintf("%s\tdura-sbx-remote-0\tinst-remote\t%d\tother-host\t%s", foreignCID, deadPID, pidNS),
	}, "\n") + "\n"
	psFile := filepath.Join(root, "ps.txt")
	if err := os.WriteFile(psFile, []byte(psOutput), 0o600); err != nil {
		t.Fatal(err)
	}

	script := fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$*" >> %s
case "$1" in
  ps)
    while IFS= read -r line; do
      printf '%%s\n' "$line"
    done < %s
    exit 0
    ;;
  kill|wait|rm)
    exit 0
    ;;
esac
exit 1
`, strconv.Quote(logFile), strconv.Quote(psFile))
	fakeDocker := filepath.Join(fakeBinDir, "docker")
	if err := os.WriteFile(fakeDocker, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeBinDir)

	// 1. Leaving OrphanContainerCleanup nil (default for unit/E2E tests) must NOT invoke docker.
	dNoop, err := daemon.Start(ctx, daemon.Config{
		DataDir:            filepath.Join(root, "data-noop"),
		MemoryDir:          filepath.Join(root, "mem-noop"),
		HomeDir:            filepath.Join(root, "home-noop"),
		DisableMemoryLoops: true,
	})
	if err != nil {
		t.Fatalf("daemon.Start (noop): %v", err)
	}
	if err := dNoop.Close(); err != nil {
		t.Fatalf("dNoop.Close: %v", err)
	}
	if _, statErr := os.Stat(logFile); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected nil OrphanContainerCleanup to never invoke docker, statErr=%v", statErr)
	}

	// 2. Wiring daemon.DefaultOrphanContainerCleanup (production CLI path) reaps
	//    ONLY the dead-PID same-host/same-pidns container by full 64-hex ID.
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:                filepath.Join(root, "data"),
		MemoryDir:              filepath.Join(root, "mem"),
		HomeDir:                filepath.Join(root, "home"),
		DisableMemoryLoops:     true,
		OrphanContainerCleanup: daemon.DefaultOrphanContainerCleanup,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() { _ = d.Close() }()

	var reapedEv daemon.DaemonEvent
	waitForCondition(t, 5*time.Second, "default wiring docker_orphans_reaped event", func() bool {
		ev, ok := findDaemonEvent(t, d.Store(), "docker_orphans_reaped")
		if ok {
			reapedEv = ev
		}
		return ok
	})

	var meta struct {
		Count      int      `json:"count"`
		Containers []string `json:"containers"`
	}
	if err := json.Unmarshal([]byte(reapedEv.MetaJSON), &meta); err != nil {
		t.Fatalf("unmarshal metaJson: %v", err)
	}
	if meta.Count != 1 || len(meta.Containers) != 1 || meta.Containers[0] != "dura-sbx-dead-0" {
		t.Fatalf("expected only dead-PID same-scope orphan container reaped, got %+v", meta)
	}

	rawLog, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read fake docker log: %v", err)
	}
	logStr := string(rawLog)
	if !strings.Contains(logStr, "--no-trunc") {
		t.Fatalf("expected docker ps --no-trunc, got:\n%s", logStr)
	}
	if !strings.Contains(logStr, "rm -f "+deadCID) {
		t.Fatalf("expected fake docker rm -f %s, got:\n%s", deadCID, logStr)
	}
	if strings.Contains(logStr, liveCID) || strings.Contains(logStr, foreignCID) {
		t.Fatalf("live-PID or foreign-host container must not be touched, got:\n%s", logStr)
	}
}

func TestStartupOrphanContainerCleanup_PreservesRealErrorOnShutdownCancel(t *testing.T) {
	ctx := t.Context()
	root := shortTempDir(t)
	t.Setenv("HOME", filepath.Join(root, "home"))
	started := make(chan struct{})

	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            filepath.Join(root, "data"),
		MemoryDir:          filepath.Join(root, "mem"),
		HomeDir:            filepath.Join(root, "home"),
		DisableMemoryLoops: true,
		OrphanContainerCleanup: func(gcCtx context.Context) ([]string, error) {
			close(started)
			<-gcCtx.Done()
			return nil, errors.Join(errors.New("rm container failed: busy"), gcCtx.Err())
		},
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	<-started
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	store, err := daemon.OpenStore(filepath.Join(root, "data", daemon.DaemonDBFilename))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = store.Close() }()
	ev, ok := findDaemonEvent(t, store, "docker_gc_error")
	if !ok || !strings.Contains(ev.Error, "rm container failed: busy") {
		t.Fatalf("expected real rm error preserved despite shutdown cancel, ok=%v ev=%+v", ok, ev)
	}
}
