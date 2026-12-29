//go:build unix

package procmanager

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func testManager(t *testing.T) *Manager {
	t.Helper()
	m := New(nil)
	m.grace = 50 * time.Millisecond
	t.Cleanup(func() {
		if err := m.Stop(context.WithoutCancel(t.Context()), "", nil); err != nil {
			t.Error(err)
		}
	})
	return m
}

func startTestProcess(t *testing.T, m *Manager, root, command string) Result {
	t.Helper()
	res, err := m.Start(t.Context(), Info{Root: root, Owner: "owner", Command: command}, func(context.Context) (*exec.Cmd, func() error, error) {
		return exec.Command("/bin/bash", "-c", command), nil, nil
	}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestProcessOutputOwnershipAndGroupKill(t *testing.T) {
	t.Parallel()
	m := testManager(t)
	res := startTestProcess(t, m, "root", `trap '' TERM; sleep 30 & child=$!; printf '%s\n' "$child"; sleep 0.6; printf second; wait`)
	if res.Status != Running {
		t.Fatalf("start: %+v", res)
	}
	childPID, err := strconv.Atoi(strings.TrimSpace(res.Output))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Kill(t.Context(), "other", res.ID); err == nil {
		t.Fatal("cross-root kill succeeded")
	}
	poll, err := m.Poll(t.Context(), "root", res.ID, 3*time.Second)
	if err != nil || poll.Output != "second" || poll.Status != Running {
		t.Fatalf("incremental poll: %+v, %v", poll, err)
	}
	killed, err := m.Kill(t.Context(), "root", res.ID)
	if err != nil || killed.Status != Exited || killed.ExitCode == nil || *killed.ExitCode != 137 || killed.Output != "" || groupAlive(m.processes[res.ID].cmd.Process.Pid) {
		t.Fatalf("kill: %+v, %v", killed, err)
	}
	if childPID <= 1 || len(m.TakeNotifications("root", "owner")) != 0 {
		t.Fatal("terminal poll did not consume notification")
	}
}

func TestTerminalNotificationsAndRestartID(t *testing.T) {
	t.Parallel()
	m := testManager(t)
	fast := startTestProcess(t, m, "root", "printf fast; exit 7")
	if fast.Status != Exited || fast.ExitCode == nil || *fast.ExitCode != 7 || fast.Output != "fast" {
		t.Fatalf("fast-fail: %+v", fast)
	}
	if len(m.TakeNotifications("root", "owner")) != 0 {
		t.Fatal("fast-fail was already consumed")
	}
	other := testManager(t)
	after := startTestProcess(t, other, "root", "exit 0")
	if fast.ID == after.ID {
		t.Fatalf("reused id %q", after.ID)
	}
	pending := startTestProcess(t, m, "root", "sleep 0.5; printf end")
	select {
	case <-m.processes[pending.ID].done:
	case <-time.After(3 * time.Second):
		t.Fatal("process did not settle")
	}
	if got := m.TakeNotifications("root", "owner"); len(got) != 1 || got[0].ID != pending.ID {
		t.Fatalf("notification = %+v", got)
	}
	if len(m.TakeNotifications("root", "owner")) != 0 {
		t.Fatal("duplicate notification")
	}
	res, err := m.Poll(t.Context(), "root", pending.ID, 0)
	if err != nil || res.Status != Exited || res.Output != "end" {
		t.Fatalf("poll after notification: %+v, %v", res, err)
	}

	pending = startTestProcess(t, m, "root", "sleep 0.5; printf polled")
	<-m.processes[pending.ID].done
	res, err = m.Poll(t.Context(), "root", pending.ID, 0)
	if err != nil || res.Status != Exited || res.Output != "polled" || len(m.TakeNotifications("root", "owner")) != 0 {
		t.Fatalf("terminal consumed by poll: %+v, %v", res, err)
	}
}

func TestOutputRingRetainsTail(t *testing.T) {
	t.Parallel()
	m := testManager(t)
	res := startTestProcess(t, m, "root", "head -c 300000 /dev/zero | tr '\\000' X; printf end")
	all := res.Output
	for res.Status == Running {
		next, err := m.Poll(t.Context(), "root", res.ID, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		res = next
		all += res.Output
	}
	if len(all) < outputLimit || !strings.HasSuffix(all, "end") || !res.Truncated {
		t.Fatalf("output length=%d truncated=%t", len(all), res.Truncated)
	}
}

func TestEscapedChildCannotHoldOutputOpen(t *testing.T) {
	if os.Getenv("DURA_ESCAPE_TEST") == "1" {
		child := exec.Command("/bin/sleep", "10")
		child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		child.Stdout, child.Stderr = os.Stdout, os.Stderr
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stdout.WriteString(strconv.Itoa(child.Process.Pid)); err != nil {
			t.Fatal(err)
		}
		os.Exit(0)
	}
	m := testManager(t)
	t.Setenv("DURA_ESCAPE_TEST", "1")
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	path, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("DURA_ESCAPE_TEST_BIN", path)
	start := time.Now()
	res := startTestProcess(t, m, "root", `exec "$DURA_ESCAPE_TEST_BIN" -test.run '^TestEscapedChildCannotHoldOutputOpen$'`)
	output := res.Output
	for res.Status == Running && time.Since(start) < 4*time.Second {
		res, err = m.Poll(t.Context(), "root", res.ID, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		output += res.Output
	}
	pid, err := strconv.Atoi(output)
	if err != nil {
		t.Fatalf("escaped pid: %+v, %v", res, err)
	}
	t.Cleanup(func() {
		if err := syscall.Kill(pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			t.Error(err)
		}
	})
	if res.Status != Exited || time.Since(start) >= 4*time.Second {
		t.Fatalf("escaped pipe blocked settlement: %s after %v", res.Status, time.Since(start))
	}
}

func TestPollWakesOnExit(t *testing.T) {
	t.Parallel()
	m := testManager(t)
	res := startTestProcess(t, m, "root", "sleep 0.6; exit 0")
	if res.Status != Running {
		t.Fatalf("start: %+v", res)
	}
	begin := time.Now()
	res, err := m.Poll(t.Context(), "root", res.ID, 5*time.Second)
	if err != nil || res.Status != Exited || time.Since(begin) >= 3*time.Second {
		t.Fatalf("poll did not wake at exit: %+v %v", res, err)
	}
	if len(m.TakeNotifications("root", "owner")) != 0 {
		t.Fatal("polled exit was delivered again")
	}
}

func TestProcessWriteAdmissionAcrossRoots(t *testing.T) {
	t.Parallel()
	m := testManager(t)
	path := t.TempDir()
	conflict := errors.New("active lease in another session")
	acquired := 0
	acquire := func() (func() error, error) {
		acquired++
		return func() error { return nil }, nil
	}
	unwatch := m.WatchWriteLeases("peer", func(_ context.Context, requestedPath string) error {
		if requestedPath == path {
			return conflict
		}
		return nil
	})
	if _, err := m.ReserveWrite(t.Context(), "root", "local", path, acquire); !errors.Is(err, conflict) || acquired != 0 {
		t.Fatalf("active peer lease did not block start: acquired=%d err=%v", acquired, err)
	}
	unwatch()
	release, err := m.ReserveWrite(t.Context(), "root", "local", path, acquire)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if acquired == 1 {
			if err := release(); err != nil {
				t.Error(err)
			}
		}
	})
	check := func(root string) error {
		return m.AdmitWrite(func(check func(string, string) error) error {
			return check(root, path)
		})
	}
	if err := check("root"); err != nil {
		t.Fatalf("same-session edit conflicted: %v", err)
	}
	if err := check("peer"); err == nil {
		t.Fatal("overlapping write admission succeeded in another session")
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
	acquired++
	if err := check("peer"); err != nil {
		t.Fatalf("reservation lingered after release: %v", err)
	}
}
