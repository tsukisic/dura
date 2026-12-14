//go:build unix

package procmanager

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"syscall"
	"time"
)

func startGroup(ctx context.Context, cmd *exec.Cmd) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	return cmd.Start()
}

func exitCode(state *os.ProcessState) int {
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		return 128 + int(status.Signal())
	}
	return state.ExitCode()
}

func stopGroup(pid int, grace time.Duration) {
	if !signalGroup(pid, syscall.SIGTERM) {
		return
	}
	deadline := time.Now().Add(grace)
	for time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
		if !groupAlive(pid) {
			return
		}
	}
	signalGroup(pid, syscall.SIGKILL)
	killDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(killDeadline) && groupAlive(pid) {
		time.Sleep(10 * time.Millisecond)
	}
}

func signalGroup(pid int, sig syscall.Signal) bool {
	if err := syscall.Kill(-pid, sig); err != nil {
		if !errors.Is(err, syscall.ESRCH) {
			slog.Warn("signal background process group", "pgid", pid, "signal", sig, "error", err)
		}
		return false
	}
	return true
}
