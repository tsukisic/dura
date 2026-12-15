//go:build !unix

package procmanager

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"time"
)

func startGroup(context.Context, *exec.Cmd) error {
	return errors.New("background process groups are unsupported on this platform")
}

func stopGroup(int, time.Duration) {}

func exitCode(state *os.ProcessState) int { return state.ExitCode() }
