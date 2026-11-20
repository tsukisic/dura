//go:build !unix

package codingtools

import (
	"os"
	"os/exec"
)

func setProcessGroup(_ *exec.Cmd) {}

func killProcessGroup(process *os.Process) {
	_ = process.Kill()
}

func processExitCode(exit *exec.ExitError) int {
	return exit.ExitCode()
}
