//go:build !darwin && !linux

package codingtools

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"time"
)

type fallbackHostRunner struct {
	policy NormalizedSandboxPolicy
}

// NewOSSandboxRunner fails closed on platforms without Seatbelt or bwrap unless AllowFallback is true.
func NewOSSandboxRunner(policy NormalizedSandboxPolicy) (CommandRunner, error) {
	if policy.ReadOnly || !policy.AllowFallback {
		return nil, errors.Join(ErrSandboxUnavailable, ErrSandboxUnsupported)
	}
	return &fallbackHostRunner{policy: policy}, nil
}

func (r *fallbackHostRunner) Kind() string                    { return "host-fallback" }
func (r *fallbackHostRunner) Policy() NormalizedSandboxPolicy { return r.policy }
func (r *fallbackHostRunner) Close() error                    { return nil }

func (r *fallbackHostRunner) Run(ctx context.Context, cwd, command string, timeout time.Duration, update func(string)) (CommandResult, error) {
	cmd := exec.Command("bash", "-c", command)
	if strings.TrimSpace(cwd) != "" {
		cmd.Dir = cwd
	} else {
		cmd.Dir = r.policy.Root
	}
	return runExecCmd(ctx, cmd, timeout, update)
}
