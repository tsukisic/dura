//go:build linux

package codingtools

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// BwrapRunner executes commands inside a Linux bubblewrap (bwrap) namespace.
type BwrapRunner struct {
	policy    NormalizedSandboxPolicy
	bwrapPath string
}

// NewOSSandboxRunner constructs the Linux bwrap OS sandbox runner for policy.
func NewOSSandboxRunner(policy NormalizedSandboxPolicy) (CommandRunner, error) {
	bwrapPath, err := exec.LookPath("bwrap")
	if err != nil {
		if policy.ReadOnly || !policy.AllowFallback {
			return nil, fmt.Errorf("%w: %w: bwrap not found on PATH: %w", ErrSandboxUnavailable, ErrSandboxUnsupported, err)
		}
		bwrapPath = ""
	}
	if bwrapPath != "" {
		// Validate policy enforceability upfront so missing writable-root DenyWrite
		// targets fail-closed at startup.
		if _, err := BuildBwrapArgs(policy, policy.Root, "true"); err != nil {
			return nil, err
		}
	}
	return &BwrapRunner{
		policy:    policy,
		bwrapPath: bwrapPath,
	}, nil
}

func (r *BwrapRunner) Kind() string {
	if r.bwrapPath == "" && r.policy.AllowFallback {
		return "host-fallback"
	}
	return "bwrap"
}

func (r *BwrapRunner) Policy() NormalizedSandboxPolicy { return r.policy }

func (r *BwrapRunner) Close() error { return nil }

func (r *BwrapRunner) Run(ctx context.Context, cwd, command string, timeout time.Duration, update func(string)) (CommandResult, error) {
	workDir := r.policy.Root
	if strings.TrimSpace(cwd) != "" {
		rel, err := ConfineRelativePath(r.policy.Root, cwd)
		if err != nil {
			return CommandResult{}, err
		}
		if rel != "." {
			workDir = filepath.Join(r.policy.Root, rel)
		}
	}
	if r.bwrapPath == "" {
		if r.policy.ReadOnly || !r.policy.AllowFallback {
			return CommandResult{}, ErrSandboxUnavailable
		}
		cmd := exec.Command("/bin/bash", "-c", command)
		cmd.Dir = workDir
		cmd.Env = nonInteractiveCommandEnv(ctx, workDir, cmd.Env)
		return runExecCmd(ctx, cmd, timeout, update)
	}
	args, err := BuildBwrapArgs(r.policy, cwd, command)
	if err != nil {
		return CommandResult{}, err
	}
	cmd := exec.Command(r.bwrapPath, args...)
	cmd.Env = nonInteractiveCommandEnv(ctx, workDir, cmd.Env)
	return runExecCmd(ctx, cmd, timeout, update)
}
