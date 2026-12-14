//go:build linux

package codingtools

import (
	"context"
	"fmt"
	"io/fs"
	"os/exec"
	"path/filepath"
	"slices"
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
	cmd, _, err := r.PrepareCommand(ctx, cwd, command)
	if err != nil {
		return CommandResult{}, err
	}
	return runExecCmd(ctx, cmd, timeout, update)
}

func (r *BwrapRunner) PrepareCommand(ctx context.Context, cwd, command string) (*exec.Cmd, func() error, error) {
	workDir := r.policy.Root
	if strings.TrimSpace(cwd) != "" {
		rel, err := ConfineRelativePath(r.policy.Root, cwd)
		if err != nil {
			return nil, nil, err
		}
		if rel != "." {
			workDir = filepath.Join(r.policy.Root, rel)
		}
	}
	if r.bwrapPath == "" {
		if r.policy.ReadOnly || !r.policy.AllowFallback {
			return nil, nil, ErrSandboxUnavailable
		}
		cmd := exec.Command("/bin/bash", "-c", command)
		cmd.Dir = workDir
		cmd.Env = nonInteractiveCommandEnv(ctx, workDir, cmd.Env)
		return cmd, nil, nil
	}
	policy, err := maskRuntimeStorage(ctx, r.policy)
	if err != nil {
		return nil, nil, err
	}
	args, err := BuildBwrapArgs(policy, cwd, command)
	if err != nil {
		return nil, nil, err
	}
	cmd := exec.Command(r.bwrapPath, args...)
	cmd.Env = nonInteractiveCommandEnv(ctx, workDir, cmd.Env)
	return cmd, nil, nil
}

// bwrap masks paths at mount time. Discover existing matching workspace
// entries just before launch, without changing the persistent policy identity.
// Known session storage paths stay in ProtectedPaths even before creation.
func maskRuntimeStorage(ctx context.Context, policy NormalizedSandboxPolicy) (NormalizedSandboxPolicy, error) {
	if !policy.ProtectRuntimeFiles {
		return policy, nil
	}
	paths := slices.Clone(policy.OptionalDenyRead)
	err := filepath.WalkDir(policy.Root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if path == policy.Root || !IsRuntimeStoragePath(entry.Name()) {
			return nil
		}
		canonical, err := canonicalizeWithAncestor(path, 0)
		if err != nil {
			return err
		}
		paths = append(paths, canonical)
		if entry.IsDir() {
			return fs.SkipDir
		}
		return nil
	})
	policy.OptionalDenyRead = paths
	return policy, err
}
