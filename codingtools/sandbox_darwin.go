//go:build darwin

package codingtools

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const defaultSandboxExecPath = "/usr/bin/sandbox-exec"

// SeatbeltRunner executes commands inside a macOS sandbox-exec (Seatbelt) profile.
type SeatbeltRunner struct {
	policy          NormalizedSandboxPolicy
	profile         string
	sandboxExecPath string
	bashPath        string
}

// NewOSSandboxRunner constructs the macOS Seatbelt OS sandbox runner for policy.
func NewOSSandboxRunner(policy NormalizedSandboxPolicy) (CommandRunner, error) {
	return newSeatbeltRunner(policy, defaultSandboxExecPath)
}

func newSeatbeltRunner(policy NormalizedSandboxPolicy, sandboxExecPath string) (*SeatbeltRunner, error) {
	if strings.TrimSpace(sandboxExecPath) == "" {
		sandboxExecPath = defaultSandboxExecPath
	}
	profile, err := buildSeatbeltProfile(policy)
	if err != nil {
		return nil, err
	}
	if _, statErr := os.Stat(sandboxExecPath); statErr != nil {
		if policy.ReadOnly || !policy.AllowFallback {
			if errors.Is(statErr, os.ErrNotExist) {
				statErr = errors.Join(ErrSandboxUnsupported, statErr)
			}
			return nil, fmt.Errorf("%w: %s: %w", ErrSandboxUnavailable, sandboxExecPath, statErr)
		}
		sandboxExecPath = ""
	}
	return &SeatbeltRunner{
		policy:          policy,
		profile:         profile,
		sandboxExecPath: sandboxExecPath,
		bashPath:        "/bin/bash",
	}, nil
}

func (r *SeatbeltRunner) Kind() string {
	if r.sandboxExecPath == "" && r.policy.AllowFallback {
		return "host-fallback"
	}
	return "seatbelt"
}

func (r *SeatbeltRunner) Policy() NormalizedSandboxPolicy { return r.policy }

func (r *SeatbeltRunner) Profile() string { return r.profile }

func (r *SeatbeltRunner) Close() error { return nil }

func (r *SeatbeltRunner) Run(ctx context.Context, cwd, command string, timeout time.Duration, update func(string)) (_ CommandResult, retErr error) {
	cmd, cleanup, err := r.PrepareCommand(ctx, cwd, command)
	if err != nil {
		return CommandResult{}, err
	}
	if cleanup != nil {
		defer func() { retErr = errors.Join(retErr, cleanup()) }()
	}
	return runExecCmd(ctx, cmd, timeout, update)
}

func (r *SeatbeltRunner) PrepareCommand(ctx context.Context, cwd, command string) (_ *exec.Cmd, _ func() error, retErr error) {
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
	if info, err := os.Stat(workDir); err != nil || !info.IsDir() {
		return nil, nil, fmt.Errorf("working directory does not exist: %s\ncannot execute bash commands", workDir)
	}

	bashPath := r.bashPath
	if bashPath == "" {
		bashPath = "/bin/bash"
	}

	var sandboxArgs []string
	var privateTmp string
	var cleanup func() error
	if r.policy.ReadOnly {
		var err error
		privateTmp, cleanup, err = seatbeltPrivateTemp(ctx)
		if err != nil {
			return nil, nil, err
		}
		defer func() {
			if retErr != nil {
				retErr = errors.Join(retErr, cleanup())
			}
		}()
		sandboxArgs = append(sandboxArgs, "-D", "DURA_PRIVATE_TMP="+privateTmp)
	}

	var cmd *exec.Cmd
	if r.sandboxExecPath == "" {
		if r.policy.ReadOnly || !r.policy.AllowFallback {
			return nil, nil, ErrSandboxUnavailable
		}
		cmd = exec.Command(bashPath, "-c", command)
	} else {
		if _, err := os.Stat(r.sandboxExecPath); err != nil {
			if r.policy.ReadOnly || !r.policy.AllowFallback {
				return nil, nil, fmt.Errorf("%w: %s: %w", ErrSandboxUnavailable, r.sandboxExecPath, err)
			}
			cmd = exec.Command(bashPath, "-c", command)
		} else {
			cmd = exec.Command(r.sandboxExecPath, append(sandboxArgs, "-p", r.profile, bashPath, "-c", command)...)
		}
	}
	cmd.Dir = workDir
	cmd.Env = nonInteractiveCommandEnv(ctx, workDir, cmd.Env)
	if privateTmp != "" {
		cmd.Env = append(cmd.Env, "TMPDIR="+privateTmp)
	}
	return cmd, cleanup, nil
}

func seatbeltPrivateTemp(ctx context.Context) (string, func() error, error) {
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	dir, err := os.MkdirTemp("", "dura-ro-tmp-*")
	if err != nil {
		return "", nil, err
	}
	cleanup := func() error { return os.RemoveAll(dir) }
	canon, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", nil, errors.Join(err, cleanup())
	}
	return canon, cleanup, nil
}

func buildSeatbeltProfile(policy NormalizedSandboxPolicy) (string, error) {
	var b strings.Builder
	b.WriteString("(version 1)\n")
	b.WriteString("(deny default)\n")

	// Minimal process, signal, sysctl, mach, and terminal rules required for bash & userland CLIs.
	b.WriteString("(allow process-exec)\n")
	b.WriteString("(allow process-fork)\n")
	b.WriteString("(allow signal (target self))\n")
	b.WriteString("(allow signal (target same-sandbox))\n")
	b.WriteString("(allow sysctl-read)\n")
	b.WriteString("(allow mach-lookup)\n")
	b.WriteString("(allow file-ioctl)\n")
	b.WriteString("(allow pseudo-tty)\n")

	// File reads: allow globally first, then explicitly deny DenyRead + OptionalDenyRead + ProtectedPaths.
	b.WriteString("(allow file-read*)\n")
	readDenies := mergeSortedUnique(mergeSortedUnique(policy.DenyRead, policy.OptionalDenyRead), policy.ProtectedPaths)
	for _, p := range readDenies {
		esc, err := escapeSBPLString(p)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "(deny file-read* (subpath \"%s\"))\n", esc)
	}

	// File writes: allow device sinks and declared WritableRoots, then deny DenyWrite + ProtectedPaths.
	b.WriteString("(allow file-write* (literal \"/dev/null\") (literal \"/dev/tty\") (literal \"/dev/zero\") (literal \"/dev/dtracehelper\"))\n")
	for _, w := range policy.WritableRoots {
		esc, err := escapeSBPLString(w)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "(allow file-write* (subpath \"%s\"))\n", esc)
	}
	writeDenies := mergeSortedUnique(mergeSortedUnique(policy.DenyWrite, policy.OptionalDenyWrite), policy.ProtectedPaths)
	for _, p := range writeDenies {
		esc, err := escapeSBPLString(p)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "(deny file-write* (subpath \"%s\"))\n", esc)
	}

	if policy.ProtectRuntimeFiles {
		escRoot, err := escapeSBPLString(policy.Root)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, `(deny file-read* file-write* (require-all (subpath "%s") (regex #"%s")))`+"\n", escRoot, runtimeStoragePattern)
	}

	if policy.ReadOnly {
		b.WriteString("(allow file-write* (subpath (param \"DURA_PRIVATE_TMP\")))\n")
	}

	// Network: blocked by (deny default) unless explicitly enabled.
	// When AllowNetwork is true, permit only IPv4/IPv6 + mDNSResponder DNS so
	// AF_UNIX sockets (durad.sock, docker.sock, SSH_AUTH_SOCK, etc.) stay denied.
	if policy.AllowNetwork {
		b.WriteString("(allow network-outbound (remote ip) (literal \"/private/var/run/mDNSResponder\"))\n")
		b.WriteString("(allow network-inbound (local ip))\n")
		b.WriteString("(allow network-bind (local ip))\n")
	} else {
		b.WriteString("(deny network*)\n")
	}

	return b.String(), nil
}

func mergeSortedUnique(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for _, s := range b {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	slices.Sort(out)
	return out
}
