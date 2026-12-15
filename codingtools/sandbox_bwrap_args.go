package codingtools

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// BuildBwrapArgs constructs Linux bubblewrap (bwrap) CLI arguments for policy.
// Platform-independent so macOS unit tests verify Scenario A (fail-closed on
// missing writable-root deny targets) and Scenario B (all mount/network flags).
func BuildBwrapArgs(policy NormalizedSandboxPolicy, cwd, command string) ([]string, error) {
	return buildBwrapArgsWithStat(policy, cwd, command, os.Lstat)
}

func buildBwrapArgsWithStat(
	policy NormalizedSandboxPolicy,
	cwd, command string,
	lstat func(string) (os.FileInfo, error),
) ([]string, error) {
	if lstat == nil {
		lstat = os.Lstat
	}
	if strings.TrimSpace(policy.Root) == "" {
		return nil, errors.New("codingtools: bwrap requires normalized policy root")
	}

	chdir := policy.Root
	if strings.TrimSpace(cwd) != "" {
		rel, err := ConfineRelativePath(policy.Root, cwd)
		if err != nil {
			return nil, err
		}
		if rel != "." {
			chdir = filepath.Join(policy.Root, rel)
		}
	}

	args := []string{
		"--die-with-parent",
		"--unshare-pid",
		"--unshare-uts",
		"--unshare-ipc",
	}
	if !policy.AllowNetwork {
		args = append(args, "--unshare-net")
	}
	rootBind := "--ro-bind"
	if slices.Contains(policy.WritableRoots, "/") {
		rootBind = "--bind"
	}
	args = append(args,
		rootBind, "/", "/",
		"--dev", "/dev",
		"--proc", "/proc",
		"--tmpfs", "/tmp",
	)

	if policy.Root == "/tmp" {
		return nil, fmt.Errorf("%w: workspace overlaps the private /tmp mount", ErrSandboxPolicyUnenforceable)
	}
	if policy.ReadOnly && pathMatchesOrWithin("/tmp", policy.Root) {
		args = append(args, "--ro-bind", policy.Root, policy.Root)
	}
	args = append(args, "--setenv", "TMPDIR", "/tmp")

	// Track which host roots are mounted read-write inside the bwrap namespace.
	// /tmp (and host os.TempDir()) is replaced by the private --tmpfs /tmp.
	canonTemp, _ := canonicalizeWithAncestor(os.TempDir(), 0)
	var boundWritable []string
	if rootBind == "--bind" {
		boundWritable = append(boundWritable, "/")
	}
	for _, w := range policy.WritableRoots {
		if w == "/" || w == "/tmp" || w == canonTemp {
			continue
		}
		info, err := lstat(w)
		if err != nil || !info.IsDir() {
			continue
		}
		args = append(args, "--bind", w, w)
		boundWritable = append(boundWritable, w)
	}

	isUnderWritable := func(p string) bool {
		for _, root := range boundWritable {
			if root == "/" && pathMatchesOrWithin("/tmp", p) {
				continue // The private /tmp mount covers the writable host root here.
			}
			if pathMatchesOrWithin(root, p) {
				return true
			}
		}
		return false
	}

	// Extra declared ReadableRoots outside writable roots: explicit --ro-bind if existing dir.
	for _, r := range policy.ReadableRoots {
		if r == "/" || r == policy.Root || isUnderWritable(r) {
			continue
		}
		info, err := lstat(r)
		if err != nil || !info.IsDir() {
			continue
		}
		args = append(args, "--ro-bind", r, r)
	}

	// Build sets so DenyRead/OptionalDenyRead/ProtectedPaths take precedence over DenyWrite.
	type bwrapHideTarget struct {
		path     string
		optional bool
	}
	hideSet := make(map[string]struct{}, len(policy.DenyRead)+len(policy.OptionalDenyRead)+len(policy.ProtectedPaths))
	var hideTargets []bwrapHideTarget
	for _, list := range [][]string{policy.DenyRead, policy.ProtectedPaths} {
		for _, p := range list {
			if p == "/tmp" {
				continue // The host directory is already hidden by the private mount.
			}
			if _, ok := hideSet[p]; !ok {
				hideSet[p] = struct{}{}
				hideTargets = append(hideTargets, bwrapHideTarget{path: p, optional: false})
			}
		}
	}
	for _, p := range policy.OptionalDenyRead {
		if p == "/tmp" {
			continue
		}
		if _, ok := hideSet[p]; !ok {
			hideSet[p] = struct{}{}
			hideTargets = append(hideTargets, bwrapHideTarget{path: p, optional: true})
		}
	}
	slices.SortFunc(hideTargets, func(a, b bwrapHideTarget) int {
		if c := cmp.Compare(len(a.path), len(b.path)); c != 0 {
			return c
		}
		return cmp.Compare(a.path, b.path)
	})

	strictROSet := make(map[string]struct{}, len(policy.DenyWrite))
	var roPaths []string
	for _, p := range policy.DenyWrite {
		if _, hidden := hideSet[p]; hidden || p == "/tmp" {
			continue
		}
		strictROSet[p] = struct{}{}
		roPaths = append(roPaths, p)
	}
	sortByPathDepth(roPaths)

	var optROPaths []string
	for _, p := range policy.OptionalDenyWrite {
		if _, hidden := hideSet[p]; hidden || p == "/tmp" {
			continue
		}
		if _, strict := strictROSet[p]; strict {
			continue
		}
		optROPaths = append(optROPaths, p)
	}
	sortByPathDepth(optROPaths)

	// 1. Enforce strict DenyWrite (write-blocked, readable when existing): --ro-bind <p> <p>.
	for _, p := range roPaths {
		_, err := lstat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				if isUnderWritable(p) && policy.StrictMissingDenyWrite {
					return nil, fmt.Errorf("%w: missing DenyWrite target %q inside writable root cannot be safely enforced by bwrap", ErrSandboxPolicyUnenforceable, p)
				}
				continue
			}
			return nil, fmt.Errorf("codingtools: lstat DenyWrite %q: %w", p, err)
		}
		args = append(args, "--ro-bind", p, p)
	}

	// 1b. Enforce OptionalDenyWrite (default workspace metadata like .env/.dura/.git/hooks):
	//     ro-bind when present, skip ONLY on ENOENT without creating host files.
	for _, p := range optROPaths {
		_, err := lstat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("codingtools: lstat OptionalDenyWrite %q: %w", p, err)
		}
		args = append(args, "--ro-bind", p, p)
	}

	// 2. Enforce DenyRead + OptionalDenyRead + ProtectedPaths (both read & write blocked):
	//    existing dir -> --tmpfs <p> --remount-ro <p>
	//    existing file -> --ro-bind /dev/null <p>
	//    OptionalDenyRead skips ENOENT even under writable roots (e.g. Root == $HOME).
	var maskedDirectories []string
	for _, target := range hideTargets {
		p := target.path
		if _, hidden := matchesAnyRule(maskedDirectories, p); hidden {
			continue
		}
		info, err := lstat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				if !target.optional && isUnderWritable(p) && policy.StrictMissingDenyWrite {
					return nil, fmt.Errorf("%w: missing protected/deny-read target %q inside writable root cannot be safely enforced by bwrap", ErrSandboxPolicyUnenforceable, p)
				}
				continue
			}
			if target.optional {
				return nil, fmt.Errorf("codingtools: lstat OptionalDenyRead %q: %w", p, err)
			}
			return nil, fmt.Errorf("codingtools: lstat protected/deny-read %q: %w", p, err)
		}
		if target.optional && info.Mode()&os.ModeSymlink != 0 {
			// The canonical target of an OptionalDenyRead symlink is also normalized into
			// OptionalDenyRead and masked there; skip mounting over the symlink itself so
			// bwrap never tries to --ro-bind /dev/null onto a symlink pointing at a directory.
			continue
		}
		if info.IsDir() {
			args = append(args, "--tmpfs", p, "--remount-ro", p)
			maskedDirectories = append(maskedDirectories, p)
		} else {
			args = append(args, "--ro-bind", "/dev/null", p)
		}
	}

	args = append(args, "--chdir", chdir, "--", "/bin/bash", "-c", command)
	return args, nil
}

func sortByPathDepth(paths []string) {
	slices.SortFunc(paths, func(a, b string) int {
		if c := cmp.Compare(len(a), len(b)); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
}
