package codingtools

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/dura/agent"
)

// Mode selects the stage-based tool capability set (vertical permission convergence).
type Mode string

const (
	// ModeReadOnly physically exposes only read-only inspection tools.
	ModeReadOnly Mode = "readonly"
	// ModeExecute exposes read, write, edit, and bash tools.
	ModeExecute Mode = "execute"
)

// ToolNames returns the coding tool names allowed in mode.
func ToolNames(mode Mode) ([]string, error) {
	switch mode {
	case ModeReadOnly:
		return []string{"read", "grep", "find", "ls"}, nil
	case ModeExecute:
		return []string{"read", "bash", "edit", "write", "grep", "find", "ls"}, nil
	default:
		return nil, fmt.Errorf("codingtools: unknown mode %q", mode)
	}
}

// CommandResult captures the outcome of running a shell command on a Backend.
type CommandResult struct {
	Output      string
	ExitCode    int
	TimedOut    bool
	Canceled    bool
	Interrupted error
	Elapsed     time.Duration
}

// Backend abstracts confined workspace file and command execution so host-confined
// and OS-sandboxed runners share the same tool surface and path-escape guards.
type Backend interface {
	Root() string
	ReadOnly() bool
	Version() string
	ReadFile(ctx context.Context, relPath string) ([]byte, error)
	WriteFile(ctx context.Context, relPath string, data []byte) error
	Stat(ctx context.Context, relPath string) (os.FileInfo, error)
	ReadDir(ctx context.Context, relPath string) ([]os.DirEntry, error)
	RunCommand(ctx context.Context, command string, timeout time.Duration, update func(string)) (CommandResult, error)
}

// RestrictedHostBackend confines all filesystem and shell operations inside a single root directory
// plus optional additional read-only roots.
type RestrictedHostBackend struct {
	root          string
	rootInfo      os.FileInfo
	readOnly      bool
	readableRoots []string
	runner        CommandRunner
	policy        *NormalizedSandboxPolicy
	openProbe     func(path string)
}

// NewRestrictedHostBackend creates a host backend strictly confined to root.
func NewRestrictedHostBackend(root string, readOnly bool) (*RestrictedHostBackend, error) {
	return NewRestrictedHostBackendWithReadableRoots(root, readOnly, nil)
}

// NewRestrictedHostBackendWithReadableRoots creates a host backend confined to
// root for writes (if !readOnly) and to root + readableRoots for reads/search.
func NewRestrictedHostBackendWithReadableRoots(root string, readOnly bool, readableRoots []string) (*RestrictedHostBackend, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("codingtools: root %q is not a directory", root)
	}
	normReadable, err := normalizeExternalPathList(abs, resolved, readableRoots)
	if err != nil {
		return nil, fmt.Errorf("codingtools: normalize readable roots: %w", err)
	}
	return &RestrictedHostBackend{root: resolved, rootInfo: info, readOnly: readOnly, readableRoots: normReadable}, nil
}

// NewRestrictedHostBackendWithSandbox creates a workspace backend that enforces
// policy across all file tools, pure-Go pre-open search, filejournal recovery,
// and shell execution via runner.
func NewRestrictedHostBackendWithSandbox(root string, readOnly bool, runner CommandRunner, policy SandboxPolicy) (*RestrictedHostBackend, error) {
	if strings.TrimSpace(policy.Root) == "" {
		policy.Root = root
	}
	norm, err := NormalizeSandboxPolicy(policy)
	if err != nil {
		return nil, err
	}
	if runner != nil {
		if rp, ok := runner.(interface {
			Policy() NormalizedSandboxPolicy
		}); ok {
			norm = rp.Policy()
		}
	}
	if strings.TrimSpace(root) != "" {
		abs, err := filepath.Abs(root)
		if err != nil {
			return nil, err
		}
		resolved, err := filepath.EvalSymlinks(abs)
		if err != nil {
			return nil, err
		}
		if filepath.Clean(resolved) != norm.Root {
			return nil, fmt.Errorf("codingtools: sandbox root %q does not match backend root %q", norm.Root, resolved)
		}
	}
	if !readOnly && runner == nil {
		return nil, fmt.Errorf("%w: sandbox runner is required for writable sandbox backend", ErrSandboxUnavailable)
	}
	rootInfo, err := os.Stat(norm.Root)
	if err != nil {
		return nil, err
	}
	if !rootInfo.IsDir() {
		return nil, fmt.Errorf("codingtools: root %q is not a directory", norm.Root)
	}
	return &RestrictedHostBackend{
		root:          norm.Root,
		rootInfo:      rootInfo,
		readOnly:      readOnly,
		readableRoots: slices.Clone(norm.ReadableRoots),
		runner:        runner,
		policy:        &norm,
	}, nil
}

func (b *RestrictedHostBackend) Root() string   { return b.root }
func (b *RestrictedHostBackend) ReadOnly() bool { return b.readOnly }
func (b *RestrictedHostBackend) ReadableRoots() []string {
	if b == nil {
		return nil
	}
	if b.policy != nil {
		return slices.Clone(b.policy.ReadableRoots)
	}
	return slices.Clone(b.readableRoots)
}
func (b *RestrictedHostBackend) Version() string {
	if b.policy != nil {
		kind := "ro"
		if b.runner != nil {
			kind = b.runner.Kind()
		}
		return "2/sandbox-" + kind + "/" + b.policy.PolicyHash() + "/" + b.root
	}
	suffix := ""
	if len(b.readableRoots) > 0 {
		sum := sha256.Sum256([]byte(strings.Join(b.readableRoots, "\x00")))
		suffix = "/ro-roots-" + hex.EncodeToString(sum[:8])
	}
	if b.readOnly {
		return "2/restricted-ro" + suffix + "/" + b.root
	}
	return "2/restricted-rw" + suffix + "/" + b.root
}

// SandboxPolicy returns a copy of the active normalized sandbox policy, or nil.
func (b *RestrictedHostBackend) SandboxPolicy() *NormalizedSandboxPolicy {
	if b == nil || b.policy == nil {
		return nil
	}
	cp := *b.policy
	return &cp
}

// SetOpenProbe installs an observability hook called immediately before any
// os.Open or os.ReadDir in the pure-Go sandbox search walker.
func (b *RestrictedHostBackend) SetOpenProbe(fn func(path string)) {
	if b != nil {
		b.openProbe = fn
	}
}

// SearchOpenProbe returns the installed pure-Go search open probe, if any.
func (b *RestrictedHostBackend) SearchOpenProbe() func(path string) {
	if b == nil {
		return nil
	}
	return b.openProbe
}

// ResolveAuthorizedTarget validates rawPath against confinement and the active
// SandboxPolicy, returning the canonical absolute path inside b.root.
func (b *RestrictedHostBackend) ResolveAuthorizedTarget(rawPath string, write bool) (string, error) {
	if b.policy != nil {
		return b.policy.ResolveAuthorizedTarget(rawPath, write)
	}
	rel, err := ConfineRelativePath(b.root, rawPath)
	if err == nil {
		if rel == "." {
			return b.root, nil
		}
		return filepath.Join(b.root, rel), nil
	}
	if !write && len(b.readableRoots) > 0 {
		for _, r := range b.readableRoots {
			if rRel, rErr := ConfineRelativePath(r, rawPath); rErr == nil {
				if rRel == "." {
					return r, nil
				}
				return filepath.Join(r, rRel), nil
			}
		}
	}
	return "", err
}

// ResolveAuthorizedWriteTarget matches filejournal.Journal.SetTargetValidator.
func (b *RestrictedHostBackend) ResolveAuthorizedWriteTarget(rawPath string) (string, error) {
	if b.readOnly {
		return "", errors.New("workspace is read-only")
	}
	return b.ResolveAuthorizedTarget(rawPath, true)
}

// Close releases any underlying CommandRunner resources.
func (b *RestrictedHostBackend) Close() error {
	if b == nil || b.runner == nil {
		return nil
	}
	return b.runner.Close()
}

// ConfineRelativePath validates that rawPath stays strictly within root without ~,
// absolute paths outside root, .. traversal, or symlink escape, and returns the
// canonical resolved relative path inside root.
func ConfineRelativePath(root, rawPath string) (string, error) {
	resolvedRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return "", err
	}
	resolvedRoot = filepath.Clean(resolvedRoot)

	p := strings.TrimSpace(strings.TrimPrefix(rawPath, "@"))
	if p == "" || p == "." {
		return ".", nil
	}
	if p == "~" || strings.HasPrefix(p, "~/") || strings.HasPrefix(p, "~\\") {
		return "", fmt.Errorf("path %q escapes workspace root", rawPath)
	}
	if filepath.IsAbs(p) {
		cleanAbs := filepath.Clean(p)
		rel, relErr := filepath.Rel(root, cleanAbs)
		if relErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			rel2, relErr2 := filepath.Rel(resolvedRoot, cleanAbs)
			if relErr2 != nil || rel2 == ".." || strings.HasPrefix(rel2, ".."+string(filepath.Separator)) {
				// Handle macOS-style root symlink aliases (e.g. /var -> /private/var)
				// by canonicalizing the absolute path and verifying containment under resolvedRoot.
				resolvedAbs, resErr := canonicalizeWithAncestor(cleanAbs, 0)
				if resErr != nil {
					return "", fmt.Errorf("path %q escapes workspace root: %w", rawPath, resErr)
				}
				rel3, relErr3 := filepath.Rel(resolvedRoot, resolvedAbs)
				if relErr3 != nil || rel3 == ".." || strings.HasPrefix(rel3, ".."+string(filepath.Separator)) {
					return "", fmt.Errorf("path %q escapes workspace root", rawPath)
				}
				return filepath.Clean(rel3), nil
			}
			rel = rel2
		}
		p = rel
	}
	clean := filepath.Clean(p)
	if clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) || filepath.IsAbs(clean) {
		return "", fmt.Errorf("path %q escapes workspace root", rawPath)
	}
	// Resolve symlinks (including dangling targets and missing tails) and reject
	// any resolution escaping resolvedRoot.
	full := filepath.Join(resolvedRoot, clean)
	resolvedFull, err := resolveConfinedPath(resolvedRoot, full, 0)
	if err != nil {
		return "", fmt.Errorf("path %q escapes workspace root: %w", rawPath, err)
	}
	rel, err := filepath.Rel(resolvedRoot, resolvedFull)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("path %q escapes workspace root", rawPath)
	}
	return filepath.Clean(rel), nil
}

func isWithinResolvedRoot(resolvedRoot, candidate string) bool {
	rel, err := filepath.Rel(resolvedRoot, filepath.Clean(candidate))
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func joinResolvedTail(resolvedRoot, base string, tail []string, errMsg string) (string, error) {
	parts := make([]string, 0, len(tail)+1)
	parts = append(parts, base)
	for i := len(tail) - 1; i >= 0; i-- {
		parts = append(parts, tail[i])
	}
	joined := filepath.Clean(filepath.Join(parts...))
	if !isWithinResolvedRoot(resolvedRoot, joined) {
		return "", errors.New(errMsg)
	}
	return joined, nil
}

func resolveConfinedPath(resolvedRoot, full string, depth int) (string, error) {
	const maxSymlinkHops = 40
	if depth > maxSymlinkHops {
		return "", errors.New("too many symbolic links")
	}
	cur := filepath.Clean(full)
	var tail []string
	for {
		realPath, err := filepath.EvalSymlinks(cur)
		if err == nil {
			if !isWithinResolvedRoot(resolvedRoot, realPath) {
				return "", errors.New("symlink target outside workspace root")
			}
			return joinResolvedTail(resolvedRoot, realPath, tail, "symlink target outside workspace root")
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		// Handle dangling symlink explicitly by resolving its parent directory first.
		if target, linkErr := os.Readlink(cur); linkErr == nil {
			if !filepath.IsAbs(target) {
				parentReal, pErr := filepath.EvalSymlinks(filepath.Dir(cur))
				if pErr != nil {
					return "", pErr
				}
				if !isWithinResolvedRoot(resolvedRoot, parentReal) {
					return "", errors.New("dangling symlink parent outside workspace root")
				}
				target = filepath.Join(parentReal, target)
			}
			resolvedTarget, rErr := resolveConfinedPath(resolvedRoot, filepath.Clean(target), depth+1)
			if rErr != nil {
				return "", rErr
			}
			return joinResolvedTail(resolvedRoot, resolvedTarget, tail, "dangling symlink target outside workspace root")
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", errors.New("path outside workspace root")
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func (b *RestrictedHostBackend) openConfinedAuth(ctx context.Context, relPath string, write bool) (*os.Root, string, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", "", err
	}
	matchedRoot := b.root
	var rel string
	if b.policy != nil {
		canonAbs, err := b.policy.ResolveAuthorizedTarget(relPath, write)
		if err != nil {
			return nil, "", "", err
		}
		roots := []string{b.root}
		if !write && len(b.policy.ReadableRoots) > 0 {
			roots = append(roots, b.policy.ReadableRoots...)
		}
		found := false
		for _, candidateRoot := range roots {
			r, rErr := filepath.Rel(candidateRoot, canonAbs)
			if rErr == nil && r != ".." && !strings.HasPrefix(r, ".."+string(filepath.Separator)) && !filepath.IsAbs(r) {
				matchedRoot = candidateRoot
				rel = filepath.Clean(r)
				found = true
				break
			}
		}
		if !found {
			if !write && b.policy.AllowExternalRead {
				if canonAbs == string(filepath.Separator) {
					matchedRoot = string(filepath.Separator)
					rel = "."
				} else {
					matchedRoot = filepath.Dir(canonAbs)
					rel = filepath.Base(canonAbs)
				}
			} else {
				return nil, "", "", fmt.Errorf("path %q escapes workspace root", relPath)
			}
		}
	} else {
		var err error
		rel, err = ConfineRelativePath(b.root, relPath)
		if err != nil && !write && len(b.readableRoots) > 0 {
			for _, candidateRoot := range b.readableRoots {
				if rRel, rErr := ConfineRelativePath(candidateRoot, relPath); rErr == nil {
					matchedRoot = candidateRoot
					rel = rRel
					err = nil
					break
				}
			}
		}
		if err != nil {
			return nil, "", "", err
		}
	}
	var (
		root *os.Root
		err  error
	)
	if matchedRoot == b.root {
		root, err = b.openAuthorizedRoot()
	} else {
		root, err = os.OpenRoot(matchedRoot)
	}
	if err != nil {
		return nil, "", "", err
	}
	return root, matchedRoot, rel, nil
}

func (b *RestrictedHostBackend) ReadFile(ctx context.Context, relPath string) ([]byte, error) {
	root, _, rel, err := b.openConfinedAuth(ctx, relPath, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	f, err := root.Open(rel)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return nil, fmt.Errorf("cannot read directory: %s", relPath)
	}
	return io.ReadAll(f)
}

func (b *RestrictedHostBackend) openWriteParentRoot(ctx context.Context, relPath string, createParents bool) (*os.Root, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if b.readOnly {
		return nil, "", errors.New("workspace is read-only")
	}
	root, _, rel, err := b.openConfinedAuth(ctx, relPath, true)
	if err != nil {
		return nil, "", err
	}
	return openParentRootNoFollow(root, rel, createParents)
}

func (b *RestrictedHostBackend) openAuthorizedRoot() (*os.Root, error) {
	root, err := os.OpenRoot(b.root)
	if err != nil {
		return nil, err
	}
	if b.rootInfo != nil {
		info, statErr := root.Lstat(".")
		if statErr != nil {
			_ = root.Close()
			return nil, statErr
		}
		if !os.SameFile(b.rootInfo, info) {
			_ = root.Close()
			return nil, fmt.Errorf("workspace root %q identity changed since authorization", b.root)
		}
	}
	return root, nil
}

func (b *RestrictedHostBackend) openLockedParentRoot(ctx context.Context, boundRel string, createParents bool) (*os.Root, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	if b.readOnly {
		return nil, "", errors.New("workspace is read-only")
	}
	rel := filepath.Clean(boundRel)
	if rel == "" || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return nil, "", fmt.Errorf("invalid locked relative write path: %q", boundRel)
	}
	expectedAbs := filepath.Join(b.root, rel)
	if b.policy != nil {
		canonAbs, err := b.policy.ResolveAuthorizedTarget(expectedAbs, true)
		if err != nil {
			return nil, "", err
		}
		if filepath.Clean(canonAbs) != expectedAbs {
			return nil, "", fmt.Errorf("locked write target %q changed before open", boundRel)
		}
	}
	root, err := b.openAuthorizedRoot()
	if err != nil {
		return nil, "", err
	}
	return openParentRootNoFollow(root, rel, createParents)
}

func openParentRootNoFollow(root *os.Root, rel string, createParents bool) (*os.Root, string, error) {
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		_ = root.Close()
		return nil, "", errors.New("cannot write to workspace root directory")
	}
	baseName := filepath.Base(rel)
	dirPart := filepath.Dir(rel)
	curRoot := root
	if dirPart != "." {
		for _, seg := range strings.Split(filepath.ToSlash(dirPart), "/") {
			if seg == "" || seg == "." {
				continue
			}
			info, statErr := curRoot.Lstat(seg)
			if statErr != nil {
				if errors.Is(statErr, os.ErrNotExist) && createParents {
					if mkErr := curRoot.Mkdir(seg, 0o755); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
						_ = curRoot.Close()
						return nil, "", mkErr
					}
					if syncErr := syncRootDir(curRoot); syncErr != nil {
						_ = curRoot.Close()
						return nil, "", syncErr
					}
					info, statErr = curRoot.Lstat(seg)
				}
				if statErr != nil {
					_ = curRoot.Close()
					return nil, "", statErr
				}
			}
			if info.Mode()&os.ModeSymlink != 0 {
				_ = curRoot.Close()
				return nil, "", fmt.Errorf("refusing symlink parent directory component %q", seg)
			}
			if !info.IsDir() {
				_ = curRoot.Close()
				return nil, "", fmt.Errorf("parent path component %q is not a directory", seg)
			}
			childRoot, childErr := openChildRootNoFollow(curRoot, seg)
			if childErr != nil {
				_ = curRoot.Close()
				return nil, "", childErr
			}
			_ = curRoot.Close()
			curRoot = childRoot
		}
	}
	return curRoot, baseName, nil
}

func atomicWriteInParentRoot(ctx context.Context, parentRoot *os.Root, baseName string, data []byte, perm fs.FileMode, applyChmod bool) (retErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	createPerm := fs.FileMode(0o644)
	if applyChmod {
		createPerm = 0o600
	}
	tmpName := ".dura-write-" + rand.Text()
	f, err := parentRoot.OpenFile(tmpName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, createPerm)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			if rmErr := parentRoot.Remove(tmpName); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				retErr = errors.Join(retErr, fmt.Errorf("remove temp write file %q: %w", tmpName, rmErr))
			}
		}
	}()
	if _, err := f.Write(data); err != nil {
		return errors.Join(err, f.Close())
	}
	if applyChmod {
		if err := f.Chmod(perm); err != nil {
			return errors.Join(err, f.Close())
		}
	}
	if err := f.Sync(); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := parentRoot.Rename(tmpName, baseName); err != nil {
		return err
	}
	cleanup = false
	return syncRootDir(parentRoot)
}

func writeFileInParentRoot(ctx context.Context, parentRoot *os.Root, baseName, displayPath string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var (
		perm    fs.FileMode
		hasPerm bool
	)
	if info, statErr := parentRoot.Lstat(baseName); statErr == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to overwrite symlink target: %s", displayPath)
		}
		if info.IsDir() {
			return fmt.Errorf("cannot overwrite directory: %s", displayPath)
		}
		perm = info.Mode().Perm()
		hasPerm = true
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	return atomicWriteInParentRoot(ctx, parentRoot, baseName, data, perm, hasPerm)
}

func editFileInParentRoot(ctx context.Context, parentRoot *os.Root, baseName, displayPath string, transform func([]byte) ([]byte, error)) error {
	f, err := openFileNoFollow(parentRoot, baseName)
	if err != nil {
		return err
	}
	info, statErr := f.Stat()
	if statErr != nil {
		_ = f.Close()
		return statErr
	}
	if info.IsDir() {
		_ = f.Close()
		return fmt.Errorf("cannot edit directory: %s", displayPath)
	}
	rawContent, readErr := io.ReadAll(f)
	closeErr := f.Close()
	if readErr != nil {
		return errors.Join(readErr, closeErr)
	}
	if closeErr != nil {
		return closeErr
	}
	updated, err := transform(rawContent)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return atomicWriteInParentRoot(ctx, parentRoot, baseName, updated, info.Mode().Perm(), true)
}

func (b *RestrictedHostBackend) WriteFile(ctx context.Context, relPath string, data []byte) error {
	parentRoot, baseName, err := b.openWriteParentRoot(ctx, relPath, true)
	if err != nil {
		return err
	}
	defer func() { _ = parentRoot.Close() }()
	return writeFileInParentRoot(ctx, parentRoot, baseName, relPath, data)
}

// WriteLockedRel writes data to a pre-resolved, symlink-free canonical relative
// path under b.root without re-resolving symlinks, enforcing O_NOFOLLOW across
// every parent component and the target entry so the locked mutation key and
// opened parent directory handle cannot diverge.
func (b *RestrictedHostBackend) WriteLockedRel(ctx context.Context, boundRel string, data []byte) error {
	parentRoot, baseName, err := b.openLockedParentRoot(ctx, boundRel, true)
	if err != nil {
		return err
	}
	defer func() { _ = parentRoot.Close() }()
	return writeFileInParentRoot(ctx, parentRoot, baseName, boundRel, data)
}

// EditFile reads, transforms, and atomically replaces a single file under one
// pinned parent directory handle so authorization, read, temp write, rename,
// and directory fsync are all bound to the same target inode.
func (b *RestrictedHostBackend) EditFile(ctx context.Context, relPath string, transform func([]byte) ([]byte, error)) error {
	parentRoot, baseName, err := b.openWriteParentRoot(ctx, relPath, false)
	if err != nil {
		return err
	}
	defer func() { _ = parentRoot.Close() }()
	return editFileInParentRoot(ctx, parentRoot, baseName, relPath, transform)
}

// EditLockedRel reads, transforms, and atomically replaces a pre-resolved,
// symlink-free canonical relative path under b.root without re-resolving
// symlinks, binding read, temp write, rename, and syncDir directly to the
// locked mutation target via O_NOFOLLOW traversal from b.root.
func (b *RestrictedHostBackend) EditLockedRel(ctx context.Context, boundRel string, transform func([]byte) ([]byte, error)) error {
	parentRoot, baseName, err := b.openLockedParentRoot(ctx, boundRel, false)
	if err != nil {
		return err
	}
	defer func() { _ = parentRoot.Close() }()
	return editFileInParentRoot(ctx, parentRoot, baseName, boundRel, transform)
}

func (b *RestrictedHostBackend) Stat(ctx context.Context, relPath string) (os.FileInfo, error) {
	root, _, rel, err := b.openConfinedAuth(ctx, relPath, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	return root.Stat(rel)
}

func (b *RestrictedHostBackend) ReadDir(ctx context.Context, relPath string) ([]os.DirEntry, error) {
	root, matchedRoot, rel, err := b.openConfinedAuth(ctx, relPath, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	f, err := root.Open(rel)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	entries, err := f.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	if b.policy == nil {
		return entries, nil
	}
	dirAbs := matchedRoot
	if rel != "." {
		dirAbs = filepath.Join(matchedRoot, rel)
	}
	filtered := make([]os.DirEntry, 0, len(entries))
	for _, entry := range entries {
		childAbs := filepath.Join(dirAbs, entry.Name())
		if err := b.policy.CheckRead(childAbs); err != nil {
			continue
		}
		if entry.Type()&os.ModeSymlink != 0 {
			if _, err := b.policy.ResolveAuthorizedTarget(childAbs, false); err != nil {
				continue
			}
		}
		filtered = append(filtered, entry)
	}
	return filtered, nil
}

func (b *RestrictedHostBackend) RunCommand(ctx context.Context, command string, timeout time.Duration, update func(string)) (CommandResult, error) {
	if b.readOnly {
		return CommandResult{}, errors.New("workspace is read-only")
	}
	if b.runner != nil {
		return b.runner.Run(ctx, b.root, command, timeout, update)
	}
	started := time.Now()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, timeout, errBashTimeout)
		defer cancel()
	}
	output, proc, err := runBash(ctx, b.root, command, update)
	if err != nil {
		return CommandResult{}, err
	}
	tail, notice := output.tailResult()
	res := CommandResult{
		Output:      tail + notice,
		Elapsed:     time.Since(started),
		Interrupted: proc.interrupted,
	}
	if proc.interrupted != nil {
		res.TimedOut = errors.Is(context.Cause(ctx), errBashTimeout)
		res.Canceled = !res.TimedOut
		return res, nil
	}
	if proc.outputErr != nil {
		return res, proc.outputErr
	}
	res.ExitCode = exitCode(proc.waitErr)
	return res, nil
}

// NewWithBackend builds confined coding tools backed by backend.
// Write tools ("write", "edit", "bash") are rejected when backend.ReadOnly() is true.
func NewWithBackend(backend Backend, names []string) ([]agent.Tool, error) {
	if backend == nil {
		return nil, errors.New("codingtools: backend is nil")
	}
	if names == nil {
		mode := ModeExecute
		if backend.ReadOnly() {
			mode = ModeReadOnly
		}
		var err error
		names, err = ToolNames(mode)
		if err != nil {
			return nil, err
		}
	}
	result := make([]agent.Tool, 0, len(names))
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		def, ok := definitions[name]
		if !ok {
			return nil, fmt.Errorf("unknown coding tool %q", name)
		}
		if seen[name] {
			return nil, fmt.Errorf("duplicate coding tool %q", name)
		}
		if backend.ReadOnly() && (name == "write" || name == "edit" || name == "bash") {
			return nil, fmt.Errorf("codingtools: tool %q is not allowed on a read-only backend", name)
		}
		seen[name] = true
		result = append(result, backendTool{spec: def.spec, backend: backend})
	}
	return result, nil
}

type backendTool struct {
	spec    agent.ToolSpec
	backend Backend
}

func (t backendTool) Spec() agent.ToolSpec { return t.spec.Clone() }

func (t backendTool) ReplaySafe() bool {
	return isReadOnlyToolName(t.spec.Name)
}

func (t backendTool) DurableToolVersion() string { return t.backend.Version() }

func (t backendTool) Execute(ctx context.Context, raw json.RawMessage, update func(string)) ([]agent.Block, error) {
	raw, err := validateObjectArgs(ctx, raw)
	if err != nil {
		return nil, err
	}
	switch t.spec.Name {
	case "read":
		return backendRead(ctx, t.backend, raw)
	case "write":
		return backendWrite(ctx, t.backend, raw)
	case "edit":
		return backendEdit(ctx, t.backend, raw)
	case "ls":
		return backendLS(ctx, t.backend, raw)
	case "find":
		return backendFind(ctx, t.backend, raw)
	case "grep":
		return backendGrep(ctx, t.backend, raw)
	case "bash":
		return backendBash(ctx, t.backend, raw, update)
	default:
		return nil, fmt.Errorf("unknown coding tool %q", t.spec.Name)
	}
}

func backendRead(ctx context.Context, b Backend, raw json.RawMessage) ([]agent.Block, error) {
	path, offset, limit, err := decodeReadArgs(raw)
	if err != nil {
		return nil, err
	}
	data, err := b.ReadFile(ctx, path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(data), "\n")
	start := 0
	if offset != nil {
		start = max(0, boundedCount(*offset-1))
	}
	if start >= len(lines) {
		return nil, fmt.Errorf("offset %d is beyond end of file (%d lines total)", start+1, len(lines))
	}
	end := len(lines)
	if limit != nil && *limit >= 0 {
		end = min(len(lines), start+boundedCount(*limit))
	}
	var out headOutput
	out.maxLines = maxLines
	for i := start; i < end && out.limitedBy == ""; i++ {
		out.add(lines[i], len(lines[i]))
	}
	return previewResult(out.text.String(), ToolPreview{Name: "read", Path: path, StartLine: start + 1}), nil
}

type authorizedWriteTargetResolver interface {
	ResolveAuthorizedWriteTarget(string) (string, error)
}

type atomicFileEditor interface {
	EditFile(ctx context.Context, relPath string, transform func([]byte) ([]byte, error)) error
}

type lockedRelWriter interface {
	WriteLockedRel(ctx context.Context, boundRel string, data []byte) error
}

type lockedRelEditor interface {
	EditLockedRel(ctx context.Context, boundRel string, transform func([]byte) ([]byte, error)) error
}

func resolveBackendWriteTarget(b Backend, rawPath string) (lockTarget string, boundPath string, err error) {
	if resolver, ok := b.(authorizedWriteTargetResolver); ok {
		target, err := resolver.ResolveAuthorizedWriteTarget(rawPath)
		if err != nil {
			return "", "", err
		}
		rel, relErr := filepath.Rel(b.Root(), target)
		if relErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			return "", "", fmt.Errorf("resolved write target %q escapes backend root %q", target, b.Root())
		}
		return filepath.Clean(target), filepath.Clean(rel), nil
	}
	return filepath.Join(b.Root(), rawPath), rawPath, nil
}

func verifyLockedWriteTarget(b Backend, boundPath, lockedTarget string) error {
	resolver, ok := b.(authorizedWriteTargetResolver)
	if !ok {
		return nil
	}
	recheck, err := resolver.ResolveAuthorizedWriteTarget(boundPath)
	if err != nil {
		return err
	}
	if filepath.Clean(recheck) != filepath.Clean(lockedTarget) {
		return fmt.Errorf("write target %q changed while waiting for lock", boundPath)
	}
	return nil
}

func backendWrite(ctx context.Context, b Backend, raw json.RawMessage) ([]agent.Block, error) {
	path, content, err := decodeWriteArgs(raw)
	if err != nil {
		return nil, err
	}
	target, boundPath, err := resolveBackendWriteTarget(b, path)
	if err != nil {
		return nil, err
	}
	var pre filePreImage
	runWrite := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var preErr error
		if pre, preErr = readBackendPreImage(ctx, b, boundPath); preErr != nil {
			return preErr
		}
		if lw, ok := b.(lockedRelWriter); ok {
			return lw.WriteLockedRel(ctx, boundPath, []byte(content))
		}
		if err := verifyLockedWriteTarget(b, boundPath, target); err != nil {
			return err
		}
		return b.WriteFile(ctx, boundPath, []byte(content))
	}
	if _, ok := b.(authorizedWriteTargetResolver); ok {
		err = mutateFileWithKey(ctx, target, runWrite)
	} else {
		err = mutateFile(ctx, target, runWrite)
	}
	if err != nil {
		return nil, err
	}
	return writeSuccessResult(path, content, pre), nil
}

// readBackendPreImage captures the current file behind relPath for a write preview.
func readBackendPreImage(ctx context.Context, b Backend, relPath string) (filePreImage, error) {
	info, err := b.Stat(ctx, relPath)
	if errors.Is(err, fs.ErrNotExist) {
		return filePreImage{}, nil
	}
	if err != nil {
		return filePreImage{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxPreviewDiffBytes {
		return filePreImage{exists: true}, nil
	}
	raw, err := b.ReadFile(ctx, relPath)
	if err != nil {
		return filePreImage{}, err
	}
	return newPreImage(raw), nil
}

func backendEdit(ctx context.Context, b Backend, raw json.RawMessage) ([]agent.Block, error) {
	path, edits, err := decodeEditArgs(raw)
	if err != nil {
		return nil, err
	}
	target, boundPath, err := resolveBackendWriteTarget(b, path)
	if err != nil {
		return nil, err
	}
	var outcome editOutcome
	apply := func(rawContent []byte) ([]byte, error) {
		res, applyErr := applyFileEdits(rawContent, path, edits)
		if applyErr != nil {
			return nil, applyErr
		}
		outcome = res
		return []byte(res.Final), nil
	}
	runEdit := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if le, ok := b.(lockedRelEditor); ok {
			if err := le.EditLockedRel(ctx, boundPath, apply); err != nil {
				return fmt.Errorf("could not edit file: %s: %w", path, err)
			}
			return nil
		}
		if err := verifyLockedWriteTarget(b, boundPath, target); err != nil {
			return err
		}
		if editor, ok := b.(atomicFileEditor); ok {
			if err := editor.EditFile(ctx, boundPath, apply); err != nil {
				return fmt.Errorf("could not edit file: %s: %w", path, err)
			}
			return nil
		}
		rawContent, err := b.ReadFile(ctx, boundPath)
		if err != nil {
			return fmt.Errorf("could not edit file: %s: %w", path, err)
		}
		updated, err := apply(rawContent)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := b.WriteFile(ctx, boundPath, updated); err != nil {
			return err
		}
		return nil
	}
	if _, ok := b.(authorizedWriteTargetResolver); ok {
		err = mutateFileWithKey(ctx, target, runEdit)
	} else {
		err = mutateFile(ctx, target, runEdit)
	}
	if err != nil {
		return nil, err
	}
	return editSuccessResult(path, len(edits), outcome), nil
}

func backendLS(ctx context.Context, b Backend, raw json.RawMessage) ([]agent.Block, error) {
	path, limit, err := decodeLSArgs(raw)
	if err != nil {
		return nil, err
	}
	entries, err := b.ReadDir(ctx, path)
	if err != nil {
		return nil, err
	}
	sortDirEntries(entries)
	var lines []string
	for _, entry := range entries {
		if len(lines) >= limit {
			break
		}
		name := entry.Name()
		if entry.IsDir() {
			name += "/"
		}
		lines = append(lines, name)
	}
	if len(lines) == 0 {
		return textResult("(empty directory)"), nil
	}
	return textResult(strings.Join(lines, "\n")), nil
}

type readableRootsProvider interface {
	ReadableRoots() []string
}

func confineSearchPath(ctx context.Context, b Backend, rawPath string) (string, error) {
	rel, err := ConfineRelativePath(b.Root(), rawPath)
	if err == nil {
		if rel != "." {
			if _, err := b.Stat(ctx, rel); err != nil {
				return "", err
			}
		}
		return filepath.Join(b.Root(), rel), nil
	}
	if rp, ok := b.(readableRootsProvider); ok {
		for _, r := range rp.ReadableRoots() {
			if rRel, rErr := ConfineRelativePath(r, rawPath); rErr == nil {
				full := r
				if rRel != "." {
					full = filepath.Join(r, rRel)
				}
				if _, statErr := b.Stat(ctx, full); statErr != nil {
					return "", statErr
				}
				return full, nil
			}
		}
	}
	return "", err
}

type sandboxPolicyProvider interface {
	SandboxPolicy() *NormalizedSandboxPolicy
}

type openProbeProvider interface {
	SearchOpenProbe() func(path string)
}

func backendSandboxPolicy(b Backend) (*NormalizedSandboxPolicy, func(string)) {
	var policy *NormalizedSandboxPolicy
	if sp, ok := b.(sandboxPolicyProvider); ok {
		policy = sp.SandboxPolicy()
	}
	var probe func(string)
	if op, ok := b.(openProbeProvider); ok {
		probe = op.SearchOpenProbe()
	}
	return policy, probe
}

func backendFind(ctx context.Context, b Backend, raw json.RawMessage) ([]agent.Block, error) {
	var args searchArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	pattern, err := requireString(args.Pattern, "pattern")
	if err != nil {
		return nil, err
	}
	if policy, probe := backendSandboxPolicy(b); policy != nil {
		return sandboxFind(ctx, *policy, probe, args.Path, trimDotSlash(pattern), resultLimit(args.Limit, 1000))
	}
	confined, err := confineSearchPath(ctx, b, args.Path)
	if err != nil {
		return nil, err
	}
	// Re-run findTool strictly anchored to the validated confined directory.
	args.Path = confined
	confinedRaw, _ := json.Marshal(args)
	return findTool(ctx, b.Root(), confinedRaw, nil)
}

func backendGrep(ctx context.Context, b Backend, raw json.RawMessage) ([]agent.Block, error) {
	var args struct {
		searchArgs
		Glob       string
		IgnoreCase bool
		Literal    bool
		Context    float64
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	pattern, err := requireString(args.Pattern, "pattern")
	if err != nil {
		return nil, err
	}
	if policy, probe := backendSandboxPolicy(b); policy != nil {
		return sandboxGrep(ctx, *policy, probe, args.Path, pattern, args.Glob, args.IgnoreCase, args.Literal, max(0, boundedCount(args.Context)), resultLimit(args.Limit, 100))
	}
	confined, err := confineSearchPath(ctx, b, args.Path)
	if err != nil {
		return nil, err
	}
	args.Path = confined
	confinedRaw, _ := json.Marshal(args)
	return grepTool(ctx, b.Root(), confinedRaw, nil)
}

func backendBash(ctx context.Context, b Backend, raw json.RawMessage, update func(string)) ([]agent.Block, error) {
	args, err := decodeBashArgs(raw)
	if err != nil {
		return nil, err
	}
	timeout := args.effectiveTimeout()
	res, err := b.RunCommand(ctx, *args.Command, timeout, update)
	if err != nil {
		return nil, err
	}
	if res.Interrupted != nil {
		status := "Command aborted"
		if res.TimedOut {
			status = fmt.Sprintf("Command timed out after %g seconds", timeout.Seconds())
		}
		return nil, fmt.Errorf("%s: %w", withStatus(res.Output, status), res.Interrupted)
	}
	if res.ExitCode != 0 {
		return nil, errors.New(withStatus(res.Output, fmt.Sprintf("Command exited with code %d", res.ExitCode)))
	}
	text := res.Output
	if text == "" {
		text = "(no output)"
	}
	return previewResult(text, ToolPreview{Name: "bash", Elapsed: res.Elapsed}), nil
}
