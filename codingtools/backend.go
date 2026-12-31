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
	// ModeReadOnly physically exposes read and sandboxed bash.
	ModeReadOnly Mode = "readonly"
	// ModeExecute exposes read, edit, and bash tools.
	ModeExecute Mode = "execute"
)

// ToolNames returns the coding tool names allowed in mode.
func ToolNames(mode Mode) ([]string, error) {
	switch mode {
	case ModeReadOnly:
		return []string{"read", "bash"}, nil
	case ModeExecute:
		return []string{"read", "edit", "bash"}, nil
	default:
		return nil, fmt.Errorf("codingtools: unknown mode %q", mode)
	}
}

// CommandResult captures the outcome of running a shell command on a Backend.
type CommandResult struct {
	Output       string
	ExitCode     int
	ExitObserved bool
	TimedOut     bool
	Canceled     bool
	Interrupted  error
	Elapsed      time.Duration
}

// Backend abstracts confined workspace file and command execution so host-confined
// and OS-sandboxed runners share the same tool surface and path-escape guards.
type Backend interface {
	Root() string
	ReadOnly() bool
	Version() string
	OpenRead(ctx context.Context, path string) (*os.File, string, error)
	ResolveAuthorizedWriteTarget(path string) (string, error)
	EditLockedRel(ctx context.Context, boundRel string, transform func([]byte) ([]byte, error)) error
	OverwriteLockedRel(ctx context.Context, boundRel, displayPath, content string) ([]agent.Block, error)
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
}

// NewRestrictedHostBackend creates a host backend strictly confined to root.
func NewRestrictedHostBackend(root string, readOnly bool) (*RestrictedHostBackend, error) {
	return NewRestrictedHostBackendWithReadableRoots(root, readOnly, nil)
}

// NewRestrictedHostBackendWithReadableRoots creates a host backend confined to
// root for writes (if !readOnly) and to root + readableRoots for reads.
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
// policy across all file tools, filejournal recovery,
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
	if readOnly && runner != nil && (!norm.ReadOnly || norm.AllowNetwork || norm.AllowFallback || len(norm.WritableRoots) != 0 || runner.Kind() == "host-fallback") {
		return nil, errors.New("codingtools: read-only backend requires a read-only sandbox runner policy")
	}
	if runner != nil && (norm.AllowFallback || runner.Kind() == "host-fallback") {
		return nil, errors.New("codingtools: confined backend requires an OS sandbox runner")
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

// ResolveAuthorizedWriteTarget validates targets used by scoped file journals.
func (b *RestrictedHostBackend) ResolveAuthorizedWriteTarget(rawPath string) (string, error) {
	if b.readOnly {
		return "", errors.New("workspace is read-only")
	}
	target, err := b.ResolveAuthorizedTarget(rawPath, true)
	if err != nil || b.policy == nil {
		return target, err
	}
	// Both edit modes may read the prior contents for matching, preview and rollback.
	if _, err := b.policy.ResolveAuthorizedTarget(rawPath, false); err != nil {
		return "", err
	}
	return target, nil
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

// OpenRead opens one exact candidate after applying the backend's read policy.
func (b *RestrictedHostBackend) OpenRead(ctx context.Context, path string) (*os.File, string, error) {
	root, base, rel, err := b.openConfinedAuth(ctx, path, false)
	if err != nil {
		return nil, "", err
	}
	if rel == "." {
		return nil, "", errors.Join(fmt.Errorf("cannot read directory: %s", path), root.Close())
	}
	parent, name, err := openParentRootNoFollow(ctx, root, rel, false)
	if err != nil {
		return nil, "", err
	}
	f, err := openFileNoFollow(parent, name, os.O_RDONLY)
	if err := errors.Join(err, parent.Close()); err != nil {
		if f != nil {
			err = errors.Join(err, f.Close())
		}
		return nil, "", err
	}
	return f, filepath.Join(base, rel), nil
}

func (b *RestrictedHostBackend) openAuthorizedRoot() (*os.Root, error) {
	root, err := os.OpenRoot(b.root)
	if err != nil {
		return nil, err
	}
	if b.rootInfo != nil {
		info, statErr := root.Lstat(".")
		if statErr != nil {
			return nil, errors.Join(statErr, root.Close())
		}
		if !os.SameFile(b.rootInfo, info) {
			return nil, errors.Join(fmt.Errorf("workspace root %q identity changed since authorization", b.root), root.Close())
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
		canonAbs, err := b.ResolveAuthorizedWriteTarget(expectedAbs)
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
	return openParentRootNoFollow(ctx, root, rel, createParents)
}

// openParentRootNoFollow takes ownership of root and transfers the final
// directory handle to its caller on success.
func openParentRootNoFollow(ctx context.Context, root *os.Root, rel string, createParents bool) (_ *os.Root, _ string, retErr error) {
	cur := root
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, cur.Close())
		}
	}()
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return nil, "", errors.New("cannot open workspace root as a file")
	}
	if dir := filepath.Dir(rel); dir != "." {
		for _, seg := range strings.Split(filepath.ToSlash(dir), "/") {
			if err := ctx.Err(); err != nil {
				return nil, "", err
			}
			info, err := cur.Lstat(seg)
			if errors.Is(err, os.ErrNotExist) && createParents {
				if err := cur.Mkdir(seg, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
					return nil, "", err
				}
				if err := syncRootDir(cur); err != nil {
					return nil, "", err
				}
				info, err = cur.Lstat(seg)
			}
			if err != nil {
				return nil, "", err
			}
			if info.Mode()&os.ModeSymlink != 0 {
				return nil, "", fmt.Errorf("refusing symlink parent directory component %q", seg)
			}
			if !info.IsDir() {
				return nil, "", fmt.Errorf("parent path component %q is not a directory", seg)
			}
			next, err := openChildRootNoFollow(cur, seg)
			if err != nil {
				return nil, "", err
			}
			closeErr := cur.Close()
			cur = next
			if closeErr != nil {
				return nil, "", closeErr
			}
		}
	}
	return cur, filepath.Base(rel), nil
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

func editFileInParentRoot(ctx context.Context, parentRoot *os.Root, baseName, displayPath string, transform func([]byte) ([]byte, error)) error {
	f, err := openFileNoFollow(parentRoot, baseName, os.O_RDWR)
	if err != nil {
		return err
	}
	info, statErr := f.Stat()
	if statErr != nil {
		return errors.Join(statErr, f.Close())
	}
	if !info.Mode().IsRegular() {
		return errors.Join(fmt.Errorf("cannot edit %s: expected a regular file", displayPath), f.Close())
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

// EditLockedRel reads, transforms, and atomically replaces a pre-resolved,
// symlink-free canonical relative path under b.root without re-resolving
// symlinks, binding read, temp write, rename, and syncDir directly to the
// locked mutation target via O_NOFOLLOW traversal from b.root.
func (b *RestrictedHostBackend) EditLockedRel(ctx context.Context, boundRel string, transform func([]byte) ([]byte, error)) (retErr error) {
	parentRoot, baseName, err := b.openLockedParentRoot(ctx, boundRel, false)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, parentRoot.Close()) }()
	return editFileInParentRoot(ctx, parentRoot, baseName, boundRel, transform)
}

// CanRunCommand reports whether bash can run under this backend's restrictions.
func (b *RestrictedHostBackend) CanRunCommand() bool {
	return b.runner != nil || (!b.readOnly && b.policy == nil)
}

func (b *RestrictedHostBackend) RunCommand(ctx context.Context, command string, timeout time.Duration, update func(string)) (CommandResult, error) {
	if !b.CanRunCommand() {
		return CommandResult{}, fmt.Errorf("%w: bash requires an OS sandbox runner for this backend", ErrSandboxUnavailable)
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
		res.ExitObserved = proc.exitObserved
		if proc.exitObserved {
			res.ExitCode = exitCode(proc.waitErr)
		}
		return res, nil
	}
	if proc.outputErr != nil {
		return res, proc.outputErr
	}
	res.ExitObserved = proc.exitObserved
	res.ExitCode = exitCode(proc.waitErr)
	return res, nil
}

// NewWithBackend builds confined coding tools backed by backend.
// Read-only backends can expose bash only when they provide sandboxed execution.
func NewWithBackend(backend Backend, names []string) ([]agent.Tool, error) {
	if backend == nil {
		return nil, errors.New("codingtools: backend is nil")
	}
	commandBackend, hasCommandCapability := backend.(interface{ CanRunCommand() bool })
	canRun := !backend.ReadOnly()
	if hasCommandCapability {
		canRun = commandBackend.CanRunCommand()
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
		if !canRun {
			names = []string{"read"}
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
		if (backend.ReadOnly() && name == "edit") || (!canRun && name == "bash") {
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
		return readFrom(ctx, raw, t.backend.OpenRead)
	case "edit":
		return backendEdit(ctx, t.backend, raw)
	case "bash":
		return backendBash(ctx, t.backend, raw, update)
	default:
		return nil, fmt.Errorf("unknown coding tool %q", t.spec.Name)
	}
}

// OverwriteLockedRel creates or replaces content under the pinned parent of a locked target.
func (b *RestrictedHostBackend) OverwriteLockedRel(ctx context.Context, boundRel, displayPath, content string) (_ []agent.Block, retErr error) {
	parent, base, err := b.openLockedParentRoot(ctx, boundRel, true)
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, parent.Close()) }()
	return overwriteInParent(ctx, parent, base, displayPath, content)
}

func backendEdit(ctx context.Context, b Backend, raw json.RawMessage) ([]agent.Block, error) {
	args, err := decodeEditArgs(raw)
	if err != nil {
		return nil, err
	}
	target, err := b.ResolveAuthorizedWriteTarget(args.path)
	if err != nil {
		return nil, err
	}
	boundPath, err := filepath.Rel(b.Root(), target)
	if err != nil || !isWithinResolvedRoot(b.Root(), target) {
		return nil, fmt.Errorf("resolved edit target %q escapes backend root %q", target, b.Root())
	}
	var blocks []agent.Block
	err = mutateFileWithKey(ctx, target, func() error {
		if args.content != nil {
			var err error
			blocks, err = b.OverwriteLockedRel(ctx, boundPath, args.path, *args.content)
			return err
		}
		apply, result := editTransform(args.path, args.edits)
		if err := b.EditLockedRel(ctx, boundPath, apply); err != nil {
			return fmt.Errorf("could not edit file: %s: %w", args.path, err)
		}
		blocks = result()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return blocks, nil
}

func backendBash(ctx context.Context, b Backend, raw json.RawMessage, update func(string)) ([]agent.Block, error) {
	args, err := decodeBashArgs(raw)
	if err != nil {
		return nil, err
	}
	if args.Background {
		return nil, errors.New("background bash is unavailable in this session")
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
			if res.ExitObserved {
				status += fmt.Sprintf(". The shell exited with code %d, but background processes it started kept the output open until the timeout.", res.ExitCode)
			}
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
