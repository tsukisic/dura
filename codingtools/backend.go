package codingtools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/gopi/agent"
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
// and containerized sandboxes share the same tool surface and path-escape guards.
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

// RestrictedHostBackend confines all filesystem and shell operations inside a single root directory.
type RestrictedHostBackend struct {
	root     string
	readOnly bool
}

// NewRestrictedHostBackend creates a host backend strictly confined to root.
func NewRestrictedHostBackend(root string, readOnly bool) (*RestrictedHostBackend, error) {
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
	return &RestrictedHostBackend{root: resolved, readOnly: readOnly}, nil
}

func (b *RestrictedHostBackend) Root() string   { return b.root }
func (b *RestrictedHostBackend) ReadOnly() bool { return b.readOnly }
func (b *RestrictedHostBackend) Version() string {
	if b.readOnly {
		return "2/restricted-ro/" + b.root
	}
	return "2/restricted-rw/" + b.root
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
				// by resolving the absolute path and verifying containment under resolvedRoot.
				resolvedAbs, resErr := resolveConfinedPath(resolvedRoot, cleanAbs, 0)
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
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, realPath)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			joined := filepath.Clean(filepath.Join(parts...))
			if !isWithinResolvedRoot(resolvedRoot, joined) {
				return "", errors.New("symlink target outside workspace root")
			}
			return joined, nil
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
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, resolvedTarget)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			joined := filepath.Clean(filepath.Join(parts...))
			if !isWithinResolvedRoot(resolvedRoot, joined) {
				return "", errors.New("dangling symlink target outside workspace root")
			}
			return joined, nil
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", errors.New("path outside workspace root")
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func (b *RestrictedHostBackend) ReadFile(ctx context.Context, relPath string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rel, err := ConfineRelativePath(b.root, relPath)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(b.root)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.Open(rel)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return nil, fmt.Errorf("cannot read directory: %s", relPath)
	}
	return io.ReadAll(f)
}

func (b *RestrictedHostBackend) WriteFile(ctx context.Context, relPath string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.readOnly {
		return errors.New("workspace is read-only")
	}
	rel, err := ConfineRelativePath(b.root, relPath)
	if err != nil {
		return err
	}
	if rel == "." {
		return errors.New("cannot write to workspace root directory")
	}
	root, err := os.OpenRoot(b.root)
	if err != nil {
		return err
	}
	defer root.Close()
	if dir := filepath.Dir(rel); dir != "." {
		if err := root.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	f, err := root.OpenFile(rel, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(data)
	closeErr := f.Close()
	return errors.Join(writeErr, closeErr)
}

func (b *RestrictedHostBackend) Stat(ctx context.Context, relPath string) (os.FileInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rel, err := ConfineRelativePath(b.root, relPath)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(b.root)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return root.Stat(rel)
}

func (b *RestrictedHostBackend) ReadDir(ctx context.Context, relPath string) ([]os.DirEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rel, err := ConfineRelativePath(b.root, relPath)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(b.root)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := root.Open(rel)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return f.ReadDir(-1)
}

func (b *RestrictedHostBackend) RunCommand(ctx context.Context, command string, timeout time.Duration, update func(string)) (CommandResult, error) {
	if b.readOnly {
		return CommandResult{}, errors.New("workspace is read-only")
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
	switch t.spec.Name {
	case "read", "grep", "find", "ls":
		return true
	default:
		return false
	}
}

func (t backendTool) DurableToolVersion() string { return t.backend.Version() }

func (t backendTool) Execute(ctx context.Context, raw json.RawMessage, update func(string)) ([]agent.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '{' {
		return nil, errors.New("tool arguments must be a JSON object")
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
	var args struct {
		Path   *string
		Offset *float64
		Limit  *float64
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	path, err := requireString(args.Path, "path")
	if err != nil {
		return nil, err
	}
	data, err := b.ReadFile(ctx, path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(data), "\n")
	start := 0
	if args.Offset != nil {
		start = max(0, boundedCount(*args.Offset-1))
	}
	if start >= len(lines) {
		return nil, fmt.Errorf("Offset %d is beyond end of file (%d lines total)", start+1, len(lines))
	}
	end := len(lines)
	if args.Limit != nil && *args.Limit >= 0 {
		end = min(len(lines), start+boundedCount(*args.Limit))
	}
	var out headOutput
	out.maxLines = maxLines
	for i := start; i < end && out.limitedBy == ""; i++ {
		out.add(lines[i], len(lines[i]))
	}
	return previewResult(out.text.String(), ToolPreview{Name: "read", Path: path, StartLine: start + 1}), nil
}

func backendWrite(ctx context.Context, b Backend, raw json.RawMessage) ([]agent.Block, error) {
	var args struct {
		Path    *string
		Content *string
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	path, err := requireString(args.Path, "path")
	if err != nil {
		return nil, err
	}
	content, err := requireString(args.Content, "content")
	if err != nil {
		return nil, err
	}
	if err := b.WriteFile(ctx, path, []byte(content)); err != nil {
		return nil, err
	}
	return previewResult("Successfully wrote to "+path, ToolPreview{Name: "write", Path: path}), nil
}

func backendEdit(ctx context.Context, b Backend, raw json.RawMessage) ([]agent.Block, error) {
	var args struct {
		Path  *string
		Edits json.RawMessage
		editInput
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	path, err := requireString(args.Path, "path")
	if err != nil {
		return nil, err
	}
	edits, err := parseEdits(args.Edits, args.editInput)
	if err != nil {
		return nil, err
	}
	rawContent, err := b.ReadFile(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("could not edit file: %s: %w", path, err)
	}
	if !utf8.Valid(rawContent) {
		return nil, fmt.Errorf("could not edit file: %s: invalid UTF-8", path)
	}
	original := string(rawContent)
	const bom = "\ufeff"
	content := strings.TrimPrefix(original, bom)
	changes, err := matchEdits(normalizeLineEndings(content), path, edits)
	if err != nil {
		return nil, err
	}
	final, spans := applyEdits(content, changes)
	diff := editDiff(content, final, spans)
	if content != original {
		final = bom + final
	}
	if err := b.WriteFile(ctx, path, []byte(final)); err != nil {
		return nil, err
	}
	return previewResult(fmt.Sprintf("Successfully replaced %d block(s) in %s.", len(edits), path), ToolPreview{Name: "edit", Path: path, Diff: diff}), nil
}

func backendLS(ctx context.Context, b Backend, raw json.RawMessage) ([]agent.Block, error) {
	var args struct {
		Path  string
		Limit *float64
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	entries, err := b.ReadDir(ctx, args.Path)
	if err != nil {
		return nil, err
	}
	slices.SortStableFunc(entries, func(a, b os.DirEntry) int {
		return strings.Compare(strings.ToLower(a.Name()), strings.ToLower(b.Name()))
	})
	limit := resultLimit(args.Limit, 500)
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

func backendFind(ctx context.Context, b Backend, raw json.RawMessage) ([]agent.Block, error) {
	var args searchArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	if _, err := requireString(args.Pattern, "pattern"); err != nil {
		return nil, err
	}
	rel, err := ConfineRelativePath(b.Root(), args.Path)
	if err != nil {
		return nil, err
	}
	if rel != "." {
		if _, err := b.Stat(ctx, rel); err != nil {
			return nil, err
		}
	}
	// Re-run findTool strictly anchored to the validated confined directory.
	args.Path = filepath.Join(b.Root(), rel)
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
	if _, err := requireString(args.Pattern, "pattern"); err != nil {
		return nil, err
	}
	rel, err := ConfineRelativePath(b.Root(), args.Path)
	if err != nil {
		return nil, err
	}
	if rel != "." {
		if _, err := b.Stat(ctx, rel); err != nil {
			return nil, err
		}
	}
	args.Path = filepath.Join(b.Root(), rel)
	confinedRaw, _ := json.Marshal(args)
	return grepTool(ctx, b.Root(), confinedRaw, nil)
}

func backendBash(ctx context.Context, b Backend, raw json.RawMessage, update func(string)) ([]agent.Block, error) {
	args, err := decodeBashArgs(raw)
	if err != nil {
		return nil, err
	}
	var timeout time.Duration
	if args.Timeout != nil {
		timeout = time.Duration(*args.Timeout * float64(time.Second))
	}
	res, err := b.RunCommand(ctx, *args.Command, timeout, update)
	if err != nil {
		return nil, err
	}
	if res.Interrupted != nil {
		status := "Command aborted"
		if res.TimedOut && args.Timeout != nil {
			status = fmt.Sprintf("Command timed out after %g seconds", *args.Timeout)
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
