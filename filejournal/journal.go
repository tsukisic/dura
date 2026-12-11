// Package filejournal provides zero-copy single-file pre-image crash recovery
// (durable.ReplayContained) for local write/edit tools without requiring containers.
package filejournal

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
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
)

// ErrJournalFrozen is returned when recovery cannot verify pre-image integrity.
var ErrJournalFrozen = errors.New("filejournal: journal is frozen")

// Journal stores single-file pre-images and SHA-256 digests under stateDir so
// durable ReplayContained write/edit intents can roll back partial or unreceipted
// mutations and replay cleanly after a crash.
type Journal struct {
	mu                      sync.Mutex
	cwd                     string
	stateDir                string
	validateTarget          func(path string) (string, error)
	beforeRestoreParentOpen func()
}

// SetTargetValidator installs a confinement/policy validator invoked during both
// PrepareFile and RestoreFile before reading, writing, or removing any target path.
// The validator must return the validated canonical absolute target path or an error.
func (j *Journal) SetTargetValidator(fn func(path string) (string, error)) {
	if j == nil {
		return
	}
	j.mu.Lock()
	j.validateTarget = fn
	j.mu.Unlock()
}

func (j *Journal) targetValidator() func(path string) (string, error) {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	fn := j.validateTarget
	j.mu.Unlock()
	return fn
}

var syncDirFunc = syncDir

// Open opens or initializes a single-file journal rooted at stateDir for tools
// executing relative to cwd.
func Open(cwd, stateDir string) (*Journal, error) {
	cwdAbs, err := filepath.Abs(cwd)
	if err != nil {
		return nil, err
	}
	stateAbs, err := filepath.Abs(stateDir)
	if err != nil {
		return nil, err
	}
	if err := mkdirAllSynced(stateAbs, 0o700); err != nil {
		return nil, err
	}
	stateReal, err := filepath.EvalSymlinks(stateAbs)
	if err != nil {
		return nil, err
	}
	j := &Journal{
		cwd:      cwdAbs,
		stateDir: stateReal,
	}
	if err := mkdirAllSynced(j.entriesDir(), 0o700); err != nil {
		return nil, err
	}
	// Unconditionally ensure the journal directory chain (entriesDir -> stateDir ->
	// all accessible ancestors up to the filesystem root) is durable on Open, even
	// when intermediate directories already existed after a prior crash between
	// Mkdir and syncDir.
	if err := syncDirFunc(j.entriesDir()); err != nil {
		return nil, err
	}
	if err := syncDirFunc(j.stateDir); err != nil {
		return nil, err
	}
	if parent := filepath.Dir(j.stateDir); parent != j.stateDir {
		// Propagate all errors (including permission errors) for the immediate
		// parent of stateDir so stateDir's own directory entry is never silently skipped.
		if err := syncDirFunc(parent); err != nil {
			return nil, err
		}
		if grandparent := filepath.Dir(parent); grandparent != parent {
			if err := syncAncestors(grandparent); err != nil {
				return nil, err
			}
		}
	}
	return j, nil
}

func (j *Journal) CWD() string      { return j.cwd }
func (j *Journal) StateDir() string { return j.stateDir }

// Scoped returns a lightweight Journal view sharing the same stateDir (entries
// and freeze marker) while resolving relative paths against cwd and applying
// validateTarget without mutating the parent Journal.
func (j *Journal) Scoped(cwd string, validateTarget func(path string) (string, error)) *Journal {
	if j == nil {
		return nil
	}
	scopedCWD := j.cwd
	if strings.TrimSpace(cwd) != "" {
		if abs, err := filepath.Abs(cwd); err == nil {
			scopedCWD = abs
		} else {
			scopedCWD = cwd
		}
	}
	return &Journal{
		cwd:            scopedCWD,
		stateDir:       j.stateDir,
		validateTarget: validateTarget,
	}
}

func (j *Journal) entriesDir() string { return filepath.Join(j.stateDir, "file-journal") }
func (j *Journal) frozenFile() string { return filepath.Join(j.stateDir, "frozen") }

// IsFrozen reports whether recovery integrity checks froze this journal.
func (j *Journal) IsFrozen() bool {
	if j == nil {
		return false
	}
	_, err := os.Stat(j.frozenFile())
	return err == nil
}

// FreezeReason returns the recorded freeze explanation, if any.
func (j *Journal) FreezeReason() string {
	if j == nil {
		return ""
	}
	data, err := os.ReadFile(j.frozenFile())
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

// Freeze persists a freeze marker refusing future writes/restores until cleared.
func (j *Journal) Freeze(reason string) (retErr error) {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	tmp := j.frozenFile() + "." + rand.Text() + ".tmp"
	cleanup := true
	defer func() {
		if cleanup {
			if rmErr := os.Remove(tmp); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				retErr = errors.Join(retErr, fmt.Errorf("filejournal: remove temp freeze marker: %w", rmErr))
			}
		}
	}()
	if err := writeFileSynced(tmp, []byte(reason+"\n"), 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, j.frozenFile()); err != nil {
		return err
	}
	cleanup = false
	return syncDirFunc(j.stateDir)
}

func (j *Journal) freezeError(reason string, cause error) error {
	if freezeErr := j.Freeze(reason); freezeErr != nil {
		return errors.Join(cause, fmt.Errorf("filejournal: persist freeze marker: %w", freezeErr))
	}
	return cause
}

func writeFileSynced(path string, data []byte, perm fs.FileMode) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := f.Sync(); err != nil {
		return errors.Join(err, f.Close())
	}
	return f.Close()
}

type entryMeta struct {
	Target  string      `json:"target"`
	Existed bool        `json:"existed"`
	Mode    fs.FileMode `json:"mode,omitempty"`
	ModeSet bool        `json:"modeSet,omitempty"`
	SHA256  string      `json:"sha256,omitempty"`
}

// SnapshotTarget returns the recorded target path stored in snapID's metadata.
func (j *Journal) SnapshotTarget(snapID string) (string, error) {
	if j == nil {
		return "", errors.New("filejournal: journal is nil")
	}
	if snapID == "" || strings.ContainsAny(snapID, `/\`) || snapID == "." || snapID == ".." {
		return "", fmt.Errorf("filejournal: invalid snapshot ID %q", snapID)
	}
	rawMeta, err := os.ReadFile(filepath.Join(j.entriesDir(), snapID, "meta.json"))
	if err != nil {
		return "", err
	}
	var meta entryMeta
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		return "", err
	}
	return meta.Target, nil
}

// ResolveTargetPath resolves a raw tool path argument against the journal's
// working directory, applying the configured target validator when present.
func (j *Journal) ResolveTargetPath(rawPath string) (string, error) {
	if j == nil {
		return "", errors.New("filejournal: journal is nil")
	}
	if strings.TrimSpace(rawPath) == "" {
		return "", errors.New("filejournal: target path is required")
	}
	if validator := j.targetValidator(); validator != nil {
		return validator(rawPath)
	}
	return codingtools.ResolvePath(j.cwd, rawPath), nil
}

// PrepareFile captures the pre-image and SHA-256 of the single target file
// resolved via codingtools.ResolvePath(j.cwd, rawPath) (and validated via the
// configured target validator, if any).
func (j *Journal) PrepareFile(ctx context.Context, rawPath string) (snapID string, retErr error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if j == nil {
		return "", errors.New("filejournal: journal is nil")
	}
	if j.IsFrozen() {
		return "", fmt.Errorf("%w: %s", ErrJournalFrozen, j.FreezeReason())
	}
	target, err := j.ResolveTargetPath(rawPath)
	if err != nil {
		return "", err
	}
	if bound, ok := codingtools.BoundMutationTarget(ctx); ok {
		resolved, err := codingtools.CanonicalMutationKey(target)
		if err != nil {
			return "", err
		}
		if resolved != bound {
			return "", fmt.Errorf("filejournal: target changed while waiting for mutation lock")
		}
		target = bound
	}

	if err := mkdirAllSynced(j.entriesDir(), 0o700); err != nil {
		return "", err
	}
	snapID = "file-" + rand.Text()
	tmpDir := filepath.Join(j.entriesDir(), ".tmp-"+snapID)
	finalDir := filepath.Join(j.entriesDir(), snapID)
	if err := os.Mkdir(tmpDir, 0o700); err != nil {
		return "", err
	}
	cleanup := true
	defer func() {
		if cleanup {
			if rmErr := os.RemoveAll(tmpDir); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				retErr = errors.Join(retErr, fmt.Errorf("filejournal: remove temp snapshot dir: %w", rmErr))
			}
		}
	}()

	meta := entryMeta{Target: target}
	data, mode, err := j.readTarget(ctx, target)
	switch {
	case err == nil:
		sum := sha256.Sum256(data)
		meta.Existed = true
		meta.Mode = mode
		meta.ModeSet = true
		meta.SHA256 = hex.EncodeToString(sum[:])
		if err := writeFileSynced(filepath.Join(tmpDir, "preimage"), data, 0o600); err != nil {
			return "", err
		}
	case errors.Is(err, os.ErrNotExist):
		meta.Existed = false
	default:
		return "", err
	}

	rawMeta, err := json.Marshal(meta)
	if err != nil {
		return "", err
	}
	if err := writeFileSynced(filepath.Join(tmpDir, "meta.json"), rawMeta, 0o600); err != nil {
		return "", err
	}
	if err := syncDirFunc(tmpDir); err != nil {
		return "", err
	}
	if err := os.Rename(tmpDir, finalDir); err != nil {
		return "", err
	}
	cleanup = false
	if err := syncDirFunc(j.entriesDir()); err != nil {
		if rmErr := os.RemoveAll(finalDir); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return "", errors.Join(err, fmt.Errorf("filejournal: remove unsynced snapshot dir: %w", rmErr))
		}
		return "", err
	}
	return snapID, nil
}

// ctxReader stops a long pre-image read once ctx is canceled.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

func readRegularFile(ctx context.Context, root *os.Root, path string) ([]byte, fs.FileMode, error) {
	file, err := openFileNoFollow(root, path)
	if err != nil {
		return nil, 0, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, 0, errors.Join(err, file.Close())
	}
	if !info.Mode().IsRegular() {
		return nil, 0, errors.Join(fmt.Errorf("filejournal: %q is not a regular file", path), file.Close())
	}
	data, err := io.ReadAll(ctxReader{ctx: ctx, r: file})
	return data, info.Mode().Perm(), errors.Join(err, file.Close())
}

func (j *Journal) readTarget(ctx context.Context, target string) ([]byte, fs.FileMode, error) {
	validator := j.targetValidator()
	if validator == nil {
		return readRegularFile(ctx, nil, target)
	}
	root := canonicalizeTarget(j.cwd)
	relative, err := filepath.Rel(root, target)
	if err != nil {
		return nil, 0, err
	}
	parent, name, exists, err := openAuthorizedParentRoot(root, relative, false, validator)
	if err != nil {
		return nil, 0, err
	}
	if !exists {
		return nil, 0, os.ErrNotExist
	}
	data, mode, err := readRegularFile(ctx, parent, name)
	return data, mode, errors.Join(err, parent.Close())
}

// RestoreFile verifies the single-file pre-image SHA-256 and atomically restores
// the target file (or removes a newly created partial file). Corrupt or missing
// pre-images freeze the journal instead of writing unverified bytes.
func (j *Journal) RestoreFile(ctx context.Context, snapID string) error {
	return j.restoreFile(ctx, snapID, "")
}

// RestoreFileForIntent verifies both the intent path argument and the journal
// snapshot metadata target before restoring the pre-image.
func (j *Journal) RestoreFileForIntent(ctx context.Context, snapID, expectedRawPath string) error {
	return j.restoreFile(ctx, snapID, expectedRawPath)
}

func (j *Journal) restoreFile(ctx context.Context, snapID, expectedRawPath string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if j == nil {
		return errors.New("filejournal: journal is nil")
	}
	if j.IsFrozen() {
		return fmt.Errorf("%w: %s", ErrJournalFrozen, j.FreezeReason())
	}
	if snapID == "" || strings.ContainsAny(snapID, `/\`) || snapID == "." || snapID == ".." {
		return j.freezeError("invalid file journal snapshot ID", fmt.Errorf("%w: invalid snapshot ID %q", ErrJournalFrozen, snapID))
	}
	dir := filepath.Join(j.entriesDir(), snapID)
	rawMeta, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err != nil {
		return j.freezeError("file journal metadata missing: "+err.Error(), fmt.Errorf("%w: %w", ErrJournalFrozen, err))
	}
	var meta entryMeta
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		return j.freezeError("file journal metadata corrupt: "+err.Error(), fmt.Errorf("%w: %w", ErrJournalFrozen, err))
	}
	if strings.TrimSpace(meta.Target) == "" {
		return j.freezeError("file journal metadata missing target path", fmt.Errorf("%w: empty snapshot target", ErrJournalFrozen))
	}

	target := meta.Target
	if bound, ok := codingtools.BoundMutationTarget(ctx); ok && target != bound {
		return fmt.Errorf("filejournal: snapshot target %q differs from locked path %q", target, bound)
	}
	validator := j.targetValidator()
	if validator != nil {
		validatedMeta, err := validator(meta.Target)
		if err != nil {
			return fmt.Errorf("filejournal: snapshot target rejected: %w", err)
		}
		if expectedRawPath != "" {
			validatedIntent, err := validator(expectedRawPath)
			if err != nil {
				return fmt.Errorf("filejournal: intent target rejected: %w", err)
			}
			if filepath.Clean(validatedIntent) != filepath.Clean(validatedMeta) {
				return fmt.Errorf("filejournal: recovery target mismatch: intent %q != snapshot %q", validatedIntent, validatedMeta)
			}
		}
		target = validatedMeta
	} else if expectedRawPath != "" {
		expectedTarget := codingtools.ResolvePath(j.cwd, expectedRawPath)
		if canonicalizeTarget(expectedTarget) != canonicalizeTarget(meta.Target) {
			return j.freezeError(
				fmt.Sprintf("file journal target mismatch: intent %q != snapshot %q", expectedTarget, meta.Target),
				fmt.Errorf("%w: recovery target mismatch", ErrJournalFrozen),
			)
		}
	}

	if validator != nil {
		if j.beforeRestoreParentOpen != nil {
			j.beforeRestoreParentOpen()
		}
		return j.restoreUnderValidatedRoot(dir, meta, target, validator)
	}

	if !meta.Existed {
		if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := syncDir(filepath.Dir(target)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	data, perm, err := j.loadVerifiedPreimage(dir, meta, target)
	if err != nil {
		return err
	}
	return atomicWriteFile(target, data, perm)
}

func (j *Journal) loadVerifiedPreimage(dir string, meta entryMeta, target string) ([]byte, fs.FileMode, error) {
	// Rollback reads must finish regardless of cancellation: a canceled read
	// would freeze the journal instead of restoring the pre-image.
	data, _, err := readRegularFile(context.Background(), nil, filepath.Join(dir, "preimage"))
	if err != nil {
		return nil, 0, j.freezeError("file journal preimage missing: "+err.Error(), fmt.Errorf("%w: %w", ErrJournalFrozen, err))
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != meta.SHA256 {
		return nil, 0, j.freezeError("file journal preimage SHA-256 mismatch for "+target, fmt.Errorf("%w: preimage checksum mismatch", ErrJournalFrozen))
	}
	perm := meta.Mode
	if perm == 0 && !meta.ModeSet {
		perm = 0o644
	}
	return data, perm, nil
}

// restoreUnderValidatedRoot traverses progressively from os.OpenRoot(canonRoot)
// via step-by-step O_NOFOLLOW child handles (verifying every parent component is
// not a symlink and passes validator) and performs atomic write or unlink
// directly on the authorized parent directory handle.
func (j *Journal) restoreUnderValidatedRoot(
	dir string,
	meta entryMeta,
	target string,
	validator func(string) (string, error),
) error {
	canonRoot := canonicalizeTarget(j.cwd)
	rel, err := filepath.Rel(canonRoot, filepath.Clean(target))
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("filejournal: validated target %q escapes workspace root %q", target, canonRoot)
	}

	var (
		data []byte
		perm fs.FileMode
	)
	if meta.Existed {
		data, perm, err = j.loadVerifiedPreimage(dir, meta, target)
		if err != nil {
			return err
		}
	}

	parentRoot, baseName, exists, err := openAuthorizedParentRoot(canonRoot, rel, meta.Existed, validator)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	defer func() { _ = parentRoot.Close() }()

	// Verify final component is not a symlink before unlinking or overwriting.
	if info, lstatErr := parentRoot.Lstat(baseName); lstatErr == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("filejournal: refusing to mutate symlink target %q", target)
		}
	} else if !errors.Is(lstatErr, os.ErrNotExist) {
		return lstatErr
	}

	if !meta.Existed {
		if err := parentRoot.Remove(baseName); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return syncRootDir(parentRoot)
	}
	return atomicWriteInRoot(parentRoot, baseName, data, perm)
}

func openAuthorizedParentRoot(
	canonRoot, rel string,
	createParents bool,
	validator func(string) (string, error),
) (*os.Root, string, bool, error) {
	rel = filepath.Clean(rel)
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return nil, "", false, fmt.Errorf("filejournal: invalid relative target %q", rel)
	}
	baseName := filepath.Base(rel)
	dirPart := filepath.Dir(rel)

	curRoot, err := os.OpenRoot(canonRoot)
	if err != nil {
		return nil, "", false, err
	}
	curAbs := canonRoot

	if dirPart != "." {
		for _, seg := range strings.Split(filepath.ToSlash(dirPart), "/") {
			if seg == "" || seg == "." {
				continue
			}
			curAbs = filepath.Join(curAbs, seg)
			if _, err := validator(curAbs); err != nil {
				_ = curRoot.Close()
				return nil, "", false, fmt.Errorf("filejournal: parent directory %q rejected by policy: %w", curAbs, err)
			}
			info, err := curRoot.Lstat(seg)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					if !createParents {
						_ = curRoot.Close()
						return nil, "", false, nil
					}
					if mkErr := curRoot.Mkdir(seg, 0o755); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
						_ = curRoot.Close()
						return nil, "", false, mkErr
					}
					if syncErr := syncRootDir(curRoot); syncErr != nil {
						_ = curRoot.Close()
						return nil, "", false, syncErr
					}
					info, err = curRoot.Lstat(seg)
					if err != nil {
						_ = curRoot.Close()
						return nil, "", false, err
					}
				} else {
					_ = curRoot.Close()
					return nil, "", false, err
				}
			}
			if info.Mode()&os.ModeSymlink != 0 {
				_ = curRoot.Close()
				return nil, "", false, fmt.Errorf("filejournal: refusing symlink parent directory component %q", curAbs)
			}
			if !info.IsDir() {
				_ = curRoot.Close()
				return nil, "", false, fmt.Errorf("filejournal: parent component %q is not a directory", curAbs)
			}
			childRoot, err := openChildRootNoFollow(curRoot, seg)
			if err != nil {
				_ = curRoot.Close()
				return nil, "", false, err
			}
			_ = curRoot.Close()
			curRoot = childRoot
		}
	}
	return curRoot, baseName, true, nil
}

func atomicWriteInRoot(parent *os.Root, baseName string, data []byte, perm fs.FileMode) (retErr error) {
	tmpName := ".dura-fj-" + rand.Text()
	f, err := parent.OpenFile(tmpName, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			if rmErr := parent.Remove(tmpName); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				retErr = errors.Join(retErr, fmt.Errorf("filejournal: remove temp restore file %q: %w", tmpName, rmErr))
			}
		}
	}()
	if _, err := f.Write(data); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := f.Chmod(perm); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := f.Sync(); err != nil {
		return errors.Join(err, f.Close())
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := parent.Rename(tmpName, baseName); err != nil {
		return err
	}
	cleanup = false
	return syncRootDir(parent)
}

func canonicalizeTarget(path string) string {
	clean := filepath.Clean(path)
	cur := clean
	var tail []string
	for {
		if realPath, err := filepath.EvalSymlinks(cur); err == nil {
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, realPath)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Clean(filepath.Join(parts...))
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return clean
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

// CleanupFile removes a single-file journal entry after receipt settlement.
func (j *Journal) CleanupFile(snapID string) {
	if j == nil || snapID == "" || snapID == "." || snapID == ".." || strings.ContainsAny(snapID, `/\`) {
		return
	}
	if err := os.RemoveAll(filepath.Join(j.entriesDir(), snapID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("filejournal: snapshot cleanup failed", "snapshot", snapID, "error", err)
	}
}

// Wrap attaches single-file ReplayContained crash recovery hooks to "write" and
// "edit" tools while leaving read-only tools ReplaySafe and shell/external tools
// ReplayUnsafe.
func Wrap(tools []agent.Tool, j *Journal) []agent.Tool {
	if j == nil {
		return tools
	}
	recovery := &durable.ToolRecovery{
		Prepare: func(ctx context.Context, _ string, rawArgs json.RawMessage) (string, error) {
			path, err := extractPathArg(rawArgs)
			if err != nil {
				return "", err
			}
			return j.PrepareFile(ctx, path)
		},
		Recover: func(ctx context.Context, intent durable.ToolIntent) error {
			path, err := extractPathArg(intent.Arguments)
			if err != nil {
				return err
			}
			return j.RestoreFileForIntent(ctx, intent.SnapshotRef, path)
		},
		Cleanup: func(_ context.Context, snapshotRef string) {
			j.CleanupFile(snapshotRef)
		},
	}
	wrapped := make([]agent.Tool, len(tools))
	for i, t := range tools {
		switch t.Spec().Name {
		case "write", "edit":
			wrapped[i] = containedFileTool{inner: t, journal: j, recovery: recovery}
		default:
			wrapped[i] = t
		}
	}
	return wrapped
}

func extractPathArg(raw json.RawMessage) (string, error) {
	var args struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return "", fmt.Errorf("filejournal: decode path argument: %w", err)
	}
	if strings.TrimSpace(args.Path) == "" {
		return "", errors.New("filejournal: missing path argument for file recovery")
	}
	return args.Path, nil
}

type containedFileTool struct {
	inner    agent.Tool
	journal  *Journal
	recovery *durable.ToolRecovery
}

func (t containedFileTool) Spec() agent.ToolSpec {
	spec := t.inner.Spec()
	spec.ExecutionMode = agent.ToolExecutionSequential
	return spec
}

func (t containedFileTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayContained }

func (t containedFileTool) ToolRecovery() *durable.ToolRecovery { return t.recovery }

// ResolveContainedPath returns the canonical target path of this tool's
// arguments under the journal's working directory and policy.
func (t containedFileTool) ResolveContainedPath(args json.RawMessage) (string, error) {
	path, err := extractPathArg(args)
	if err != nil {
		return "", err
	}
	return t.journal.ResolveTargetPath(path)
}

func (t containedFileTool) DurableToolVersion() string {
	if v, ok := t.inner.(interface{ DurableToolVersion() string }); ok {
		return v.DurableToolVersion() + "/filejournal"
	}
	return "1/filejournal"
}

func (t containedFileTool) Execute(ctx context.Context, args json.RawMessage, update func(string)) ([]agent.Block, error) {
	if t.journal.IsFrozen() {
		return nil, fmt.Errorf("%w: %s", ErrJournalFrozen, t.journal.FreezeReason())
	}
	return t.inner.Execute(ctx, args, update)
}

func syncAncestors(dir string) error {
	cur := filepath.Clean(dir)
	for {
		if err := syncDirFunc(cur); err != nil {
			// Stop only when ascending into an unreadable system ancestor above the
			// journal tree; never ignore real I/O or non-permission errors.
			if errors.Is(err, os.ErrPermission) {
				return nil
			}
			return err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return nil
		}
		cur = parent
	}
}

func mkdirAllSynced(dir string, perm fs.FileMode) error {
	dir = filepath.Clean(dir)
	var missing []string
	cur := dir
	for {
		if _, err := os.Stat(cur); err == nil {
			break
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		missing = append(missing, cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	if len(missing) == 0 {
		return nil
	}
	// Create and sync one directory level at a time (top-down). If syncing a newly
	// created directory or its parent fails, remove the empty newly created
	// directory so a retry cannot mistake it for an already-durable directory.
	for i := len(missing) - 1; i >= 0; i-- {
		target := missing[i]
		createdByUs := false
		if err := os.Mkdir(target, perm); err == nil {
			createdByUs = true
		} else if !errors.Is(err, os.ErrExist) {
			return err
		}
		if err := syncDirFunc(target); err != nil {
			if createdByUs {
				if rmErr := os.Remove(target); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
					return errors.Join(err, fmt.Errorf("filejournal: rollback unsynced dir %q: %w", target, rmErr))
				}
			}
			return err
		}
		if parent := filepath.Dir(target); parent != target {
			if err := syncDirFunc(parent); err != nil {
				if createdByUs {
					if rmErr := os.Remove(target); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
						return errors.Join(err, fmt.Errorf("filejournal: rollback unsynced dir %q: %w", target, rmErr))
					}
				}
				return err
			}
		}
	}
	return nil
}

func atomicWriteFile(target string, data []byte, perm fs.FileMode) (retErr error) {
	dir := filepath.Dir(target)
	if err := mkdirAllSynced(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".dura-fj-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			if rmErr := os.Remove(tmpPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				retErr = errors.Join(retErr, fmt.Errorf("filejournal: remove temp restore file %q: %w", tmpPath, rmErr))
			}
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		return errors.Join(err, tmp.Close())
	}
	if err := tmp.Chmod(perm); err != nil {
		return errors.Join(err, tmp.Close())
	}
	if err := tmp.Sync(); err != nil {
		return errors.Join(err, tmp.Close())
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return err
	}
	cleanup = false
	return syncDir(dir)
}
