// Package sandbox provides isolated workspace handles, immutable snapshots,
// and ephemeral networkless Docker execution for Contained durable recovery.
package sandbox

import (
	"bytes"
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
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

const defaultMaxWorkspaceBytes int64 = 64 << 20

// ErrWorkspaceFrozen is returned when recovery cannot verify snapshot or container safety.
var ErrWorkspaceFrozen = errors.New("sandbox: workspace is frozen")

// WorkspaceHandle represents either a shared read-only view or an exclusive
// private working copy with out-of-mount immutable snapshots.
type WorkspaceHandle struct {
	mu       sync.Mutex
	source   string
	stateDir string
	private  bool
	readOnly bool
	maxBytes int64
}

// OpenReadOnly creates a read-only workspace handle over sourceDir.
func OpenReadOnly(sourceDir string) (*WorkspaceHandle, error) {
	abs, err := resolveDir(sourceDir)
	if err != nil {
		return nil, err
	}
	return &WorkspaceHandle{source: abs, readOnly: true}, nil
}

// OpenPrivateCopy opens or creates an exclusive private working copy of sourceDir
// stored under stateDir (which must live outside sourceDir and outside the mount).
func OpenPrivateCopy(sourceDir, stateDir string) (*WorkspaceHandle, error) {
	src, err := resolveDir(sourceDir)
	if err != nil {
		return nil, err
	}
	stateAbs, err := filepath.Abs(stateDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(stateAbs, 0o755); err != nil {
		return nil, err
	}
	stateReal, err := filepath.EvalSymlinks(stateAbs)
	if err != nil {
		return nil, err
	}
	if rel, err := filepath.Rel(src, stateReal); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil, errors.New("sandbox: stateDir must be outside sourceDir")
	}
	ws := &WorkspaceHandle{
		source:   src,
		stateDir: stateReal,
		private:  true,
		maxBytes: defaultMaxWorkspaceBytes,
	}
	if err := os.MkdirAll(ws.snapshotsDir(), 0o755); err != nil {
		return nil, err
	}
	if _, err := os.Lstat(ws.liveLink()); errors.Is(err, os.ErrNotExist) {
		baseDir := ws.baseDir()
		if err := copyTree(src, baseDir, ws.maxBytes); err != nil {
			return nil, fmt.Errorf("sandbox: initialize base copy: %w", err)
		}
		initWork := filepath.Join(ws.stateDir, "work-init")
		if err := copyTree(baseDir, initWork, ws.maxBytes); err != nil {
			return nil, fmt.Errorf("sandbox: initialize live copy: %w", err)
		}
		if err := ws.switchLive("work-init"); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	return ws, nil
}

func (w *WorkspaceHandle) IsPrivate() bool { return w.private }
func (w *WorkspaceHandle) ReadOnly() bool  { return w.readOnly }
func (w *WorkspaceHandle) StateDir() string { return w.stateDir }

func (w *WorkspaceHandle) liveLink() string     { return filepath.Join(w.stateDir, "live") }
func (w *WorkspaceHandle) baseDir() string      { return filepath.Join(w.stateDir, "base") }
func (w *WorkspaceHandle) snapshotsDir() string { return filepath.Join(w.stateDir, "snapshots") }
func (w *WorkspaceHandle) frozenFile() string   { return filepath.Join(w.stateDir, "frozen") }

// WorkDir returns the current directory exposed to tools and containers.
func (w *WorkspaceHandle) WorkDir() (string, error) {
	if !w.private {
		return w.source, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	target, err := filepath.EvalSymlinks(w.liveLink())
	if err != nil {
		return "", fmt.Errorf("sandbox: resolve live workspace: %w", err)
	}
	return target, nil
}

// IsFrozen reports whether recovery safety froze this workspace.
func (w *WorkspaceHandle) IsFrozen() bool {
	if !w.private {
		return false
	}
	_, err := os.Stat(w.frozenFile())
	return err == nil
}

// FreezeReason returns the recorded freeze explanation, if any.
func (w *WorkspaceHandle) FreezeReason() string {
	if !w.private {
		return ""
	}
	data, err := os.ReadFile(w.frozenFile())
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

// Freeze persists a freeze marker refusing future writes until manual resolution.
func (w *WorkspaceHandle) Freeze(reason string) error {
	if !w.private {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	tmp := w.frozenFile() + ".tmp"
	if err := os.WriteFile(tmp, []byte(reason+"\n"), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, w.frozenFile())
}

type snapshotEntry struct {
	Path   string      `json:"path"`
	Kind   string      `json:"kind"` // file | dir | symlink
	Mode   fs.FileMode `json:"mode"`
	SHA256 string      `json:"sha256,omitempty"`
	Target string      `json:"target,omitempty"`
}

type snapshotManifest struct {
	Entries []snapshotEntry `json:"entries"`
}

// Snapshot atomically captures the current private working copy with a SHA-256 manifest.
func (w *WorkspaceHandle) Snapshot(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if !w.private || w.readOnly {
		return "", errors.New("sandbox: snapshots require a writable private workspace")
	}
	if w.IsFrozen() {
		return "", fmt.Errorf("%w: %s", ErrWorkspaceFrozen, w.FreezeReason())
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	liveDir, err := filepath.EvalSymlinks(w.liveLink())
	if err != nil {
		return "", err
	}
	snapID := "snap-" + rand.Text()
	tmpDir := filepath.Join(w.snapshotsDir(), ".tmp-"+snapID)
	finalDir := filepath.Join(w.snapshotsDir(), snapID)
	dataDir := filepath.Join(tmpDir, "data")
	if err := copyTree(liveDir, dataDir, w.maxBytes); err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", err
	}
	manifest, err := buildManifest(dataDir)
	if err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", err
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", err
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "manifest.json"), raw, 0o644); err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", err
	}
	if err := os.Rename(tmpDir, finalDir); err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", err
	}
	return snapID, nil
}

// Restore verifies snapshot integrity, copies it to a fresh directory, and atomically
// switches the live symlink pointer. Corrupt snapshots freeze the workspace.
func (w *WorkspaceHandle) Restore(ctx context.Context, snapID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !w.private || w.readOnly {
		return errors.New("sandbox: restore requires a writable private workspace")
	}
	if w.IsFrozen() {
		return fmt.Errorf("%w: %s", ErrWorkspaceFrozen, w.FreezeReason())
	}
	if err := w.verifySnapshot(snapID); err != nil {
		_ = w.Freeze("snapshot verification failed: " + err.Error())
		return fmt.Errorf("%w: %v", ErrWorkspaceFrozen, err)
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	oldDir, _ := filepath.EvalSymlinks(w.liveLink())
	newName := "work-" + rand.Text()
	newDir := filepath.Join(w.stateDir, newName)
	snapData := filepath.Join(w.snapshotsDir(), snapID, "data")
	if err := copyTree(snapData, newDir, w.maxBytes); err != nil {
		_ = os.RemoveAll(newDir)
		return err
	}
	if err := w.switchLive(newName); err != nil {
		_ = os.RemoveAll(newDir)
		return err
	}
	if oldDir != "" && oldDir != newDir {
		_ = os.RemoveAll(oldDir)
	}
	return nil
}

func (w *WorkspaceHandle) verifySnapshot(snapID string) error {
	if snapID == "" || strings.ContainsAny(snapID, `/\`) || snapID == "." || snapID == ".." {
		return errors.New("invalid snapshot ID")
	}
	snapDir := filepath.Join(w.snapshotsDir(), snapID)
	raw, err := os.ReadFile(filepath.Join(snapDir, "manifest.json"))
	if err != nil {
		return fmt.Errorf("read manifest: %w", err)
	}
	var want snapshotManifest
	if err := json.Unmarshal(raw, &want); err != nil {
		return fmt.Errorf("decode manifest: %w", err)
	}
	got, err := buildManifest(filepath.Join(snapDir, "data"))
	if err != nil {
		return fmt.Errorf("scan snapshot data: %w", err)
	}
	if len(want.Entries) != len(got.Entries) {
		return fmt.Errorf("entry count mismatch: want %d got %d", len(want.Entries), len(got.Entries))
	}
	for i := range want.Entries {
		if want.Entries[i] != got.Entries[i] {
			return fmt.Errorf("corrupted entry %q", want.Entries[i].Path)
		}
	}
	return nil
}

func (w *WorkspaceHandle) switchLive(targetName string) error {
	tmpLink := filepath.Join(w.stateDir, ".live-"+rand.Text())
	if err := os.Symlink(targetName, tmpLink); err != nil {
		return err
	}
	if err := os.Rename(tmpLink, w.liveLink()); err != nil {
		_ = os.Remove(tmpLink)
		return err
	}
	return nil
}

// CleanupSnapshot removes a single snapshot directory after receipt settlement.
func (w *WorkspaceHandle) CleanupSnapshot(snapID string) {
	if !w.private || snapID == "" || strings.ContainsAny(snapID, `/\`) {
		return
	}
	_ = os.RemoveAll(filepath.Join(w.snapshotsDir(), snapID))
}

// GCOrphanSnapshots removes any snapshot not present in referenced.
func (w *WorkspaceHandle) GCOrphanSnapshots(referenced map[string]bool) error {
	if !w.private {
		return nil
	}
	entries, err := os.ReadDir(w.snapshotsDir())
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !referenced[e.Name()] {
			_ = os.RemoveAll(filepath.Join(w.snapshotsDir(), e.Name()))
		}
	}
	return nil
}

// ExportDiff returns a unified diff from the initial base copy to the current private copy.
func (w *WorkspaceHandle) ExportDiff(ctx context.Context) (string, error) {
	if !w.private {
		return "", errors.New("sandbox: ExportDiff requires a private workspace")
	}
	liveDir, err := w.WorkDir()
	if err != nil {
		return "", err
	}
	base := w.baseDir()
	cmd := exec.CommandContext(ctx, "git", "diff", "--no-index", "--no-ext-diff", "--", base, liveDir)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err = cmd.Run()
	if err != nil {
		var exitErr *exec.ExitError
		// git diff --no-index exits 1 when differences exist.
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
			return "", fmt.Errorf("sandbox: git diff failed: %w: %s", err, strings.TrimSpace(out.String()))
		}
	}
	diff := out.String()
	diff = strings.ReplaceAll(diff, "a"+base+"/", "a/")
	diff = strings.ReplaceAll(diff, "b"+liveDir+"/", "b/")
	diff = strings.ReplaceAll(diff, base+"/", "")
	diff = strings.ReplaceAll(diff, liveDir+"/", "")
	return diff, nil
}

func resolveDir(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	realPath, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(realPath)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("sandbox: %q is not a directory", dir)
	}
	return realPath, nil
}

func copyTree(src, dst string, maxBytes int64) error {
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	var total int64
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if d.Name() == ".git" {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		target := filepath.Join(dst, rel)
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		mode := info.Mode()
		switch {
		case mode.IsDir():
			return os.MkdirAll(target, mode.Perm()|0o700)
		case mode&os.ModeSymlink != 0:
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(link, target)
		case mode.IsRegular():
			total += info.Size()
			if maxBytes > 0 && total > maxBytes {
				return fmt.Errorf("sandbox: workspace exceeds size limit (%d bytes)", maxBytes)
			}
			return copyFile(path, target, mode.Perm())
		default:
			return fmt.Errorf("sandbox: unsupported special file %q (%s)", rel, mode)
		}
	})
}

func copyFile(src, dst string, perm fs.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	return errors.Join(copyErr, closeErr)
}

func buildManifest(root string) (snapshotManifest, error) {
	var entries []snapshotEntry
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil || rel == "." {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		entry := snapshotEntry{Path: filepath.ToSlash(rel), Mode: info.Mode().Perm()}
		switch {
		case info.Mode().IsDir():
			entry.Kind = "dir"
		case info.Mode()&os.ModeSymlink != 0:
			entry.Kind = "symlink"
			target, err := os.Readlink(path)
			if err != nil {
				return err
			}
			entry.Target = target
		case info.Mode().IsRegular():
			entry.Kind = "file"
			sum, err := hashFile(path)
			if err != nil {
				return err
			}
			entry.SHA256 = sum
		default:
			return fmt.Errorf("unsupported file type %s", rel)
		}
		entries = append(entries, entry)
		return nil
	})
	if err != nil {
		return snapshotManifest{}, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	return snapshotManifest{Entries: entries}, nil
}

func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
