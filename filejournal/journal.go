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
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/durable"
)

// ErrJournalFrozen is returned when recovery cannot verify pre-image integrity.
var ErrJournalFrozen = errors.New("filejournal: journal is frozen")

// Journal stores single-file pre-images and SHA-256 digests under stateDir so
// durable ReplayContained write/edit intents can roll back partial or unreceipted
// mutations and replay cleanly after a crash.
type Journal struct {
	mu       sync.Mutex
	cwd      string
	stateDir string
}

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
	if err := os.MkdirAll(stateAbs, 0o700); err != nil {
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
	if err := os.MkdirAll(j.entriesDir(), 0o700); err != nil {
		return nil, err
	}
	return j, nil
}

func (j *Journal) CWD() string      { return j.cwd }
func (j *Journal) StateDir() string { return j.stateDir }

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
func (j *Journal) Freeze(reason string) error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	tmp := j.frozenFile() + ".tmp"
	if err := os.WriteFile(tmp, []byte(reason+"\n"), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, j.frozenFile())
}

type entryMeta struct {
	Target  string      `json:"target"`
	Existed bool        `json:"existed"`
	Mode    fs.FileMode `json:"mode,omitempty"`
	SHA256  string      `json:"sha256,omitempty"`
}

// PrepareFile captures the pre-image and SHA-256 of the single target file
// resolved via codingtools.ResolvePath(j.cwd, rawPath).
func (j *Journal) PrepareFile(ctx context.Context, rawPath string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if j == nil {
		return "", errors.New("filejournal: journal is nil")
	}
	if j.IsFrozen() {
		return "", fmt.Errorf("%w: %s", ErrJournalFrozen, j.FreezeReason())
	}
	if strings.TrimSpace(rawPath) == "" {
		return "", errors.New("filejournal: target path is required")
	}
	target := codingtools.ResolvePath(j.cwd, rawPath)

	snapID := "file-" + rand.Text()
	tmpDir := filepath.Join(j.entriesDir(), ".tmp-"+snapID)
	finalDir := filepath.Join(j.entriesDir(), snapID)
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		return "", err
	}

	meta := entryMeta{Target: target}
	info, err := os.Stat(target)
	switch {
	case err == nil:
		if info.IsDir() {
			_ = os.RemoveAll(tmpDir)
			return "", fmt.Errorf("filejournal: target %q is a directory", rawPath)
		}
		data, readErr := os.ReadFile(target)
		if readErr != nil {
			_ = os.RemoveAll(tmpDir)
			return "", readErr
		}
		sum := sha256.Sum256(data)
		meta.Existed = true
		meta.Mode = info.Mode().Perm()
		meta.SHA256 = hex.EncodeToString(sum[:])
		if err := os.WriteFile(filepath.Join(tmpDir, "preimage"), data, 0o600); err != nil {
			_ = os.RemoveAll(tmpDir)
			return "", err
		}
	case errors.Is(err, os.ErrNotExist):
		meta.Existed = false
	default:
		_ = os.RemoveAll(tmpDir)
		return "", err
	}

	rawMeta, err := json.Marshal(meta)
	if err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", err
	}
	if err := os.WriteFile(filepath.Join(tmpDir, "meta.json"), rawMeta, 0o600); err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", err
	}
	if err := os.Rename(tmpDir, finalDir); err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", err
	}
	return snapID, nil
}

// RestoreFile verifies the single-file pre-image SHA-256 and atomically restores
// the target file (or removes a newly created partial file). Corrupt or missing
// pre-images freeze the journal instead of writing unverified bytes.
func (j *Journal) RestoreFile(ctx context.Context, snapID string) error {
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
		_ = j.Freeze("invalid file journal snapshot ID")
		return fmt.Errorf("%w: invalid snapshot ID %q", ErrJournalFrozen, snapID)
	}
	dir := filepath.Join(j.entriesDir(), snapID)
	rawMeta, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err != nil {
		_ = j.Freeze("file journal metadata missing: " + err.Error())
		return fmt.Errorf("%w: %v", ErrJournalFrozen, err)
	}
	var meta entryMeta
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		_ = j.Freeze("file journal metadata corrupt: " + err.Error())
		return fmt.Errorf("%w: %v", ErrJournalFrozen, err)
	}
	if !meta.Existed {
		if err := os.Remove(meta.Target); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	data, err := os.ReadFile(filepath.Join(dir, "preimage"))
	if err != nil {
		_ = j.Freeze("file journal preimage missing: " + err.Error())
		return fmt.Errorf("%w: %v", ErrJournalFrozen, err)
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != meta.SHA256 {
		_ = j.Freeze("file journal preimage SHA-256 mismatch for " + meta.Target)
		return fmt.Errorf("%w: preimage checksum mismatch", ErrJournalFrozen)
	}
	perm := meta.Mode
	if perm == 0 {
		perm = 0o644
	}
	return atomicWriteFile(meta.Target, data, perm)
}

// CleanupFile removes a single-file journal entry after receipt settlement.
func (j *Journal) CleanupFile(snapID string) {
	if j == nil || snapID == "" || strings.ContainsAny(snapID, `/\`) {
		return
	}
	_ = os.RemoveAll(filepath.Join(j.entriesDir(), snapID))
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
			return j.RestoreFile(ctx, intent.SnapshotRef)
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

func atomicWriteFile(target string, data []byte, perm fs.FileMode) error {
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".gopi-fj-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return err
	}
	cleanup = false
	return nil
}
