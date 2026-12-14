package orchestrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/filejournal"
)

// confinedSubagentBackend wraps RestrictedHostBackend to block access to SQLite
// session databases, owner lock files, subagent state directories, and journals.
type confinedSubagentBackend struct {
	inner            *codingtools.RestrictedHostBackend
	allowSandboxBash bool
}

func newConfinedSubagentBackend(root string, readOnly bool) (*confinedSubagentBackend, error) {
	inner, err := codingtools.NewRestrictedHostBackend(root, readOnly)
	if err != nil {
		return nil, err
	}
	return &confinedSubagentBackend{inner: inner}, nil
}

func newConfinedSubagentBackendWithReadableRoots(root string, readOnly bool, readableRoots []string) (*confinedSubagentBackend, error) {
	inner, err := codingtools.NewRestrictedHostBackendWithReadableRoots(root, readOnly, readableRoots)
	if err != nil {
		return nil, err
	}
	return &confinedSubagentBackend{inner: inner}, nil
}

func newSandboxedSubagentBackend(root string, runner codingtools.CommandRunner, policy codingtools.SandboxPolicy) (*confinedSubagentBackend, error) {
	inner, err := codingtools.NewRestrictedHostBackendWithSandbox(root, false, runner, policy)
	if err != nil {
		return nil, err
	}
	return &confinedSubagentBackend{inner: inner, allowSandboxBash: true}, nil
}

func newReadOnlySandboxedSubagentBackend(root string, policy codingtools.SandboxPolicy) (*confinedSubagentBackend, error) {
	inner, err := codingtools.NewRestrictedHostBackendWithSandbox(root, true, nil, policy)
	if err != nil {
		return nil, err
	}
	return &confinedSubagentBackend{inner: inner}, nil
}

func isForbiddenSubagentPath(rel string) bool {
	cleaned := filepath.Clean(rel)
	if cleaned == "." {
		return false
	}
	parts := strings.Split(filepath.ToSlash(cleaned), "/")
	for _, seg := range parts {
		lower := strings.ToLower(seg)
		if lower == "journals" ||
			lower == ".subagents" ||
			strings.HasSuffix(lower, ".subagents") ||
			lower == ".journal" ||
			strings.HasSuffix(lower, ".journal") ||
			strings.Contains(lower, ".sqlite") ||
			strings.HasSuffix(lower, ".db") ||
			strings.Contains(lower, ".db-") ||
			strings.HasSuffix(lower, ".db.wal") ||
			strings.HasSuffix(lower, ".db.shm") ||
			strings.HasSuffix(lower, ".db.journal") ||
			strings.HasSuffix(lower, ".dura-owner.lock") {
			return true
		}
	}
	return false
}

func (b *confinedSubagentBackend) resolveAuthorizedPath(rawPath string, write bool) (string, error) {
	if pol := b.inner.SandboxPolicy(); pol != nil {
		canonAbs, err := b.inner.ResolveAuthorizedTarget(rawPath, write)
		if err != nil {
			return "", err
		}
		if canonRel, err := filepath.Rel(b.inner.Root(), canonAbs); err == nil {
			canonRel = filepath.Clean(canonRel)
			if canonRel != ".." && !strings.HasPrefix(canonRel, ".."+string(filepath.Separator)) && !filepath.IsAbs(canonRel) {
				if isForbiddenSubagentPath(canonRel) {
					return "", fmt.Errorf("orchestrate: path %q targets a protected database or journal location", rawPath)
				}
				return canonRel, nil
			}
		}
		if !write {
			for _, r := range b.inner.ReadableRoots() {
				if rel, err := filepath.Rel(r, canonAbs); err == nil {
					rel = filepath.Clean(rel)
					if rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
						if isForbiddenSubagentPath(rel) {
							return "", fmt.Errorf("orchestrate: path %q targets a protected database or journal location", rawPath)
						}
						return canonAbs, nil
					}
				}
			}
			if pol.AllowExternalRead {
				if isForbiddenSubagentPath(canonAbs) {
					return "", fmt.Errorf("orchestrate: path %q targets a protected database or journal location", rawPath)
				}
				return canonAbs, nil
			}
		}
		return "", fmt.Errorf("orchestrate: path %q escapes confined root", rawPath)
	}
	rel, err := codingtools.ConfineRelativePath(b.inner.Root(), rawPath)
	if err != nil {
		if !write {
			for _, r := range b.inner.ReadableRoots() {
				if rRel, rErr := codingtools.ConfineRelativePath(r, rawPath); rErr == nil {
					if isForbiddenSubagentPath(rRel) {
						return "", fmt.Errorf("orchestrate: path %q targets a protected database or journal location", rawPath)
					}
					full := r
					if rRel != "." {
						full = filepath.Join(r, rRel)
					}
					canonAbs, cErr := CanonicalLeasePath(full)
					if cErr != nil {
						return "", cErr
					}
					if canonAbs != r && !isPathAncestor(r, canonAbs) {
						return "", fmt.Errorf("orchestrate: path %q escapes readable root", rawPath)
					}
					return canonAbs, nil
				}
			}
		}
		return "", err
	}
	if isForbiddenSubagentPath(rel) {
		return "", fmt.Errorf("orchestrate: path %q targets a protected database or journal location", rawPath)
	}
	full := b.inner.Root()
	if rel != "." {
		full = filepath.Join(b.inner.Root(), rel)
	}
	canonAbs, err := CanonicalLeasePath(full)
	if err != nil {
		return "", err
	}
	if canonAbs != b.inner.Root() && !isPathAncestor(b.inner.Root(), canonAbs) {
		return "", fmt.Errorf("orchestrate: path %q escapes confined root", rawPath)
	}
	canonRel, err := filepath.Rel(b.inner.Root(), canonAbs)
	if err != nil {
		return "", err
	}
	canonRel = filepath.Clean(canonRel)
	if canonRel == ".." || strings.HasPrefix(canonRel, ".."+string(filepath.Separator)) || filepath.IsAbs(canonRel) {
		return "", fmt.Errorf("orchestrate: path %q escapes confined root", rawPath)
	}
	if isForbiddenSubagentPath(canonRel) {
		return "", fmt.Errorf("orchestrate: path %q targets a protected database or journal location", rawPath)
	}
	return canonRel, nil
}

func (b *confinedSubagentBackend) validateAbsolutePath(rawPath string) (string, error) {
	rel, err := b.resolveAuthorizedPath(rawPath, true)
	if err != nil {
		return "", err
	}
	if rel == "." {
		return b.inner.Root(), nil
	}
	return filepath.Join(b.inner.Root(), rel), nil
}

// ResolveAuthorizedWriteTarget resolves rawPath to its canonical authorized
// absolute write path under the subagent's confined root.
func (b *confinedSubagentBackend) ResolveAuthorizedWriteTarget(rawPath string) (string, error) {
	if b.ReadOnly() {
		return "", errors.New("workspace is read-only")
	}
	return b.validateAbsolutePath(rawPath)
}

func (b *confinedSubagentBackend) Root() string            { return b.inner.Root() }
func (b *confinedSubagentBackend) ReadOnly() bool          { return b.inner.ReadOnly() }
func (b *confinedSubagentBackend) ReadableRoots() []string { return b.inner.ReadableRoots() }
func (b *confinedSubagentBackend) Version() string {
	return "subagent/" + b.inner.Version()
}

func (b *confinedSubagentBackend) SandboxPolicy() *codingtools.NormalizedSandboxPolicy {
	return b.inner.SandboxPolicy()
}

func (b *confinedSubagentBackend) SearchOpenProbe() func(string) {
	return b.inner.SearchOpenProbe()
}

func (b *confinedSubagentBackend) Close() error {
	if b == nil || b.inner == nil {
		return nil
	}
	return b.inner.Close()
}

func (b *confinedSubagentBackend) ReadFile(ctx context.Context, relPath string) ([]byte, error) {
	rel, err := b.resolveAuthorizedPath(relPath, false)
	if err != nil {
		return nil, err
	}
	return b.inner.ReadFile(ctx, rel)
}

func (b *confinedSubagentBackend) WriteFile(ctx context.Context, relPath string, data []byte) error {
	rel, err := b.resolveAuthorizedPath(relPath, true)
	if err != nil {
		return err
	}
	return b.inner.WriteFile(ctx, rel, data)
}

func (b *confinedSubagentBackend) validateLockedWriteRel(boundRel string) (string, error) {
	if b.ReadOnly() {
		return "", errors.New("workspace is read-only")
	}
	rel := filepath.Clean(boundRel)
	if rel == "" || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("orchestrate: invalid locked write path %q", boundRel)
	}
	if isForbiddenSubagentPath(rel) {
		return "", fmt.Errorf("orchestrate: path %q targets a protected database or journal location", boundRel)
	}
	return rel, nil
}

func (b *confinedSubagentBackend) WriteLockedRel(ctx context.Context, boundRel string, data []byte) error {
	rel, err := b.validateLockedWriteRel(boundRel)
	if err != nil {
		return err
	}
	return b.inner.WriteLockedRel(ctx, rel, data)
}

func (b *confinedSubagentBackend) EditFile(ctx context.Context, relPath string, transform func([]byte) ([]byte, error)) error {
	rel, err := b.resolveAuthorizedPath(relPath, true)
	if err != nil {
		return err
	}
	return b.inner.EditFile(ctx, rel, transform)
}

func (b *confinedSubagentBackend) EditLockedRel(ctx context.Context, boundRel string, transform func([]byte) ([]byte, error)) error {
	rel, err := b.validateLockedWriteRel(boundRel)
	if err != nil {
		return err
	}
	return b.inner.EditLockedRel(ctx, rel, transform)
}

func (b *confinedSubagentBackend) Stat(ctx context.Context, relPath string) (os.FileInfo, error) {
	rel, err := b.resolveAuthorizedPath(relPath, false)
	if err != nil {
		return nil, err
	}
	return b.inner.Stat(ctx, rel)
}

func (b *confinedSubagentBackend) ReadDir(ctx context.Context, relPath string) ([]os.DirEntry, error) {
	rel, err := b.resolveAuthorizedPath(relPath, false)
	if err != nil {
		return nil, err
	}
	entries, err := b.inner.ReadDir(ctx, rel)
	if err != nil {
		return nil, err
	}
	if b.inner.SandboxPolicy() == nil {
		return entries, nil
	}
	filtered := make([]os.DirEntry, 0, len(entries))
	for _, entry := range entries {
		childRel := entry.Name()
		if rel != "." {
			childRel = filepath.Join(rel, entry.Name())
		}
		if isForbiddenSubagentPath(childRel) {
			continue
		}
		filtered = append(filtered, entry)
	}
	return filtered, nil
}

func (b *confinedSubagentBackend) RunCommand(ctx context.Context, command string, timeout time.Duration, update func(string)) (codingtools.CommandResult, error) {
	if b.allowSandboxBash {
		return b.inner.RunCommand(ctx, command, timeout, update)
	}
	return codingtools.CommandResult{}, errors.New("orchestrate: shell execution is disabled for subagents")
}

// guardSubagentFileTool ensures filejournal Prepare/Recover hooks also enforce
// the same confined root and protected-file exclusions as confinedSubagentBackend.
type guardedSubagentFileTool struct {
	inner    agent.Tool
	backend  *confinedSubagentBackend
	recovery *durable.ToolRecovery
}

func wrapSubagentJournalTools(tools []agent.Tool, backend *confinedSubagentBackend, journal *filejournal.Journal) []agent.Tool {
	if journal != nil && backend != nil {
		journal = journal.Scoped(backend.Root(), backend.validateAbsolutePath)
	}
	wrapped := filejournal.Wrap(tools, journal)
	out := make([]agent.Tool, len(wrapped))
	for i, t := range wrapped {
		name := t.Spec().Name
		if name != "write" && name != "edit" {
			out[i] = t
			continue
		}
		var rec *durable.ToolRecovery
		if ct, ok := t.(containedTool); ok && ct.ToolRecovery() != nil {
			orig := ct.ToolRecovery()
			rec = &durable.ToolRecovery{
				Prepare: func(ctx context.Context, key string, args json.RawMessage) (string, error) {
					rawPath, err := decodeToolPathArg(args)
					if err != nil {
						return "", err
					}
					if _, err := backend.resolveAuthorizedPath(rawPath, true); err != nil {
						return "", err
					}
					return orig.Prepare(ctx, key, args)
				},
				Recover: func(ctx context.Context, intent durable.ToolIntent) error {
					rawPath, err := decodeToolPathArg(intent.Arguments)
					if err != nil {
						return err
					}
					intentRel, err := backend.resolveAuthorizedPath(rawPath, true)
					if err != nil {
						return err
					}
					if journal != nil {
						metaTarget, err := journal.SnapshotTarget(intent.SnapshotRef)
						if err != nil {
							return err
						}
						metaRel, err := backend.resolveAuthorizedPath(metaTarget, true)
						if err != nil {
							return err
						}
						if intentRel != metaRel {
							return fmt.Errorf("orchestrate: journal recovery target mismatch: intent %q != snapshot %q", intentRel, metaRel)
						}
					}
					return orig.Recover(ctx, intent)
				},
				Cleanup: orig.Cleanup,
			}
		}
		out[i] = guardedSubagentFileTool{inner: t, backend: backend, recovery: rec}
	}
	return out
}

func (t guardedSubagentFileTool) Spec() agent.ToolSpec { return t.inner.Spec() }

func (t guardedSubagentFileTool) ReplayPolicy() durable.ReplayPolicy {
	if rp, ok := t.inner.(durable.ToolReplayPolicy); ok {
		return rp.ReplayPolicy()
	}
	return durable.ReplayContained
}

func (t guardedSubagentFileTool) ToolRecovery() *durable.ToolRecovery { return t.recovery }

func (t guardedSubagentFileTool) ResolveContainedPath(args json.RawMessage) (string, error) {
	return t.inner.(interface {
		ResolveContainedPath(json.RawMessage) (string, error)
	}).ResolveContainedPath(args)
}

func (t guardedSubagentFileTool) DurableToolVersion() string {
	return appendToolVersion(t.inner, "/confined")
}

func (t guardedSubagentFileTool) Execute(ctx context.Context, args json.RawMessage, update func(string)) ([]agent.Block, error) {
	return t.inner.Execute(ctx, args, update)
}

func appendToolVersion(inner agent.Tool, suffix string) string {
	if v, ok := inner.(interface{ DurableToolVersion() string }); ok {
		return v.DurableToolVersion() + suffix
	}
	return "1" + suffix
}

func decodeToolPathArg(raw json.RawMessage) (string, error) {
	var args struct {
		Path string `json:"path"`
	}
	err := json.Unmarshal(raw, &args)
	return args.Path, err
}

func validateChildWorkDir(parentWorkDir, requested string) (string, error) {
	parentCanon, err := CanonicalLeasePath(parentWorkDir)
	if err != nil {
		return "", fmt.Errorf("orchestrate: invalid parent workDir: %w", err)
	}
	var target string
	if strings.TrimSpace(requested) == "" {
		target = parentCanon
	} else {
		rel, err := codingtools.ConfineRelativePath(parentCanon, requested)
		if err != nil {
			return "", fmt.Errorf("orchestrate: work_dir %q escapes parent workDir: %w", requested, err)
		}
		if rel == "." {
			target = parentCanon
		} else {
			target = filepath.Join(parentCanon, rel)
		}
	}
	targetCanon, err := CanonicalLeasePath(target)
	if err != nil {
		return "", err
	}
	if targetCanon != parentCanon && !isPathAncestor(parentCanon, targetCanon) {
		return "", fmt.Errorf("orchestrate: work_dir %q escapes parent workDir %q", requested, parentCanon)
	}
	relToParent, err := filepath.Rel(parentCanon, targetCanon)
	if err == nil && isForbiddenSubagentPath(relToParent) {
		return "", fmt.Errorf("orchestrate: work_dir %q targets protected database or journal directory", requested)
	}
	info, err := os.Stat(targetCanon)
	if err != nil {
		return "", fmt.Errorf("orchestrate: work_dir %q: %w", requested, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("orchestrate: work_dir %q is not a directory", requested)
	}
	return targetCanon, nil
}
