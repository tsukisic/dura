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

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/filejournal"
	"github.com/tsukisic/gopi/mcpclient"
)

// confinedSubagentBackend wraps RestrictedHostBackend to block access to SQLite
// session databases, owner lock files, subagent state directories, and journals.
type confinedSubagentBackend struct {
	inner *codingtools.RestrictedHostBackend
}

func newConfinedSubagentBackend(root string, readOnly bool) (*confinedSubagentBackend, error) {
	inner, err := codingtools.NewRestrictedHostBackend(root, readOnly)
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
			strings.HasSuffix(lower, ".gopi-owner.lock") {
			return true
		}
	}
	return false
}

func (b *confinedSubagentBackend) resolveConfinedPath(rawPath string) (string, error) {
	rel, err := codingtools.ConfineRelativePath(b.inner.Root(), rawPath)
	if err != nil {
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
	rel, err := b.resolveConfinedPath(rawPath)
	if err != nil {
		return "", err
	}
	if rel == "." {
		return b.inner.Root(), nil
	}
	return filepath.Join(b.inner.Root(), rel), nil
}

func (b *confinedSubagentBackend) Root() string   { return b.inner.Root() }
func (b *confinedSubagentBackend) ReadOnly() bool { return b.inner.ReadOnly() }
func (b *confinedSubagentBackend) Version() string {
	return "subagent/" + b.inner.Version()
}

func (b *confinedSubagentBackend) ReadFile(ctx context.Context, relPath string) ([]byte, error) {
	rel, err := b.resolveConfinedPath(relPath)
	if err != nil {
		return nil, err
	}
	return b.inner.ReadFile(ctx, rel)
}

func (b *confinedSubagentBackend) WriteFile(ctx context.Context, relPath string, data []byte) error {
	rel, err := b.resolveConfinedPath(relPath)
	if err != nil {
		return err
	}
	return b.inner.WriteFile(ctx, rel, data)
}

func (b *confinedSubagentBackend) Stat(ctx context.Context, relPath string) (os.FileInfo, error) {
	rel, err := b.resolveConfinedPath(relPath)
	if err != nil {
		return nil, err
	}
	return b.inner.Stat(ctx, rel)
}

func (b *confinedSubagentBackend) ReadDir(ctx context.Context, relPath string) ([]os.DirEntry, error) {
	rel, err := b.resolveConfinedPath(relPath)
	if err != nil {
		return nil, err
	}
	return b.inner.ReadDir(ctx, rel)
}

func (b *confinedSubagentBackend) RunCommand(context.Context, string, time.Duration, func(string)) (codingtools.CommandResult, error) {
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
		journal.SetTargetValidator(backend.validateAbsolutePath)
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
					var p struct {
						Path string `json:"path"`
					}
					if err := json.Unmarshal(args, &p); err != nil {
						return "", err
					}
					if _, err := backend.resolveConfinedPath(p.Path); err != nil {
						return "", err
					}
					return orig.Prepare(ctx, key, args)
				},
				Recover: func(ctx context.Context, intent durable.ToolIntent) error {
					var p struct {
						Path string `json:"path"`
					}
					if err := json.Unmarshal(intent.Arguments, &p); err != nil {
						return err
					}
					intentRel, err := backend.resolveConfinedPath(p.Path)
					if err != nil {
						return err
					}
					if journal != nil {
						metaTarget, err := journal.SnapshotTarget(intent.SnapshotRef)
						if err != nil {
							return err
						}
						metaRel, err := backend.resolveConfinedPath(metaTarget)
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

func (t guardedSubagentFileTool) DurableToolVersion() string {
	if v, ok := t.inner.(interface{ DurableToolVersion() string }); ok {
		return v.DurableToolVersion() + "/confined"
	}
	return "1/confined"
}

func (t guardedSubagentFileTool) Execute(ctx context.Context, args json.RawMessage, update func(string)) ([]agent.Block, error) {
	return t.inner.Execute(ctx, args, update)
}

// filterTrustedReadOnlyMCPTools extracts trusted read-only MCP tools for readonly subagents.
func filterTrustedReadOnlyMCPTools(tools []agent.Tool) []agent.Tool {
	var out []agent.Tool
	for _, t := range tools {
		if t == nil {
			continue
		}
		if ro, ok := t.(mcpclient.ReadOnlyTool); ok && ro.IsReadOnly() {
			out = append(out, t)
		}
	}
	return out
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
