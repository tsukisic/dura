package orchestrate

import (
	"context"
	"crypto/rand"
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
	"github.com/tsukisic/gopi/durablesession"
)

// ErrWriteLeaseConflict is returned when a parent or subagent attempts to write to
// a path that overlaps an active write lease held by a different owner.
var ErrWriteLeaseConflict = errors.New("orchestrate: write directory lease conflict")

// CanonicalLeasePath resolves path to an absolute, symlink-canonicalized path even
// when trailing components do not yet exist on disk.
func CanonicalLeasePath(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("orchestrate: lease path is empty")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	resolved, err := resolveWithMissingTail(abs)
	if err != nil {
		return "", err
	}
	return filepath.Clean(resolved), nil
}

func resolveWithMissingTail(abs string) (string, error) {
	cur := abs
	var tail []string
	for {
		realPath, err := filepath.EvalSymlinks(cur)
		if err == nil {
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, realPath)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Join(parts...), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		// Handle dangling symlink directly if present.
		if target, linkErr := os.Readlink(cur); linkErr == nil {
			if !filepath.IsAbs(target) {
				target = filepath.Join(filepath.Dir(cur), target)
			}
			resolvedTarget, rErr := resolveWithMissingTail(filepath.Clean(target))
			if rErr != nil {
				return "", rErr
			}
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, resolvedTarget)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Join(parts...), nil
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

// PathsOverlap reports whether canonical paths a and b are equal or one is an
// ancestor directory of the other.
func PathsOverlap(a, b string) bool {
	a = filepath.Clean(a)
	b = filepath.Clean(b)
	if a == b {
		return true
	}
	return isPathAncestor(a, b) || isPathAncestor(b, a)
}

func isPathAncestor(ancestor, target string) bool {
	if ancestor == string(os.PathSeparator) {
		return strings.HasPrefix(target, ancestor)
	}
	rel, err := filepath.Rel(ancestor, target)
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

func checkWriteLeaseConflict(leases map[string]WriteLease, ownerID, canonicalPath string) error {
	for _, lease := range leases {
		if lease.OwnerID == ownerID {
			continue
		}
		if PathsOverlap(lease.Path, canonicalPath) {
			return fmt.Errorf("%w: %q conflicts with active lease on %q held by %q",
				ErrWriteLeaseConflict, canonicalPath, lease.Path, lease.OwnerID)
		}
	}
	return nil
}

func acquireWriteLeaseLocked(state *SubagentTreeState, leaseKey, ownerID, canonicalPath string, ephemeral bool, now time.Time) error {
	state.initMaps()
	if err := checkWriteLeaseConflict(state.WriteLeases, ownerID, canonicalPath); err != nil {
		return err
	}
	state.WriteLeases[leaseKey] = WriteLease{
		OwnerID:    ownerID,
		Path:       canonicalPath,
		Ephemeral:  ephemeral,
		AcquiredAt: now,
	}
	return nil
}

// AcquireWriteLease acquires a persistent write lease in the root database for ownerID on path.
// It returns a leaseKey that must be passed to ReleaseWriteLease when the operation completes.
func (m *TreeManager) AcquireWriteLease(ctx context.Context, ownerID, path string) (string, error) {
	if m == nil {
		return "", nil
	}
	host := m.host()
	if host == nil {
		return "", nil
	}
	canon, err := CanonicalLeasePath(path)
	if err != nil {
		return "", err
	}
	ephemeral := ownerID == "root"
	leaseKey := ownerID
	if ephemeral {
		leaseKey = "root:" + rand.Text()
	}
	err = host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		if err := acquireWriteLeaseLocked(&state, leaseKey, ownerID, canon, ephemeral, host.Now()); err != nil {
			return err
		}
		return writeTreeStateTx(tx, state)
	})
	if err != nil {
		return "", err
	}
	return leaseKey, nil
}

// ReleaseWriteLease removes a previously acquired write lease from the root database.
func (m *TreeManager) ReleaseWriteLease(ctx context.Context, leaseKey string) error {
	if m == nil || leaseKey == "" {
		return nil
	}
	host := m.host()
	if host == nil {
		return nil
	}
	return host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		if _, exists := state.WriteLeases[leaseKey]; !exists {
			return nil
		}
		delete(state.WriteLeases, leaseKey)
		return writeTreeStateTx(tx, state)
	})
}

func (m *TreeManager) clearEphemeralRootLeases(ctx context.Context) error {
	host := m.host()
	if host == nil {
		return nil
	}
	return host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		changed := false
		for key, lease := range state.WriteLeases {
			if lease.Ephemeral {
				delete(state.WriteLeases, key)
				changed = true
			}
		}
		if !changed {
			return nil
		}
		return writeTreeStateTx(tx, state)
	})
}

// WrapParentTools wraps parent host mutating tools ("write", "edit", "bash") and any
// FileJournal ReplayContained recovery hooks so every parent write, shell command,
// and crash rollback checks the unified root WriteLeases table.
func WrapParentTools(tools []agent.Tool, mgr *TreeManager, workDir string) []agent.Tool {
	if mgr == nil || len(tools) == 0 {
		return tools
	}
	wrapped := make([]agent.Tool, len(tools))
	for i, t := range tools {
		if t == nil {
			continue
		}
		switch t.Spec().Name {
		case "write", "edit", "bash":
			wrapped[i] = newLeasedParentTool(t, mgr, workDir)
		default:
			wrapped[i] = t
		}
	}
	return wrapped
}

type containedTool interface {
	ToolRecovery() *durable.ToolRecovery
}

type leasedParentTool struct {
	inner    agent.Tool
	mgr      *TreeManager
	workDir  string
	recovery *durable.ToolRecovery
}

func newLeasedParentTool(inner agent.Tool, mgr *TreeManager, workDir string) agent.Tool {
	lt := &leasedParentTool{
		inner:   inner,
		mgr:     mgr,
		workDir: workDir,
	}
	if ct, ok := inner.(containedTool); ok && ct.ToolRecovery() != nil {
		orig := ct.ToolRecovery()
		lt.recovery = &durable.ToolRecovery{
			Prepare: func(ctx context.Context, key string, args json.RawMessage) (string, error) {
				target, err := resolveToolLeaseTarget(inner.Spec().Name, workDir, args)
				if err != nil {
					return "", err
				}
				leaseKey, err := mgr.AcquireWriteLease(ctx, "root", target)
				if err != nil {
					return "", err
				}
				defer func() { _ = mgr.ReleaseWriteLease(context.WithoutCancel(ctx), leaseKey) }()
				return orig.Prepare(ctx, key, args)
			},
			Recover: func(ctx context.Context, intent durable.ToolIntent) error {
				target, err := resolveToolLeaseTarget(inner.Spec().Name, workDir, intent.Arguments)
				if err != nil {
					return err
				}
				leaseKey, err := mgr.AcquireWriteLease(ctx, "root", target)
				if err != nil {
					return err
				}
				defer func() { _ = mgr.ReleaseWriteLease(context.WithoutCancel(ctx), leaseKey) }()
				return orig.Recover(ctx, intent)
			},
			Cleanup: orig.Cleanup,
		}
	}
	return lt
}

func (t *leasedParentTool) Spec() agent.ToolSpec { return t.inner.Spec() }

func (t *leasedParentTool) ReplayPolicy() durable.ReplayPolicy {
	if rp, ok := t.inner.(durable.ToolReplayPolicy); ok {
		return rp.ReplayPolicy()
	}
	if rs, ok := t.inner.(agent.ReplaySafeTool); ok && rs.ReplaySafe() {
		return durable.ReplaySafe
	}
	return durable.ReplayUnsafe
}

func (t *leasedParentTool) ToolRecovery() *durable.ToolRecovery { return t.recovery }

func (t *leasedParentTool) DurableToolVersion() string {
	if v, ok := t.inner.(interface{ DurableToolVersion() string }); ok {
		return v.DurableToolVersion() + "/writelease"
	}
	return "1/writelease"
}

func (t *leasedParentTool) Execute(ctx context.Context, args json.RawMessage, update func(string)) ([]agent.Block, error) {
	target, err := resolveToolLeaseTarget(t.inner.Spec().Name, t.workDir, args)
	if err != nil {
		return nil, err
	}
	leaseKey, err := t.mgr.AcquireWriteLease(ctx, "root", target)
	if err != nil {
		return nil, err
	}
	defer func() { _ = t.mgr.ReleaseWriteLease(context.WithoutCancel(ctx), leaseKey) }()
	return t.inner.Execute(ctx, args, update)
}

func resolveToolLeaseTarget(toolName, workDir string, raw json.RawMessage) (string, error) {
	if toolName == "bash" {
		if strings.TrimSpace(workDir) == "" {
			return "", errors.New("orchestrate: bash lease requires workDir")
		}
		return workDir, nil
	}
	var args struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return "", fmt.Errorf("orchestrate: decode %s path: %w", toolName, err)
	}
	if strings.TrimSpace(args.Path) == "" {
		return "", fmt.Errorf("orchestrate: %s requires path argument", toolName)
	}
	return codingtools.ResolvePath(workDir, args.Path), nil
}
