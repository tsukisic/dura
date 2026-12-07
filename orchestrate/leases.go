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

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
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

const rootIntentLeasePrefix = "$root-intent:"

type inMemoryLease struct {
	lease     WriteLease
	persisted bool // true once atomically materialized into SQLite state.WriteLeases
}

func normalizeLeaseOwner(ownerID string) string {
	if ownerID == "" || ownerID == "root" || ownerID == rootNamespace {
		return rootNamespace
	}
	return ownerID
}

func rootIntentLeaseKey(snapshotRef string) string {
	return rootIntentLeasePrefix + snapshotRef
}

func hasActiveSubagentOrLease(state SubagentTreeState) bool {
	for _, rec := range state.Agents {
		if rec.Running {
			return true
		}
	}
	for _, lease := range state.WriteLeases {
		if lease.OwnerID != rootNamespace {
			return true
		}
	}
	return false
}

func (m *TreeManager) clearMemoryLeasesForHost(host *durablesession.SubagentHost) {
	if m == nil || host == nil {
		return
	}
	m.leaseMu.Lock()
	delete(m.memoryLeases, host)
	m.leaseMu.Unlock()
}

func (m *TreeManager) putMemoryLease(host *durablesession.SubagentHost, leaseKey string, lease WriteLease) {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	if m.memoryLeases == nil {
		m.memoryLeases = make(map[*durablesession.SubagentHost]map[string]*inMemoryLease)
	}
	table := m.memoryLeases[host]
	if table == nil {
		table = make(map[string]*inMemoryLease)
		m.memoryLeases[host] = table
	}
	if existing, ok := table[leaseKey]; ok {
		existing.lease = lease
		return
	}
	table[leaseKey] = &inMemoryLease{lease: lease}
}

func (m *TreeManager) deleteMemoryLease(host *durablesession.SubagentHost, leaseKey string) (existed, persisted bool) {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	table := m.memoryLeases[host]
	if table == nil {
		return false, false
	}
	entry, ok := table[leaseKey]
	if !ok {
		return false, false
	}
	delete(table, leaseKey)
	return true, entry.persisted
}

func (m *TreeManager) checkMemoryLeaseConflict(host *durablesession.SubagentHost, ownerID, canonicalPath string) error {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	table := m.memoryLeases[host]
	for _, entry := range table {
		if entry.lease.OwnerID == ownerID {
			continue
		}
		if PathsOverlap(entry.lease.Path, canonicalPath) {
			return fmt.Errorf("%w: %q conflicts with active lease on %q held by %q",
				ErrWriteLeaseConflict, canonicalPath, entry.lease.Path, entry.lease.OwnerID)
		}
	}
	return nil
}

// materializeMemoryIntentLeases persists any unsettled in-memory $root-intent:*
// leases into state.WriteLeases inside the same SQLite transaction that admits
// a writable subagent or non-root write lease. This guarantees crash-recovery
// isolation if a writable subagent is spawned concurrently while a root
// FileJournal write/edit is in flight on a disjoint path.
func (m *TreeManager) materializeMemoryIntentLeases(host *durablesession.SubagentHost, state *SubagentTreeState) {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	table := m.memoryLeases[host]
	if len(table) == 0 {
		return
	}
	state.initMaps()
	for key, entry := range table {
		if !strings.HasPrefix(key, rootIntentLeasePrefix) {
			continue
		}
		if _, exists := state.WriteLeases[key]; !exists {
			lease := entry.lease
			lease.Ephemeral = false
			state.WriteLeases[key] = lease
		}
		entry.persisted = true
	}
}

// AcquireWriteLease acquires a write lease for ownerID on path and returns a
// leaseKey that must be passed to ReleaseWriteLease when the operation completes.
//
// Ephemeral $root leases are kept in process memory (validated inside the
// serialized host.Transaction against persisted SQLite leases) so ordinary
// root tool calls without active subagents never write to dura.subagents,
// while concurrent subagent spawns still observe them via checkMemoryLeaseConflict.
func (m *TreeManager) AcquireWriteLease(ctx context.Context, ownerID, path string) (string, error) {
	if m == nil {
		return "", nil
	}
	host := m.hostForContext(ctx)
	if host == nil {
		return "", nil
	}
	canon, err := CanonicalLeasePath(path)
	if err != nil {
		return "", err
	}
	ownerID = normalizeLeaseOwner(ownerID)
	ephemeral := ownerID == rootNamespace
	leaseKey := ownerID
	if ephemeral {
		leaseKey = rootNamespace + ":" + rand.Text()
		err = host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
			state, err := readTreeStateTx(tx)
			if err != nil {
				return err
			}
			if err := checkWriteLeaseConflict(state.WriteLeases, rootNamespace, canon); err != nil {
				return err
			}
			m.putMemoryLease(host, leaseKey, WriteLease{
				OwnerID:    rootNamespace,
				Path:       canon,
				Ephemeral:  true,
				AcquiredAt: host.Now(),
			})
			return nil
		})
		if err != nil {
			m.deleteMemoryLease(host, leaseKey)
			return "", err
		}
		return leaseKey, nil
	}

	err = host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		if err := m.checkMemoryLeaseConflict(host, ownerID, canon); err != nil {
			return err
		}
		if err := acquireWriteLeaseLocked(&state, leaseKey, ownerID, canon, false, host.Now()); err != nil {
			return err
		}
		m.materializeMemoryIntentLeases(host, &state)
		return writeTreeStateTx(tx, state)
	})
	if err != nil {
		return "", err
	}
	return leaseKey, nil
}

func (m *TreeManager) acquirePersistentRootLease(ctx context.Context, leaseKey, path string) error {
	if m == nil || leaseKey == "" {
		return nil
	}
	host := m.hostForContext(ctx)
	if host == nil {
		return nil
	}
	canon, err := CanonicalLeasePath(path)
	if err != nil {
		return err
	}
	var addedMem bool
	err = host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		if err := checkWriteLeaseConflict(state.WriteLeases, rootNamespace, canon); err != nil {
			return err
		}
		if existing, ok := state.WriteLeases[leaseKey]; ok &&
			existing.OwnerID == rootNamespace && existing.Path == canon && !existing.Ephemeral {
			// Already persisted identically in SQLite; avoid redundant WAL write.
			return nil
		}
		if !hasActiveSubagentOrLease(state) {
			m.putMemoryLease(host, leaseKey, WriteLease{
				OwnerID:    rootNamespace,
				Path:       canon,
				Ephemeral:  false,
				AcquiredAt: host.Now(),
			})
			addedMem = true
			return nil
		}
		if err := acquireWriteLeaseLocked(&state, leaseKey, rootNamespace, canon, false, host.Now()); err != nil {
			return err
		}
		m.deleteMemoryLease(host, leaseKey)
		return writeTreeStateTx(tx, state)
	})
	if err != nil && addedMem {
		m.deleteMemoryLease(host, leaseKey)
	}
	return err
}

func (m *TreeManager) promoteRootIntentLease(ctx context.Context, tempKey, snapshotRef, path string) error {
	if m == nil || snapshotRef == "" {
		return nil
	}
	host := m.hostForContext(ctx)
	if host == nil {
		return nil
	}
	canon, err := CanonicalLeasePath(path)
	if err != nil {
		return err
	}
	intentKey := rootIntentLeaseKey(snapshotRef)
	var addedMem bool
	err = host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		if err := checkWriteLeaseConflict(state.WriteLeases, rootNamespace, canon); err != nil {
			return err
		}
		hadTempInDB := false
		if tempKey != "" {
			if _, ok := state.WriteLeases[tempKey]; ok {
				delete(state.WriteLeases, tempKey)
				hadTempInDB = true
			}
		}
		if !hasActiveSubagentOrLease(state) && !hadTempInDB {
			if tempKey != "" {
				m.deleteMemoryLease(host, tempKey)
			}
			m.putMemoryLease(host, intentKey, WriteLease{
				OwnerID:    rootNamespace,
				Path:       canon,
				Ephemeral:  false,
				AcquiredAt: host.Now(),
			})
			addedMem = true
			return nil
		}
		if err := acquireWriteLeaseLocked(&state, intentKey, rootNamespace, canon, false, host.Now()); err != nil {
			return err
		}
		if tempKey != "" {
			m.deleteMemoryLease(host, tempKey)
		}
		m.deleteMemoryLease(host, intentKey)
		return writeTreeStateTx(tx, state)
	})
	if err != nil && addedMem {
		m.deleteMemoryLease(host, intentKey)
	}
	return err
}

// ReleaseWriteLease removes a previously acquired write lease from memory and,
// if persisted, from the root database.
func (m *TreeManager) ReleaseWriteLease(ctx context.Context, leaseKey string) error {
	if m == nil || leaseKey == "" {
		return nil
	}
	host := m.hostForContext(ctx)
	if host == nil {
		return nil
	}
	if existed, persisted := m.deleteMemoryLease(host, leaseKey); existed && !persisted {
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

func (m *TreeManager) reconcileRootLeases(ctx context.Context, host *durablesession.SubagentHost) error {
	if host == nil {
		return nil
	}
	return host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		activeRefs, err := tx.ActiveToolSnapshots()
		if err != nil {
			return err
		}
		activeSet := make(map[string]bool, len(activeRefs))
		for _, ref := range activeRefs {
			activeSet[ref] = true
		}
		changed := false
		for key, lease := range state.WriteLeases {
			if lease.Ephemeral {
				delete(state.WriteLeases, key)
				changed = true
				continue
			}
			if strings.HasPrefix(key, rootIntentLeasePrefix) {
				snapRef := strings.TrimPrefix(key, rootIntentLeasePrefix)
				if !activeSet[snapRef] {
					delete(state.WriteLeases, key)
					changed = true
				}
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
				tempKey, err := mgr.AcquireWriteLease(ctx, rootNamespace, target)
				if err != nil {
					return "", err
				}
				snapRef, err := orig.Prepare(ctx, key, args)
				if err != nil {
					_ = mgr.ReleaseWriteLease(context.WithoutCancel(ctx), tempKey)
					return "", err
				}
				if err := mgr.promoteRootIntentLease(context.WithoutCancel(ctx), tempKey, snapRef, target); err != nil {
					_ = mgr.ReleaseWriteLease(context.WithoutCancel(ctx), tempKey)
					if orig.Cleanup != nil {
						orig.Cleanup(context.WithoutCancel(ctx), snapRef)
					}
					return "", err
				}
				return snapRef, nil
			},
			Recover: func(ctx context.Context, intent durable.ToolIntent) error {
				target, err := resolveToolLeaseTarget(inner.Spec().Name, workDir, intent.Arguments)
				if err != nil {
					return err
				}
				if intent.SnapshotRef != "" {
					if err := mgr.acquirePersistentRootLease(ctx, rootIntentLeaseKey(intent.SnapshotRef), target); err != nil {
						return err
					}
					return orig.Recover(ctx, intent)
				}
				leaseKey, err := mgr.AcquireWriteLease(ctx, rootNamespace, target)
				if err != nil {
					return err
				}
				defer func() { _ = mgr.ReleaseWriteLease(context.WithoutCancel(ctx), leaseKey) }()
				return orig.Recover(ctx, intent)
			},
			Cleanup: func(ctx context.Context, snapshotRef string) {
				if orig.Cleanup != nil {
					orig.Cleanup(ctx, snapshotRef)
				}
				if snapshotRef != "" {
					_ = mgr.ReleaseWriteLease(context.WithoutCancel(ctx), rootIntentLeaseKey(snapshotRef))
				}
			},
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
	if err := json.Unmarshal(raw, &args); err != nil {
		return "", err
	}
	return args.Path, nil
}

func (t *leasedParentTool) DurableToolVersion() string {
	return appendToolVersion(t.inner, "/writelease")
}

func (t *leasedParentTool) Execute(ctx context.Context, args json.RawMessage, update func(string)) ([]agent.Block, error) {
	target, err := resolveToolLeaseTarget(t.inner.Spec().Name, t.workDir, args)
	if err != nil {
		return nil, err
	}
	if t.recovery != nil {
		if intent, ok := durable.ToolIntentFromContext(ctx); ok && intent.SnapshotRef != "" {
			if err := t.mgr.acquirePersistentRootLease(ctx, rootIntentLeaseKey(intent.SnapshotRef), target); err != nil {
				return nil, err
			}
			// Keep the intent-bound lease held until receipt settlement & Cleanup.
			return t.inner.Execute(ctx, args, update)
		}
	}
	leaseKey, err := t.mgr.AcquireWriteLease(ctx, rootNamespace, target)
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
	rawPath, err := decodeToolPathArg(raw)
	if err != nil {
		return "", fmt.Errorf("orchestrate: decode %s path: %w", toolName, err)
	}
	if strings.TrimSpace(rawPath) == "" {
		return "", fmt.Errorf("orchestrate: %s requires path argument", toolName)
	}
	return codingtools.ResolvePath(workDir, rawPath), nil
}
