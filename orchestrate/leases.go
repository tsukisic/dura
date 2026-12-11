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
	"sync"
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

// lockHostLeases serializes in-memory lease mutations, materialization, and
// release for host around SQLite transactions so in-memory and persisted lease
// sets remain strictly disjoint even across transaction rollbacks or concurrent
// release/spawn calls.
// Lock ordering: hostLeaseMu -> leaseMu (leaseMu never waits on hostLeaseMu or SQLite).
func (m *TreeManager) lockHostLeases(host *durablesession.SubagentHost) func() {
	m.leaseMu.Lock()
	if m.hostLeaseMus == nil {
		m.hostLeaseMus = make(map[*durablesession.SubagentHost]*sync.Mutex)
	}
	hmu := m.hostLeaseMus[host]
	if hmu == nil {
		hmu = &sync.Mutex{}
		m.hostLeaseMus[host] = hmu
	}
	m.leaseMu.Unlock()
	hmu.Lock()
	return hmu.Unlock
}

func (m *TreeManager) clearMemoryLeasesForHost(host *durablesession.SubagentHost) {
	if m == nil || host == nil {
		return
	}
	m.leaseMu.Lock()
	delete(m.memoryLeases, host)
	delete(m.hostLeaseMus, host)
	m.leaseMu.Unlock()
}

func (m *TreeManager) putMemoryLease(host *durablesession.SubagentHost, leaseKey string, lease WriteLease) {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	if m.memoryLeases == nil {
		m.memoryLeases = make(map[*durablesession.SubagentHost]map[string]WriteLease)
	}
	table := m.memoryLeases[host]
	if table == nil {
		table = make(map[string]WriteLease)
		m.memoryLeases[host] = table
	}
	table[leaseKey] = lease
}

func (m *TreeManager) swapMemoryLease(host *durablesession.SubagentHost, oldKey, newKey string, lease WriteLease) {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	if m.memoryLeases == nil {
		m.memoryLeases = make(map[*durablesession.SubagentHost]map[string]WriteLease)
	}
	table := m.memoryLeases[host]
	if table == nil {
		table = make(map[string]WriteLease)
		m.memoryLeases[host] = table
	}
	table[newKey] = lease
	if oldKey != "" && oldKey != newKey {
		delete(table, oldKey)
	}
}

func (m *TreeManager) deleteMemoryLease(host *durablesession.SubagentHost, leaseKey string) bool {
	if leaseKey == "" {
		return false
	}
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	table := m.memoryLeases[host]
	if table == nil {
		return false
	}
	if _, ok := table[leaseKey]; !ok {
		return false
	}
	delete(table, leaseKey)
	return true
}

func (m *TreeManager) deleteMemoryLeases(host *durablesession.SubagentHost, keys ...string) {
	if len(keys) == 0 {
		return
	}
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	table := m.memoryLeases[host]
	if table == nil {
		return
	}
	for _, key := range keys {
		if key != "" {
			delete(table, key)
		}
	}
}

func (m *TreeManager) checkMemoryLeaseConflict(host *durablesession.SubagentHost, ownerID, canonicalPath string) error {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	table := m.memoryLeases[host]
	for _, lease := range table {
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

// stageMemoryIntentLeases copies unsettled in-memory $root-intent:* leases into
// state.WriteLeases without mutating memoryLeases. The caller MUST remove the
// returned keys from memoryLeases only after the surrounding SQLite transaction
// commits so a rollback never loses in-memory path protection.
func (m *TreeManager) stageMemoryIntentLeases(host *durablesession.SubagentHost, state *SubagentTreeState) []string {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	table := m.memoryLeases[host]
	if len(table) == 0 {
		return nil
	}
	state.initMaps()
	var staged []string
	for key, lease := range table {
		if !strings.HasPrefix(key, rootIntentLeasePrefix) {
			continue
		}
		if _, exists := state.WriteLeases[key]; !exists {
			lease.Ephemeral = false
			state.WriteLeases[key] = lease
		}
		staged = append(staged, key)
	}
	return staged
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

	unlock := m.lockHostLeases(host)
	defer unlock()

	if ephemeral {
		leaseKey := rootNamespace + ":" + rand.Text()
		var acquiredAt time.Time
		err = host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
			state, err := readTreeStateTx(tx)
			if err != nil {
				return err
			}
			if err := checkWriteLeaseConflict(state.WriteLeases, rootNamespace, canon); err != nil {
				return err
			}
			acquiredAt = host.Now()
			return nil
		})
		if err != nil {
			return "", err
		}
		m.putMemoryLease(host, leaseKey, WriteLease{
			OwnerID:    rootNamespace,
			Path:       canon,
			Ephemeral:  true,
			AcquiredAt: acquiredAt,
		})
		return leaseKey, nil
	}

	leaseKey := ownerID
	var matKeys []string
	err = host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		matKeys = nil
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
		matKeys = m.stageMemoryIntentLeases(host, &state)
		if err := writeTreeStateTx(tx, state); err != nil {
			return err
		}
		if m.testAfterLeaseTxCallback != nil {
			m.testAfterLeaseTxCallback()
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	m.deleteMemoryLeases(host, matKeys...)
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

	unlock := m.lockHostLeases(host)
	defer unlock()

	const (
		actionNone = iota
		actionStoreMem
		actionDropMem
	)
	var (
		action int
		lease  WriteLease
	)
	err = host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		action = actionNone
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
			action = actionDropMem
			return nil
		}
		if !hasActiveSubagentOrLease(state) {
			lease = WriteLease{
				OwnerID:    rootNamespace,
				Path:       canon,
				Ephemeral:  false,
				AcquiredAt: host.Now(),
			}
			action = actionStoreMem
			return nil
		}
		if err := acquireWriteLeaseLocked(&state, leaseKey, rootNamespace, canon, false, host.Now()); err != nil {
			return err
		}
		action = actionDropMem
		if err := writeTreeStateTx(tx, state); err != nil {
			return err
		}
		if m.testAfterLeaseTxCallback != nil {
			m.testAfterLeaseTxCallback()
		}
		return nil
	})
	if err != nil {
		// Preserve any pre-existing in-memory lease intact on rollback.
		return err
	}
	switch action {
	case actionStoreMem:
		m.putMemoryLease(host, leaseKey, lease)
	case actionDropMem:
		m.deleteMemoryLeases(host, leaseKey)
	}
	return nil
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

	unlock := m.lockHostLeases(host)
	defer unlock()

	intentKey := rootIntentLeaseKey(snapshotRef)
	const (
		promoteNone = iota
		promoteMem
		promotePersisted
	)
	var (
		action int
		lease  WriteLease
	)
	err = host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		action = promoteNone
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
		_, intentInDB := state.WriteLeases[intentKey]
		if !hasActiveSubagentOrLease(state) && !hadTempInDB && !intentInDB {
			lease = WriteLease{
				OwnerID:    rootNamespace,
				Path:       canon,
				Ephemeral:  false,
				AcquiredAt: host.Now(),
			}
			action = promoteMem
			return nil
		}
		if err := acquireWriteLeaseLocked(&state, intentKey, rootNamespace, canon, false, host.Now()); err != nil {
			return err
		}
		action = promotePersisted
		return writeTreeStateTx(tx, state)
	})
	if err != nil {
		return err
	}
	switch action {
	case promoteMem:
		m.swapMemoryLease(host, tempKey, intentKey, lease)
	case promotePersisted:
		m.deleteMemoryLeases(host, tempKey, intentKey)
	}
	return nil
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
	unlock := m.lockHostLeases(host)
	defer unlock()

	if m.deleteMemoryLease(host, leaseKey) {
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
	workDir := strings.TrimSpace(m.config().WorkDir)
	if workDir == "" {
		workDir = strings.TrimSpace(host.CWD())
	}
	unlock := m.lockHostLeases(host)
	defer unlock()

	type restoredLease struct {
		key   string
		lease WriteLease
	}
	var restored []restoredLease

	err := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		restored = nil
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		intents, err := tx.ActiveToolIntents()
		if err != nil {
			return err
		}
		activeSet := make(map[string]bool, len(intents))
		for _, intent := range intents {
			activeSet[intent.SnapshotRef] = true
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
		now := host.Now()
		for _, intent := range intents {
			if intent.Name != "write" && intent.Name != "edit" {
				continue
			}
			key := rootIntentLeaseKey(intent.SnapshotRef)
			if _, persisted := state.WriteLeases[key]; persisted {
				continue
			}
			target, err := resolveToolLeaseTarget(intent.Name, workDir, intent.Arguments)
			if err != nil {
				return fmt.Errorf("orchestrate: restore intent lease %q (%s): %w", key, intent.Name, err)
			}
			canon, err := CanonicalLeasePath(target)
			if err != nil {
				return fmt.Errorf("orchestrate: canonicalize restored intent lease %q: %w", key, err)
			}
			restored = append(restored, restoredLease{
				key: key,
				lease: WriteLease{
					OwnerID:    rootNamespace,
					Path:       canon,
					Ephemeral:  false,
					AcquiredAt: now,
				},
			})
		}
		if !changed {
			return nil
		}
		return writeTreeStateTx(tx, state)
	})
	if err != nil {
		return err
	}
	for _, r := range restored {
		m.putMemoryLease(host, r.key, r.lease)
	}
	return nil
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

func (t *leasedParentTool) ResolveContainedPath(args json.RawMessage) (string, error) {
	resolver, ok := t.inner.(interface {
		ResolveContainedPath(json.RawMessage) (string, error)
	})
	if !ok {
		return "", errors.New("orchestrate: contained tool lacks a path resolver")
	}
	return resolver.ResolveContainedPath(args)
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
