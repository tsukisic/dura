package orchestrate

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/procmanager"
)

// ErrWriteLeaseConflict is returned when a parent or subagent attempts to write to
// a path that overlaps an active write lease or unsettled tool intent held by another conversation.
var ErrWriteLeaseConflict = errors.New("orchestrate: write directory lease conflict")

// CanonicalLeasePath resolves path to an absolute, symlink-canonicalized path even
// when trailing components do not yet exist on disk.
func CanonicalLeasePath(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("orchestrate: lease path is empty")
	}
	return codingtools.CanonicalMutationKey(path)
}

// PathsOverlap reports whether canonical paths a and b are equal or one is an
// ancestor directory of the other.
func PathsOverlap(a, b string) bool {
	return durable.PathsOverlap(a, b)
}

func isPathAncestor(ancestor, target string) bool {
	if ancestor == string(os.PathSeparator) {
		return strings.HasPrefix(target, ancestor)
	}
	rel, err := filepath.Rel(ancestor, target)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

func normalizeLeaseOwner(ownerID string) string {
	if ownerID == "" || ownerID == durable.RootConversationID || ownerID == rootNamespace {
		return durable.RootConversationID
	}
	return ownerID
}

// checkWriteLeaseConflictTx checks both write_leases and unsettled tool intents
// (tools with status='intent' and non-empty canonical_path) in the same transaction.
func checkWriteLeaseConflictTx(tx *durable.Tx, ownerConvID, canonicalPath string) error {
	ownerConvID = normalizeLeaseOwner(ownerConvID)
	leases, err := tx.ListWriteLeases()
	if err != nil {
		return err
	}
	for _, l := range leases {
		if normalizeLeaseOwner(l.ConversationID) != ownerConvID && PathsOverlap(l.Path, canonicalPath) {
			return fmt.Errorf("%w: %q conflicts with active lease on %q held by %q",
				ErrWriteLeaseConflict, canonicalPath, l.Path, l.ConversationID)
		}
	}
	intents, err := tx.ActiveToolIntentPaths()
	if err != nil {
		return err
	}
	for _, intent := range intents {
		if normalizeLeaseOwner(intent.ConversationID) != ownerConvID && PathsOverlap(intent.CanonicalPath, canonicalPath) {
			return fmt.Errorf("%w: %q conflicts with active tool intent on %q held by %q",
				ErrWriteLeaseConflict, canonicalPath, intent.CanonicalPath, intent.ConversationID)
		}
	}
	return nil
}

func acquireWriteLeaseTx(tx *durable.Tx, lease durable.WriteLease) error {
	lease.ConversationID = normalizeLeaseOwner(lease.ConversationID)
	if err := checkWriteLeaseConflictTx(tx, lease.ConversationID, lease.Path); err != nil {
		return err
	}
	return tx.PutWriteLease(lease)
}

// AcquireWriteLease acquires a write lease for ownerID on path in write_leases
// and returns a leaseKey to pass to ReleaseWriteLease.
func (m *TreeManager) AcquireWriteLease(ctx context.Context, ownerID, path string) (string, error) {
	if m == nil || m.session() == nil {
		return "", nil
	}
	root := m.session()
	canon, err := CanonicalLeasePath(path)
	if err != nil {
		return "", err
	}
	var key string
	err = m.config().Processes.AdmitWrite(func(check func(string, string) error) error {
		scope := root.SessionID()
		if normalizeLeaseOwner(ownerID) != durable.RootConversationID {
			scope = ""
		}
		if err := check(scope, canon); err != nil {
			return err
		}
		var err error
		key, err = acquireSessionWriteLease(ctx, root, ownerID, canon)
		return err
	})
	return key, err
}

func acquireSessionWriteLease(ctx context.Context, root *durablesession.Session, ownerID, canon string) (string, error) {
	ownerConvID := normalizeLeaseOwner(ownerID)
	leaseKey, scope := ownerConvID, "subagent"
	if ownerConvID == durable.RootConversationID {
		leaseKey, scope = durable.RootConversationID+":"+rand.Text(), "ephemeral"
	}
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		if ownerConvID != durable.RootConversationID {
			if err := tx.EnsureConversation(durable.Conversation{
				ID: ownerConvID, ParentID: durable.RootConversationID, Kind: "child",
			}); err != nil {
				return err
			}
		}
		return acquireWriteLeaseTx(tx, durable.WriteLease{
			LeaseKey: leaseKey, ConversationID: ownerConvID, Scope: scope,
			Path: canon, CreatedAt: root.Now().UnixNano(),
		})
	}); err != nil {
		return "", err
	}
	return leaseKey, nil
}

// ReleaseWriteLease removes a previously acquired write lease from write_leases.
func (m *TreeManager) ReleaseWriteLease(ctx context.Context, leaseKey string) error {
	if m == nil || leaseKey == "" || m.session() == nil {
		return nil
	}
	return m.session().Transaction(ctx, func(tx *durable.Tx) error { return tx.DeleteWriteLease(leaseKey) })
}

// AcquireBackgroundWrite holds the root's existing write lease until the
// process group settles. Root edit shares that owner, child turns do not.
func (m *TreeManager) AcquireBackgroundWrite(ctx context.Context, target string) (func() error, error) {
	if m == nil || m.session() == nil {
		return nil, errors.New("orchestrate: background write requires an attached session")
	}
	root := m.session()
	if id := procmanager.RootIDFromContext(ctx); id != "" && root.SessionID() != id {
		return nil, errors.New("orchestrate: background write belongs to a retired session")
	}
	canon, err := CanonicalLeasePath(target)
	if err != nil {
		return nil, err
	}
	return m.config().Processes.ReserveWrite(ctx, root.SessionID(), root, canon, func() (func() error, error) {
		key, err := acquireSessionWriteLease(ctx, root, durable.RootConversationID, canon)
		if err != nil {
			return nil, err
		}
		return func() error {
			return root.Transaction(context.WithoutCancel(ctx), func(tx *durable.Tx) error {
				return tx.DeleteWriteLease(key)
			})
		}, nil
	})
}

func probeSessionWriteLeases(root *durablesession.Session) procmanager.LeaseProbe {
	return func(ctx context.Context, path string) error {
		err := root.Transaction(ctx, func(tx *durable.Tx) error {
			// An empty owner would be normalized to root. Use a reserved
			// sentinel so all leases in this other session are checked.
			return checkWriteLeaseConflictTx(tx, ":", path)
		})
		if errors.Is(err, durable.ErrClosed) {
			return nil
		}
		return err
	}
}

func childWriteTransaction(ctx context.Context, root *durablesession.Session, processes *procmanager.Manager, fn func(*durable.Tx, func(string, string) error) error) error {
	return processes.AdmitWrite(func(check func(string, string) error) error {
		return root.Transaction(ctx, func(tx *durable.Tx) error { return fn(tx, check) })
	})
}

func (m *TreeManager) withRootLease(ctx context.Context, toolName, workDir string, raw json.RawMessage, fn func() error) error {
	target, err := resolveToolLeaseTarget(toolName, workDir, raw)
	if err != nil {
		return err
	}
	leaseKey, err := m.AcquireWriteLease(ctx, durable.RootConversationID, target)
	if err != nil {
		return err
	}
	defer func() {
		if rErr := m.ReleaseWriteLease(context.WithoutCancel(ctx), leaseKey); rErr != nil {
			slog.Warn("orchestrate: release write lease failed", "leaseKey", leaseKey, "error", rErr)
		}
	}()
	return fn()
}

// WrapParentTools wraps parent mutating tools ("edit", "bash") and any
// FileJournal ReplayContained recovery hooks against the unified write_leases table.
func WrapParentTools(tools []agent.Tool, mgr *TreeManager, workDir string) []agent.Tool {
	if mgr == nil || len(tools) == 0 {
		return tools
	}
	wrapped := make([]agent.Tool, len(tools))
	for i, t := range tools {
		if t != nil && (t.Spec().Name == "edit" || t.Spec().Name == "bash") {
			wrapped[i] = newLeasedParentTool(t, mgr, workDir)
		} else {
			wrapped[i] = t
		}
	}
	return wrapped
}

type containedTool interface{ ToolRecovery() *durable.ToolRecovery }

type leasedParentTool struct {
	inner    agent.Tool
	mgr      *TreeManager
	workDir  string
	recovery *durable.ToolRecovery
}

func newLeasedParentTool(inner agent.Tool, mgr *TreeManager, workDir string) agent.Tool {
	lt := &leasedParentTool{inner: inner, mgr: mgr, workDir: workDir}
	if ct, ok := inner.(containedTool); ok && ct.ToolRecovery() != nil {
		orig, name := ct.ToolRecovery(), inner.Spec().Name
		lt.recovery = &durable.ToolRecovery{
			Prepare: func(ctx context.Context, key string, args json.RawMessage) (snapRef string, err error) {
				err = mgr.withRootLease(ctx, name, workDir, args, func() error {
					snapRef, err = orig.Prepare(ctx, key, args)
					return err
				})
				return snapRef, err
			},
			Recover: func(ctx context.Context, intent durable.ToolIntent) error {
				return mgr.withRootLease(ctx, name, workDir, intent.Arguments, func() error { return orig.Recover(ctx, intent) })
			},
			Cleanup: orig.Cleanup,
		}
	}
	return lt
}

func (t *leasedParentTool) Spec() agent.ToolSpec                { return t.inner.Spec() }
func (t *leasedParentTool) ToolRecovery() *durable.ToolRecovery { return t.recovery }
func (t *leasedParentTool) DurableToolVersion() string {
	return appendToolVersion(t.inner, "/writelease")
}

func (t *leasedParentTool) ReplayPolicy() durable.ReplayPolicy {
	if rp, ok := t.inner.(durable.ToolReplayPolicy); ok {
		return rp.ReplayPolicy()
	}
	if rs, ok := t.inner.(agent.ReplaySafeTool); ok && rs.ReplaySafe() {
		return durable.ReplaySafe
	}
	return durable.ReplayUnsafe
}

func (t *leasedParentTool) ResolveContainedPath(args json.RawMessage) (string, error) {
	if r, ok := t.inner.(interface {
		ResolveContainedPath(json.RawMessage) (string, error)
	}); ok {
		return r.ResolveContainedPath(args)
	}
	return "", errors.New("orchestrate: contained tool lacks a path resolver")
}

func (t *leasedParentTool) Execute(ctx context.Context, args json.RawMessage, update func(string)) (blocks []agent.Block, err error) {
	err = t.mgr.withRootLease(ctx, t.inner.Spec().Name, t.workDir, args, func() error {
		blocks, err = t.inner.Execute(ctx, args, update)
		return err
	})
	return blocks, err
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

func validateChildWorkDir(ctx context.Context, parentWorkDir, requested string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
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
	if err == nil && codingtools.IsRuntimeStoragePath(relToParent) {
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
