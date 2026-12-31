package daemon

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/workspace"
)

// CreateSession opens a brand new supervised session and attaches connID.
func (r *SessionRegistry) CreateSession(ctx context.Context, connID string, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	cwd, err := r.resolveCWD(req.CWD)
	if err != nil {
		return nil, err
	}
	dir := r.sessionDirForCWD(cwd)
	sessionID := time.Now().Format("20060102-150405") + "-" + rand.Text()
	sessionDB := filepath.Join(dir, sessionID+".sqlite")
	journalDir := r.journalDirForSession(sessionDB, cwd)

	additionalDirs, err := policy.NormalizeReadableRoots(cwd, req.AdditionalDirectories)
	if err != nil {
		return nil, fmt.Errorf("daemon: invalid additionalDirectories: %w", err)
	}

	opts := acp.LocalSessionOptions{}
	if req.Local != nil {
		opts = *req.Local
	}
	if opts.Sandbox != "" {
		if _, err := policy.ParseSandboxMode(opts.Sandbox); err != nil {
			return nil, err
		}
	}
	if opts.Approval != "" {
		if _, err := policy.ParseApprovalMode(opts.Approval); err != nil {
			return nil, err
		}
	}
	owner, err := r.acquireSessionOwnership(dir, sessionDB)
	if err != nil {
		return nil, err
	}

	execMode := firstNonEmpty(opts.Sandbox, r.daemon.cfg.DefaultSandboxMode)
	sess, err := r.factory.OpenSession(ctx, SessionOpenParams{
		SessionID:    sessionID,
		SessionDB:    sessionDB,
		JournalDir:   journalDir,
		CWD:          cwd,
		Source:       "acp",
		ExecMode:     execMode,
		Model:        firstNonEmpty(opts.Model, r.daemon.cfg.Model),
		approvalMode: opts.Approval, projectTrusted: opts.ProjectTrusted, networkAccess: opts.Network, subagents: opts.Subagents,
		MCPServers:            req.MCPServers,
		AdditionalDirectories: additionalDirs,
		ClientCapabilities:    req.ClientCapabilities,
		defaultApprovalMode:   policy.ApprovalExternal,
		approvalStore:         r.daemon.store,
		Owner:                 owner,
	})
	if err != nil {
		_ = owner.Close()
		return nil, err
	}

	mcpHash := canonicalMCPHash(req.MCPServers)
	additionalDirsHash := policy.CanonicalDirsHash(additionalDirs)
	ephemeralMCP := len(req.MCPServers) > 0
	entry := &sessionEntry{
		sessionID:          sessionID,
		sessionDB:          sessionDB,
		journalDir:         journalDir,
		cwd:                cwd,
		session:            sess,
		mcpHash:            mcpHash,
		additionalDirsHash: additionalDirsHash,
		ephemeralMCP:       ephemeralMCP,
		attachedConns:      map[string]*connAttachment{connID: {connID: connID, mcpHash: mcpHash, mcpServers: slices.Clone(req.MCPServers)}},
	}

	r.mu.Lock()
	r.sessions[sessionID] = entry
	r.mu.Unlock()

	snapVer, snapJSON := extractPolicySnapshot(sess)
	if err := r.daemon.store.UpsertSupervisedRun(ctx, SupervisedRun{
		SessionID:               sessionID,
		SessionDB:               sessionDB,
		JournalDir:              journalDir,
		CWD:                     cwd,
		Source:                  "acp",
		State:                   RunStateIdle,
		Model:                   sess.Model(),
		ApprovalMode:            extractApprovalMode(sess),
		ActiveExecMode:          sess.ExecMode(),
		ActiveSandboxPolicyJSON: sess.SandboxPolicyJSON(),
		PolicySnapshotVersion:   snapVer,
		ActivePolicyJSON:        snapJSON,
		EphemeralMCPBound:       ephemeralMCP,
	}); err != nil {
		r.daemon.recordPersistError(ctx, "acp", "UpsertSupervisedRun", sessionID, err, nil)
	}
	r.daemon.store.RecordEvent(ctx, "acp", "session_created", sessionID, "created ACP session", "", map[string]any{"cwd": cwd, "connId": connID})

	return &connSessionHandle{
		registry: r,
		entry:    entry,
		connID:   connID,
	}, nil
}

// OpenSession attaches connID to an already-open session (after verifying MCP
// compatibility) or opens an existing session DB under durable.AcquireOwnership
// with post-lock os.Stat verification (preventing delete+load empty DB creation).
func (r *SessionRegistry) OpenSession(ctx context.Context, connID string, req acp.OpenSessionRequest) (acp.SessionHandle, error) {
	id, err := validateSessionID(req.SessionID)
	if err != nil {
		return nil, err
	}

	idMu := r.sessionLock(id)
	idMu.Lock()
	defer idMu.Unlock()

	// Case 1: Already open in SessionRegistry — verify host MCP compatibility and attach connID.
	r.mu.Lock()
	existing, isOpen := r.sessions[id]
	r.mu.Unlock()
	if isOpen {
		existing.mu.Lock()
		if !existing.closed && !existing.deleting {
			reqMCPHash := canonicalMCPHash(req.MCPServers)
			if reqMCPHash != existing.mcpHash {
				existing.mu.Unlock()
				return nil, fmt.Errorf("%w: session %s", ErrIncompatibleHostMCP, id)
			}
			reqAdditionalDirs, normErr := policy.NormalizeReadableRoots(existing.cwd, req.AdditionalDirectories)
			if normErr != nil {
				existing.mu.Unlock()
				return nil, fmt.Errorf("daemon: invalid additionalDirectories: %w", normErr)
			}
			reqDirsHash := policy.CanonicalDirsHash(reqAdditionalDirs)
			if reqDirsHash != existing.additionalDirsHash {
				existing.mu.Unlock()
				return nil, fmt.Errorf("%w: session %s", ErrIncompatibleAdditionalDirs, id)
			}
			existing.attachedConns[connID] = &connAttachment{
				connID:     connID,
				mcpHash:    reqMCPHash,
				mcpServers: slices.Clone(req.MCPServers),
			}
			existing.mu.Unlock()
			r.daemon.store.RecordEvent(ctx, "acp", "session_attached", id, "attached peer connection to shared session", "", map[string]any{"connId": connID})
			return &connSessionHandle{
				registry: r,
				entry:    existing,
				connID:   connID,
			}, nil
		}
		existing.mu.Unlock()
	}

	// Case 2: Not currently open — locate DB on disk, acquire exclusive OwnerHandle,
	// and IMMEDIATELY re-os.Stat(path) to prevent concurrent delete + load from recreating an empty DB.
	path, err := r.findSessionFile(ctx, id, req.CWD)
	if err != nil {
		return nil, err
	}
	owner, err := durable.AcquireOwnership(path)
	if err != nil {
		return nil, err
	}
	if _, statErr := os.Stat(path); statErr != nil {
		_ = owner.Close()
		if errors.Is(statErr, os.ErrNotExist) {
			return nil, acp.ErrSessionNotFound
		}
		return nil, statErr
	}

	raw, err := owner.InspectRaw(ctx)
	if err != nil {
		_ = owner.Close()
		return nil, err
	}
	run, hasRun, err := r.daemon.store.GetSupervisedRun(ctx, id)
	if err != nil {
		return nil, errors.Join(err, owner.Close())
	}
	cwd := req.CWD
	if cwd == "" && hasRun && run.CWD != "" {
		cwd = run.CWD
	}
	if cwd == "" {
		if meta, _, metaErr := workspace.ReadTranscriptMetadata(ctx, path); metaErr == nil && meta.CWD != "" {
			cwd = meta.CWD
		}
	}
	resolvedCWD, err := r.resolveCWD(cwd)
	if err != nil {
		_ = owner.Close()
		return nil, err
	}
	journalDir := r.journalDirForSession(path, resolvedCWD)
	if hasRun && run.JournalDir != "" {
		journalDir = run.JournalDir
	}

	var ackIntents map[string]bool
	if hasRun {
		ackIntents = run.AcknowledgedIntentSet()
	} else {
		ackIntents = make(map[string]bool)
	}
	model := r.daemon.cfg.Model
	if savedModel := durablesession.ReadSavedModelFromRaw(raw); savedModel != "" {
		model = savedModel
	}

	var (
		activePol          *policy.EffectivePolicy
		autoContinuedTools []InterruptedToolSummary
		autoContinuePolicy InterruptedRecoveryPolicy
	)
	if hasRun && hasPendingPolicySwitch(run) {
		var verdict SafetyCheckResult
		var recErr error
		run, activePol, verdict, recErr = r.daemon.reconcilePendingPolicyForOpen(ctx, run, raw, resolvedCWD, journalDir, model)
		if recErr != nil {
			_ = owner.Close()
			return nil, recErr
		}
		if !verdict.Safe {
			r.recordOpenBlockedNeedsAttention(ctx, hasRun, id, path, journalDir, resolvedCWD, model, verdict)
			return nil, errors.Join(verdict.Err(), owner.Close())
		}
		ackIntents = run.AcknowledgedIntentSet()
	} else {
		if hasRun {
			activePol, _, err = decodeRunPolicies(run)
			if err != nil {
				return nil, errors.Join(err, owner.Close())
			}
		}
		interruptedPolicy, ipErr := r.daemon.effectiveInterruptedPolicy(run.InterruptedPolicy)
		if ipErr != nil {
			return nil, errors.Join(ipErr, owner.Close())
		}
		verdict := CheckRecoverySafety(ctx, SafetyCheckInput{
			SessionDB:                path,
			JournalDir:               journalDir,
			Raw:                      raw,
			AcknowledgedIntents:      ackIntents,
			InterruptedPolicy:        interruptedPolicy,
			ConversationSandboxModes: buildConversationSandboxModes(run, raw),
		})
		if verdict.Safe && hasRun && hasReadOnlyBashAutoContinue(verdict.AutoContinuedTools) {
			var fpErr error
			verdict, fpErr = r.daemon.verifyReadOnlyBashAutoContinue(ctx, run, raw, activePol, resolvedCWD, journalDir, model, ackIntents, interruptedPolicy, verdict)
			if fpErr != nil {
				return nil, errors.Join(fpErr, owner.Close())
			}
		}
		if !verdict.Safe {
			r.recordOpenBlockedNeedsAttention(ctx, hasRun, id, path, journalDir, resolvedCWD, model, verdict)
			return nil, errors.Join(verdict.Err(), owner.Close())
		}
		autoContinuedTools = verdict.AutoContinuedTools
		autoContinuePolicy = interruptedPolicy
	}

	if hasRun {
		run, err = r.daemon.recoverACPRoot(ctx, run, raw)
		if err != nil {
			return nil, errors.Join(err, owner.Close())
		}
	}

	additionalDirs, err := policy.NormalizeReadableRoots(resolvedCWD, req.AdditionalDirectories)
	if err != nil {
		_ = owner.Close()
		return nil, fmt.Errorf("daemon: invalid additionalDirectories: %w", err)
	}

	execMode := r.daemon.cfg.DefaultSandboxMode
	if hasRun {
		if run.ActiveExecMode != "" {
			execMode = run.ActiveExecMode
		}
	}

	openAckIntents := mergeAcknowledgedIntents(ackIntents, autoContinuedTools)
	sess, err := r.factory.OpenSession(ctx, SessionOpenParams{
		SessionID:             id,
		SessionDB:             path,
		JournalDir:            journalDir,
		CWD:                   resolvedCWD,
		Source:                "acp",
		ExecMode:              execMode,
		Model:                 model,
		MCPServers:            req.MCPServers,
		AdditionalDirectories: additionalDirs,
		ClientCapabilities:    req.ClientCapabilities,
		approvalStore:         r.daemon.store,
		approvalMode:          firstNonEmpty(run.ApprovalMode, approvalModeAuto),
		Policy:                activePol,
		Owner:                 owner,
		AcknowledgedIntents:   openAckIntents,
	})
	if err != nil {
		_ = owner.Close()
		return nil, err
	}

	if len(autoContinuedTools) > 0 {
		if ackErr := r.daemon.handleAutoContinuedTools(ctx, id, "acp", autoContinuePolicy, hasRun, &run, ackIntents, autoContinuedTools); ackErr != nil {
			return nil, errors.Join(ackErr, sess.Close())
		}
	}

	mcpHash := canonicalMCPHash(req.MCPServers)
	additionalDirsHash := policy.CanonicalDirsHash(additionalDirs)
	ephemeralMCP := len(req.MCPServers) > 0
	entry := &sessionEntry{
		sessionID:          id,
		sessionDB:          path,
		journalDir:         journalDir,
		cwd:                resolvedCWD,
		session:            sess,
		mcpHash:            mcpHash,
		additionalDirsHash: additionalDirsHash,
		ephemeralMCP:       ephemeralMCP,
		attachedConns:      map[string]*connAttachment{connID: {connID: connID, mcpHash: mcpHash, mcpServers: slices.Clone(req.MCPServers)}},
	}

	r.mu.Lock()
	r.sessions[id] = entry
	r.mu.Unlock()

	snapVer, snapJSON := extractPolicySnapshot(sess)
	run.SessionID, run.SessionDB, run.JournalDir, run.CWD = id, path, journalDir, resolvedCWD
	run.Source, run.Model = "acp", sess.Model()
	run.ApprovalMode = firstNonEmpty(extractApprovalMode(sess), run.ApprovalMode, approvalModeAuto)
	run.ActiveExecMode, run.ActiveSandboxPolicyJSON = sess.ExecMode(), sess.SandboxPolicyJSON()
	run.PolicySnapshotVersion, run.ActivePolicyJSON = snapVer, snapJSON
	run.EphemeralMCPBound = ephemeralMCP
	if err := r.daemon.store.UpsertSupervisedRun(ctx, run); err != nil {
		r.daemon.recordPersistError(ctx, "acp", "UpsertSupervisedRun", id, err, nil)
	}
	return &connSessionHandle{
		registry: r,
		entry:    entry,
		connID:   connID,
	}, nil
}

func (r *SessionRegistry) recordOpenBlockedNeedsAttention(
	ctx context.Context,
	hasRun bool,
	id, path, journalDir, cwd, model string,
	verdict SafetyCheckResult,
) {
	if !hasRun {
		if err := r.daemon.store.UpsertSupervisedRun(ctx, SupervisedRun{
			SessionID:      id,
			SessionDB:      path,
			JournalDir:     journalDir,
			CWD:            cwd,
			Source:         "acp",
			State:          RunStateActive,
			Model:          model,
			ActiveExecMode: r.daemon.cfg.DefaultSandboxMode,
		}); err != nil {
			r.daemon.recordPersistError(ctx, "acp", "UpsertSupervisedRun", id, err, map[string]any{"reason": verdict.Reason})
			return
		}
	}
	_, transitioned, err := r.daemon.store.TransitionNeedsAttention(ctx, id, verdict.Reason, verdict.Details, verdict.InterruptedTools...)
	if err != nil {
		r.daemon.recordPersistError(ctx, "acp", "TransitionNeedsAttention", id, err, map[string]any{"reason": verdict.Reason})
		return
	}
	if transitioned {
		meta := map[string]any{
			"reason":          verdict.Reason,
			"blockingIntents": verdict.BlockingIntents,
		}
		if len(verdict.InterruptedTools) > 0 {
			meta["interruptedTools"] = verdict.InterruptedTools
		}
		r.daemon.store.RecordEvent(ctx, "acp", "needs_attention", id, "blocked session open", verdict.Details, meta)
	}
}

// Close detaches connID from sessionID, canceling ONLY connID's active turn
// (if connID is the current active driver) and tearing down ONLY connID's host
// MCP resources. If other connections remain attached, the shared session stays open!
func (r *SessionRegistry) Close(ctx context.Context, connID, sessionID string) error {
	return r.detach(ctx, connID, sessionID, false, false, nil)
}

func (r *SessionRegistry) detach(ctx context.Context, connID, sessionID string, disconnected, keepRunning bool, turnDone <-chan struct{}) error {
	id, err := validateSessionID(sessionID)
	if err != nil {
		return err
	}
	idMu := r.sessionLock(id)
	idMu.Lock()
	defer idMu.Unlock()

	r.mu.Lock()
	entry, ok := r.sessions[id]
	r.mu.Unlock()
	if !ok {
		return nil
	}

	entry.mu.Lock()
	att, attached := entry.attachedConns[connID]
	if !attached {
		entry.mu.Unlock()
		return nil
	}
	delete(entry.attachedConns, connID)
	if keepRunning {
		entry.retainDetachedWork = true
		if turnDone != nil && (entry.activeDriverConnID == "" || entry.activeDriverConnID == connID) {
			entry.detachedDriver, entry.detachedTurnDone = connID, turnDone
		}
	}
	var cancel context.CancelFunc
	var sideCancel context.CancelFunc
	var done chan struct{}
	var sess ManagedSession
	if att.sideCancel != nil && !keepRunning {
		sideCancel = att.sideCancel
		att.sideCancel = nil
	}
	if entry.activeDriverConnID == connID && !keepRunning {
		cancel = entry.turnCancel
		done = entry.turnDone
		sess = entry.session
	}
	entry.mu.Unlock()

	// Cancel and wait ONLY for this connection's active turn (never a peer's turn!).
	if sideCancel != nil {
		sideCancel()
	}
	if cancel != nil {
		cancel()
	}
	if sess != nil {
		sess.Abort()
	}
	if done != nil {
		<-done
	}
	if att.onCleanup != nil {
		att.onCleanup()
	}

	entry.mu.Lock()
	remaining := len(entry.attachedConns)
	if remaining > 0 || entry.deleting || entry.closed {
		entry.mu.Unlock()
		r.daemon.store.RecordEvent(ctx, "acp", "session_detached", id, "detached connection while peers remain", "", map[string]any{"connId": connID, "remaining": remaining})
		return nil
	}
	if keepRunning || (disconnected && r.daemon.processes != nil && r.daemon.processes.HasRunning(id)) {
		entry.mu.Unlock()
		return nil
	}
	entry.closed = true
	entry.mu.Unlock()
	return r.retire(entry)
}

// The ACP connection has already accepted these prompts. Keep its driver
// authorization until its foreground queue drains, without retaining a viewer.
func (e *sessionEntry) detachedTurnPendingLocked() bool {
	if e.detachedTurnDone == nil {
		return false
	}
	select {
	case <-e.detachedTurnDone:
		e.detachedDriver, e.detachedTurnDone = "", nil
		return false
	default:
		return true
	}
}

// retire removes a closed entry under its per-session lock.
func (r *SessionRegistry) retire(entry *sessionEntry) error {
	id := entry.sessionID

	r.mu.Lock()
	if r.sessions[id] == entry {
		delete(r.sessions, id)
	}
	r.mu.Unlock()

	if entry.session != nil {
		return entry.session.Close()
	}
	return nil
}

// reapDetachedProcesses releases the SQLite owner once a disconnected
// session's final process has settled. Process output stays in the manager.
func (r *SessionRegistry) reapDetachedProcesses(ctx context.Context) {
	r.mu.Lock()
	entries := make([]*sessionEntry, 0, len(r.sessions))
	for _, entry := range r.sessions {
		entries = append(entries, entry)
	}
	r.mu.Unlock()
	for _, entry := range entries {
		idMu := r.sessionLock(entry.sessionID)
		idMu.Lock()
		entry.mu.Lock()
		retire := !entry.closed && !entry.deleting && len(entry.attachedConns) == 0 &&
			entry.activeDriverConnID == "" && !entry.detachedTurnPendingLocked() && entry.sideTurns == 0 && !r.daemon.processes.HasRunning(entry.sessionID)
		if retire && entry.retainDetachedWork {
			hasWork, err := entry.session.HasBackgroundWork(ctx)
			if err != nil {
				r.daemon.recordPersistError(ctx, "acp", "inspect_detached_background", entry.sessionID, err, nil)
			}
			retire = !hasWork && err == nil
		}
		if retire {
			entry.closed = true
		}
		entry.mu.Unlock()
		if retire {
			if err := r.retire(entry); err != nil {
				r.daemon.recordPersistError(ctx, "acp", "close_detached_session", entry.sessionID, err, nil)
			}
		}
		idMu.Unlock()
	}
}

// Delete arbitrates session deletion under the per-session mutex:
//   - Rejects with ZERO state mutation if any other connection is attached or
//     an active supervisor/queue worker owns the session.
//   - If open in SessionRegistry with only connID (or 0 conns) attached: cancels
//     connID's active turn (if any), calls CloseRetainingOwnership() (zero unlock gap,
//     never self-deadlocking with ErrOwnerLocked), unlinks files under that lock,
//     releases lock, and removes registry & supervised_runs entries.
//   - If NOT open in SessionRegistry: acquires durable.AcquireOwnership(sessionDB)
//     (refusing with ErrOwnerLocked if held by an external process),
//     unlinks files under lock, releases lock.
func (r *SessionRegistry) Delete(ctx context.Context, connID, sessionID string) error {
	id, err := validateSessionID(sessionID)
	if err != nil {
		return err
	}
	idMu := r.sessionLock(id)
	idMu.Lock()
	defer idMu.Unlock()

	// Reject if an active supervisor or queue worker owns this session.
	if r.daemon.isOwnedByBackgroundWorker(id) {
		return fmt.Errorf("%w: session %s", ErrSessionOwnedByWorkers, id)
	}
	if run, ok, err := r.daemon.store.GetSupervisedRun(ctx, id); err != nil {
		return err
	} else if ok && run.Source == "queue" && isSupervisedRunLive(run.State) {
		return fmt.Errorf("%w: session %s", ErrSessionOwnedByWorkers, id)
	}

	r.mu.Lock()
	entry, isOpen := r.sessions[id]
	r.mu.Unlock()

	if isOpen {
		entry.mu.Lock()
		if entry.deleting {
			entry.mu.Unlock()
			return fmt.Errorf("daemon: session %s is already being deleted", id)
		}
		// Verify NO other connection is attached (only empty or solely connID).
		for otherID := range entry.attachedConns {
			if otherID != connID {
				entry.mu.Unlock()
				return fmt.Errorf("%w: session %s has peer connection %s", ErrSessionInUseByPeers, id, otherID)
			}
		}
		if entry.activeDriverConnID != "" && entry.activeDriverConnID != connID {
			entry.mu.Unlock()
			return fmt.Errorf("%w: session %s driven by %s", ErrSessionInUseByPeers, id, entry.activeDriverConnID)
		}

		// Approved! Mark deleting BEFORE unlocking to drain sole connID's turn.
		entry.deleting = true
		var cancel context.CancelFunc
		var done chan struct{}
		sess := entry.session
		if entry.activeDriverConnID == connID {
			cancel = entry.turnCancel
			done = entry.turnDone
		}
		sessionDB := entry.sessionDB
		journalDir := entry.journalDir
		sessionCWD := entry.cwd
		entry.mu.Unlock()

		if cancel != nil {
			cancel()
		}
		if done != nil {
			if sess != nil {
				sess.Abort()
			}
			<-done
		}

		// Close SQLite while RETAINING the exact cross-process OwnerHandle FD!
		owner, closeErr := sess.CloseRetainingOwnership()
		if closeErr != nil && owner == nil {
			entry.mu.Lock()
			entry.deleting = false
			entry.mu.Unlock()
			return closeErr
		}
		unlinkErr := unlinkSessionArtifacts(sessionDB, journalDir)
		releaseErr := owner.Close()
		r.removeEmptySessionDir(sessionDB, sessionCWD)

		entry.mu.Lock()
		entry.closed = true
		entry.attachedConns = nil
		entry.mu.Unlock()
		r.mu.Lock()
		if r.sessions[id] == entry {
			delete(r.sessions, id)
		}
		r.mu.Unlock()

		if err := r.daemon.store.DeleteSupervisedRun(ctx, id); err != nil {
			r.daemon.recordPersistError(ctx, "acp", "DeleteSupervisedRun", id, err, nil)
		}
		r.daemon.store.RecordEvent(ctx, "acp", "session_deleted", id, "deleted active session via CloseRetainingOwnership", "", map[string]any{"connId": connID})
		return errors.Join(closeErr, unlinkErr, releaseErr)
	}

	// Not open in registry: find file, acquire exclusive OwnerHandle (rejects if
	// held by an external process), unlink under lock, release.
	path, err := r.findSessionFile(ctx, id, "")
	if err != nil {
		return err
	}
	var (
		journalDir string
		sessionCWD string
	)
	if run, ok, _ := r.daemon.store.GetSupervisedRun(ctx, id); ok {
		journalDir = run.JournalDir
		sessionCWD = run.CWD
	}
	owner, err := durable.AcquireOwnership(path)
	if err != nil {
		return err
	}
	unlinkErr := unlinkSessionArtifacts(path, journalDir)
	releaseErr := owner.Close()
	r.removeEmptySessionDir(path, sessionCWD)
	if err := r.daemon.store.DeleteSupervisedRun(ctx, id); err != nil {
		r.daemon.recordPersistError(ctx, "acp", "DeleteSupervisedRun", id, err, nil)
	}
	r.daemon.store.RecordEvent(ctx, "acp", "session_deleted", id, "deleted closed session under OwnerHandle", "", map[string]any{"connId": connID})
	return errors.Join(unlinkErr, releaseErr)
}

func unlinkSessionArtifacts(sessionDB, journalDir string) error {
	var errs []error
	for _, suffix := range []string{"", "-wal", "-shm", ".name"} {
		if err := os.Remove(sessionDB + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	stem := strings.TrimSuffix(sessionDB, filepath.Ext(sessionDB))
	if stem != "" {
		if err := os.RemoveAll(stem + ".subagents"); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	if strings.TrimSpace(journalDir) != "" {
		if err := os.RemoveAll(journalDir); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// removeEmptySessionDir best-effort removes an empty per-CWD managed session
// bucket directory after session artifacts and .dura-owner.lock have been
// unlinked. Explicit SessionDir layouts, external directories, root aliases,
// symlink buckets, and non-empty directories are never removed.
func (r *SessionRegistry) removeEmptySessionDir(sessionDB, sessionCWD string) {
	if strings.TrimSpace(sessionDB) == "" || strings.TrimSpace(r.daemon.cfg.SessionDir) != "" {
		return
	}
	root := strings.TrimSpace(r.sessionsRootDir())
	if root == "" {
		return
	}
	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return
	}
	rootReal, err := filepath.EvalSymlinks(rootAbs)
	if err != nil {
		return
	}
	rootReal = filepath.Clean(rootReal)

	dirAbs, err := filepath.Abs(filepath.Dir(sessionDB))
	if err != nil {
		return
	}
	dirAbs = filepath.Clean(dirAbs)
	if dirAbs == "" || dirAbs == "." || dirAbs == string(filepath.Separator) || dirAbs == rootReal {
		return
	}
	// Require dirAbs to be a direct child of the real managed sessions root.
	parentReal, err := filepath.EvalSymlinks(filepath.Dir(dirAbs))
	if err != nil || filepath.Clean(parentReal) != rootReal {
		return
	}
	if strings.TrimSpace(sessionCWD) != "" {
		expectedBucket := SessionDirectory(r.daemon.cfg.HomeDir, sessionCWD)
		if filepath.Base(dirAbs) != filepath.Base(expectedBucket) {
			return
		}
	}
	// Reject symlinks explicitly and use rmdir(2) so only an empty real
	// directory can ever be removed.
	fi, err := os.Lstat(dirAbs)
	if err != nil || !fi.IsDir() {
		return
	}
	_ = syscall.Rmdir(dirAbs)
}

// Cancel allows ONLY the current activeDriverConnID to cancel an active turn.
func (r *SessionRegistry) Cancel(_ context.Context, connID, sessionID string) error {
	id, err := validateSessionID(sessionID)
	if err != nil {
		return err
	}
	r.mu.Lock()
	entry, ok := r.sessions[id]
	r.mu.Unlock()
	if !ok {
		return acp.ErrSessionNotFound
	}
	entry.mu.Lock()
	// If this connection has an in-flight connection-local side request (e.g. /btw),
	// cancel ONLY that side request without interfering with a peer's active turn.
	if att, ok := entry.attachedConns[connID]; ok && att.sideCancel != nil {
		sideCancel := att.sideCancel
		att.sideCancel = nil
		entry.mu.Unlock()
		sideCancel()
		return nil
	}
	if entry.activeDriverConnID == "" {
		entry.mu.Unlock()
		return nil
	}
	if _, ownAttached := entry.attachedConns[entry.activeDriverConnID]; entry.activeDriverConnID != connID && (ownAttached || entry.attachedConns[connID] == nil || !entry.retainDetachedWork) {
		entry.mu.Unlock()
		return fmt.Errorf("%w: cancel rejected for %s (active driver is %s)", ErrNotActiveDriver, connID, entry.activeDriverConnID)
	}
	cancel := entry.turnCancel
	sess := entry.session
	entry.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if sess != nil {
		sess.Abort()
	}
	return nil
}

// ListSessions enumerates known sessions from the sessions root (or cwd).
func (r *SessionRegistry) ListSessions(ctx context.Context, cwd string) ([]acp.SessionInfo, error) {
	var dirs []string
	var filterCWD string
	if strings.TrimSpace(cwd) != "" {
		resolved, err := r.resolveCWD(cwd)
		if err != nil {
			return nil, err
		}
		filterCWD = canonicalPath(resolved)
		dirs = []string{r.sessionDirForCWD(resolved)}
	} else if strings.TrimSpace(r.daemon.cfg.SessionDir) != "" {
		dirs = []string{r.daemon.cfg.SessionDir}
	} else {
		root := r.sessionsRootDir()
		entries, err := os.ReadDir(root)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		for _, e := range entries {
			if e.IsDir() {
				dirs = append(dirs, filepath.Join(root, e.Name()))
			}
		}
	}

	type scored struct {
		info acp.SessionInfo
		mod  time.Time
	}
	var items []scored
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".sqlite") {
				continue
			}
			full := filepath.Join(dir, e.Name())
			info, err := e.Info()
			if err != nil {
				continue
			}
			itemCWD := filterCWD
			if meta, _, err := workspace.ReadTranscriptMetadata(ctx, full); err == nil && meta.CWD != "" {
				itemCWD = meta.CWD
			}
			if filterCWD != "" && itemCWD != "" && canonicalPath(itemCWD) != filterCWD {
				continue
			}
			id := strings.TrimSuffix(e.Name(), ".sqlite")
			var title string
			if rawName, nameErr := os.ReadFile(full + ".name"); nameErr == nil {
				title = strings.TrimSpace(string(rawName))
			} else if !errors.Is(nameErr, os.ErrNotExist) {
				slog.Warn("daemon: read session name", "session_id", id, "error", nameErr)
			}
			items = append(items, scored{
				info: acp.SessionInfo{
					SessionID: id,
					Title:     title,
					CWD:       itemCWD,
					UpdatedAt: info.ModTime().UTC().Format(time.RFC3339),
				},
				mod: info.ModTime(),
			})
		}
	}
	slices.SortFunc(items, func(a, b scored) int {
		if d := b.mod.Compare(a.mod); d != 0 {
			return d
		}
		return cmp.Compare(b.info.SessionID, a.info.SessionID)
	})
	out := make([]acp.SessionInfo, len(items))
	for i, it := range items {
		out[i] = it.info
	}
	return out, nil
}

func extractPolicySnapshot(sess ManagedSession) (int, string) {
	if p, ok := sess.(policySnapshotProvider); ok {
		return p.ActivePolicySnapshot()
	}
	return 0, ""
}

func extractApprovalMode(sess ManagedSession) string {
	if p, ok := sess.(approvalModeProvider); ok {
		return p.ApprovalMode()
	}
	return ""
}

func canonicalPath(p string) string {
	return NormalizeSessionCWD(p)
}
