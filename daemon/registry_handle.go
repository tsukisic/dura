package daemon

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

// connACPBackend adapts SessionRegistry to acp.Backend + PreMutationSessionController + CancelSessionController for one connection.
type connACPBackend struct {
	registry *SessionRegistry
	connID   string
}

var (
	_ acp.Backend                      = (*connACPBackend)(nil)
	_ acp.PreMutationSessionController = (*connACPBackend)(nil)
	_ acp.CancelSessionController      = (*connACPBackend)(nil)
	_ acp.ForkSessionController        = (*connACPBackend)(nil)
)

func (b *connACPBackend) AgentInfo() acp.Implementation {
	return acp.Implementation{
		Name:    "durad",
		Title:   "Dura Daemon",
		Version: "1.0.0",
	}
}

func (b *connACPBackend) CreateSession(ctx context.Context, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	return b.registry.CreateSession(ctx, b.connID, req)
}

func (b *connACPBackend) OpenSession(ctx context.Context, req acp.OpenSessionRequest) (acp.SessionHandle, error) {
	return b.registry.OpenSession(ctx, b.connID, req)
}

func (b *connACPBackend) ForkSession(ctx context.Context, req acp.ForkSessionRequest) (acp.SessionHandle, error) {
	return b.registry.ForkSession(ctx, b.connID, req)
}

func (b *connACPBackend) ListSessions(ctx context.Context, cwd string) ([]acp.SessionInfo, error) {
	return b.registry.ListSessions(ctx, cwd)
}

func (b *connACPBackend) DeleteSession(ctx context.Context, sessionID string) error {
	return b.registry.Delete(ctx, b.connID, sessionID)
}

func (b *connACPBackend) DetachSessionForConn(ctx context.Context, sessionID string) error {
	return b.registry.detach(ctx, b.connID, sessionID, true, false, nil)
}

func (b *connACPBackend) DetachRunningSession(ctx context.Context, sessionID string, turnDone <-chan struct{}) error {
	return b.registry.detach(ctx, b.connID, sessionID, true, true, turnDone)
}

func (b *connACPBackend) CloseSessionForConn(ctx context.Context, sessionID string) error {
	return b.registry.Close(ctx, b.connID, sessionID)
}

func (b *connACPBackend) DeleteSessionForConn(ctx context.Context, sessionID string) error {
	return b.registry.Delete(ctx, b.connID, sessionID)
}

func (b *connACPBackend) CancelSessionForConn(ctx context.Context, sessionID string) error {
	return b.registry.Cancel(ctx, b.connID, sessionID)
}

// connSessionHandle is a connection-scoped proxy around a shared sessionEntry.
type connSessionHandle struct {
	registry *SessionRegistry
	entry    *sessionEntry
	connID   string

	// bridgeMu guards the interactive bridge of this connection. It is handed to
	// the shared session only while this connection drives a turn.
	bridgeMu sync.RWMutex
	bridge   acp.ClientBridge
}

var (
	_ acp.SlashCommandHandler = (*connSessionHandle)(nil)
	_ acp.TaskResumer         = (*connSessionHandle)(nil)
	_ acp.ClientBridgeSetter  = (*connSessionHandle)(nil)
	_ acp.ApprovalModeSetter  = (*connSessionHandle)(nil)
	_ acp.FollowUpQueuer      = (*connSessionHandle)(nil)
)

// BindClientBridge stores the bridge the server exposes for this connection.
func (h *connSessionHandle) BindClientBridge(bridge acp.ClientBridge) {
	h.bridgeMu.Lock()
	h.bridge = bridge
	h.bridgeMu.Unlock()

	h.entry.mu.Lock()
	defer h.entry.mu.Unlock()
	if att := h.entry.attachedConns[h.connID]; att != nil {
		att.bridge = bridge
	}
	if bridge == nil {
		if h.entry.interactionConnID == h.connID {
			h.bindInteractionBridgeLocked("", nil)
		}
		return
	}
	driver := h.entry.activeDriverConnID
	if driver != "" && h.entry.retainDetachedWork && h.entry.attachedConns[driver] == nil && h.entry.interactionConnID == "" {
		h.bindInteractionBridgeLocked(h.connID, bridge)
	}
}

func (h *connSessionHandle) currentBridge() acp.ClientBridge {
	h.bridgeMu.RLock()
	defer h.bridgeMu.RUnlock()
	return h.bridge
}

// bindDriverInteractionBridgeLocked publishes the driving client's bridge, or
// hands off to a reattached client when a detached driver drains queued prompts.
func (h *connSessionHandle) bindDriverInteractionBridgeLocked() {
	if bridge := h.currentBridge(); bridge != nil {
		h.bindInteractionBridgeLocked(h.connID, bridge)
		return
	}
	if h.entry.retainDetachedWork && h.entry.attachedConns[h.connID] == nil {
		var bestID string
		var bestBridge acp.ClientBridge
		for id, att := range h.entry.attachedConns {
			if att != nil && att.bridge != nil && (bestID == "" || id < bestID) {
				bestID, bestBridge = id, att.bridge
			}
		}
		if bestBridge != nil {
			h.bindInteractionBridgeLocked(bestID, bestBridge)
			return
		}
	}
	h.bindInteractionBridgeLocked("", nil)
}

// bindInteractionBridgeLocked publishes (or clears) the active interaction bridge
// on the shared session so tool approvals reach the driving client only.
func (h *connSessionHandle) bindInteractionBridgeLocked(connID string, bridge acp.ClientBridge) {
	setter, ok := h.entry.session.(acp.ClientBridgeSetter)
	if !ok {
		return
	}
	setter.BindClientBridge(bridge)
	h.entry.interactionConnID = ""
	if bridge != nil {
		h.entry.interactionConnID = connID
	}
}

// SetApprovalMode switches the session's approval policy for this connection.
func (h *connSessionHandle) SetApprovalMode(ctx context.Context, mode string) (acp.SessionSnapshot, error) {
	if err := h.requireDriverForControl(); err != nil {
		return acp.SessionSnapshot{}, err
	}
	setter, ok := h.entry.session.(acp.ApprovalModeSetter)
	if !ok {
		return acp.SessionSnapshot{}, errors.New("daemon: session does not support an approval mode")
	}
	return setter.SetApprovalMode(ctx, mode)
}

func (h *connSessionHandle) Tasks(ctx context.Context) (acp.SessionTasksResult, error) {
	if err := h.requireAttached(); err != nil {
		return acp.SessionTasksResult{}, err
	}
	list, err := h.entry.session.Tasks(ctx)
	if err != nil {
		return acp.SessionTasksResult{}, err
	}
	result := acp.SessionTasksResult{GenerationID: list.GenerationID, Tasks: make([]acp.SessionTaskInfo, 0, len(list.Tasks))}
	for _, task := range list.Tasks {
		result.Tasks = append(result.Tasks, acp.SessionTaskInfo(task))
	}
	return result, nil
}

func (h *connSessionHandle) SignalTask(ctx context.Context, taskID int64, key string, value json.RawMessage) (string, error) {
	if err := h.requireDriverForControl(); err != nil {
		return "", err
	}
	result, err := h.entry.session.SignalTask(ctx, taskID, key, value)
	return string(result), err
}

// FollowUp queues user input behind the active turn from any attached
// connection. The kernel answers it in a separate generation once the running
// one settles, so the in-flight request is never retried or rewound.
func (h *connSessionHandle) FollowUp(ctx context.Context, msg agent.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := h.requireAttached(); err != nil {
		return err
	}
	queuer, ok := h.entry.session.(followUpSession)
	if !ok {
		return errors.New("daemon: session does not accept follow-up input")
	}
	// Admission and retirement serialize in the session DB. If retirement
	// already committed, the enqueue returns ErrIdle for ACP to hand off.
	return queuer.FollowUpMessage(msg)
}

// followUpSession is the optional capability behind connSessionHandle.FollowUp:
// a ManagedSession that can queue input behind its running turn.
type followUpSession interface {
	FollowUpMessage(agent.Message) error
}

func (h *connSessionHandle) ResumeTurn(ctx context.Context) error {
	return h.withDriverTurn(ctx, func(turnCtx context.Context) error {
		daemon := h.registry.daemon
		run, ok, err := daemon.store.GetSupervisedRun(turnCtx, h.ID())
		if err != nil {
			return err
		}
		if !ok || (run.State != RunStateParked && run.State != RunStateActive) {
			return nil
		}
		driveCtx := context.WithoutCancel(turnCtx)
		stopAbort := context.AfterFunc(turnCtx, h.entry.session.Abort)
		defer stopAbort()
		return daemon.resumeACPTurn(driveCtx, h.entry.session, h.ID(), run.ActiveAttemptKey, run.EphemeralMCPBound)
	})
}

func (h *connSessionHandle) ID() string                    { return h.entry.sessionID }
func (h *connSessionHandle) CWD() string                   { return h.entry.cwd }
func (h *connSessionHandle) Snapshot() acp.SessionSnapshot { return h.entry.session.Snapshot() }
func (h *connSessionHandle) Messages() []agent.Message     { return h.entry.session.Messages() }
func (h *connSessionHandle) Entries() []transcript.Entry   { return h.entry.session.Entries() }
func (h *connSessionHandle) Head() string                  { return h.entry.session.Head() }
func (h *connSessionHandle) Fork(ctx context.Context, entryID string) error {
	return h.withDriverTurn(ctx, func(turnCtx context.Context) error {
		return h.entry.session.Fork(turnCtx, entryID)
	})
}
func (h *connSessionHandle) Subscribe(fn func(agent.Event)) func() {
	return h.entry.session.Subscribe(fn)
}

func (h *connSessionHandle) Abort() {
	_ = h.registry.Cancel(context.Background(), h.connID, h.entry.sessionID)
}

func (h *connSessionHandle) Close() error {
	return h.registry.Close(context.Background(), h.connID, h.entry.sessionID)
}

func (h *connSessionHandle) requireAttached() error {
	h.entry.mu.Lock()
	defer h.entry.mu.Unlock()
	if h.entry.closed || h.entry.deleting {
		return durable.ErrClosed
	}
	if _, ok := h.entry.attachedConns[h.connID]; !ok {
		return errors.New("daemon: connection is not attached to session")
	}
	return nil
}

func (h *connSessionHandle) requireDriverForControl() error {
	h.entry.mu.Lock()
	defer h.entry.mu.Unlock()
	if h.entry.closed || h.entry.deleting {
		return durable.ErrClosed
	}
	if _, ok := h.entry.attachedConns[h.connID]; !ok {
		return errors.New("daemon: connection is not attached to session")
	}
	if h.entry.activeDriverConnID != "" && h.entry.activeDriverConnID != h.connID {
		return fmt.Errorf("%w: session %s is driven by %s", ErrNotActiveDriver, h.entry.sessionID, h.entry.activeDriverConnID)
	}
	return nil
}

func (h *connSessionHandle) requireDriverForQueue() error {
	h.entry.mu.Lock()
	defer h.entry.mu.Unlock()
	if h.entry.closed || h.entry.deleting {
		return durable.ErrClosed
	}
	if h.entry.attachedConns[h.connID] == nil {
		return errors.New("daemon: connection is not attached to session")
	}
	driver := h.entry.activeDriverConnID
	if driver != "" && driver != h.connID && (!h.entry.retainDetachedWork || h.entry.attachedConns[driver] != nil) {
		return fmt.Errorf("%w: session %s is driven by %s", ErrNotActiveDriver, h.ID(), driver)
	}
	return nil
}

func (h *connSessionHandle) withDriverTurn(ctx context.Context, fn func(context.Context) error) error {
	end, err := h.registry.daemon.admitTurn()
	if err != nil {
		return err
	}
	defer end()

	h.entry.mu.Lock()
	if h.entry.closed || h.entry.deleting {
		h.entry.mu.Unlock()
		return durable.ErrClosed
	}
	detachedTurn := h.entry.detachedTurnPendingLocked()
	if h.entry.attachedConns[h.connID] == nil && (!detachedTurn || h.entry.detachedDriver != h.connID) {
		h.entry.mu.Unlock()
		return errors.New("daemon: connection is not attached to session")
	}
	if h.entry.activeDriverConnID != "" {
		driver := h.entry.activeDriverConnID
		h.entry.mu.Unlock()
		return fmt.Errorf("%w: session %s is currently driven by %s", ErrNotActiveDriver, h.entry.sessionID, driver)
	}
	if detachedTurn && h.entry.detachedDriver != h.connID {
		h.entry.mu.Unlock()
		return fmt.Errorf("%w: session %s has pending prompts from a detached connection", ErrNotActiveDriver, h.ID())
	}

	turnCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	h.entry.activeDriverConnID = h.connID
	h.entry.turnCancel = cancel
	h.entry.turnDone = done
	h.bindDriverInteractionBridgeLocked()
	h.entry.mu.Unlock()
	acp.MarkPromptAdmitted(turnCtx)
	defer func() {
		cancel()
		h.entry.mu.Lock()
		h.bindInteractionBridgeLocked("", nil)
		if h.entry.activeDriverConnID == h.connID {
			h.entry.activeDriverConnID = ""
			h.entry.turnCancel = nil
			h.entry.turnDone = nil
		}
		h.entry.mu.Unlock()
		close(done)
	}()

	return fn(turnCtx)
}

func (h *connSessionHandle) withSideTurn(ctx context.Context, fn func(context.Context) error) error {
	end, err := h.registry.daemon.admitTurn()
	if err != nil {
		return err
	}
	defer end()

	h.entry.mu.Lock()
	if h.entry.closed || h.entry.deleting {
		h.entry.mu.Unlock()
		return durable.ErrClosed
	}
	att, ok := h.entry.attachedConns[h.connID]
	if !ok {
		h.entry.mu.Unlock()
		return errors.New("daemon: connection is not attached to session")
	}
	sideCtx, cancel := context.WithCancel(ctx)
	att.sideCancel = cancel
	h.entry.sideTurns++
	h.entry.mu.Unlock()

	defer func() {
		cancel()
		h.entry.mu.Lock()
		h.entry.sideTurns--
		if cur, exists := h.entry.attachedConns[h.connID]; exists && cur == att {
			cur.sideCancel = nil
		}
		h.entry.mu.Unlock()
	}()

	return fn(sideCtx)
}

func (h *connSessionHandle) SetModel(ctx context.Context, modelID string) (acp.SessionSnapshot, error) {
	if err := h.requireDriverForControl(); err != nil {
		return acp.SessionSnapshot{}, err
	}
	snap, err := h.entry.session.SetModel(ctx, modelID)
	if err != nil {
		return acp.SessionSnapshot{}, err
	}
	if err := h.registry.daemon.store.UpdateModelMirror(ctx, h.entry.sessionID, h.entry.session.Model(), ""); err != nil {
		h.registry.daemon.recordPersistError(ctx, "acp", "UpdateModelMirror", h.entry.sessionID, err, nil)
	}
	return snap, nil
}

func (h *connSessionHandle) SetThinking(ctx context.Context, level string) (acp.SessionSnapshot, error) {
	if err := h.requireDriverForControl(); err != nil {
		return acp.SessionSnapshot{}, err
	}
	snap, err := h.entry.session.SetThinking(ctx, level)
	if err != nil {
		return acp.SessionSnapshot{}, err
	}
	if err := h.registry.daemon.store.UpdateModelMirror(ctx, h.entry.sessionID, h.entry.session.Model(), level); err != nil {
		h.registry.daemon.recordPersistError(ctx, "acp", "UpdateModelMirror", h.entry.sessionID, err, map[string]any{"thinkingLevel": level})
	}
	return snap, nil
}

const maxPolicySwitchCASRetries = 4

func (h *connSessionHandle) SetMode(ctx context.Context, modeID string) (acp.SessionSnapshot, error) {
	return h.runPolicySwitchWithRetry(ctx, func() (*PreparedModeSwitch, error) {
		return h.entry.session.PrepareModeSwitch(ctx, modeID)
	})
}

// UpdatePolicy hot-switches any combination of the 4 execution policy dimensions
// using the same 2-phase durability pipeline (WriteModeSwitchPending ->
// CommitModeSwitch -> CommitModeSwitchPending / RollbackModeSwitchPending).
func (h *connSessionHandle) UpdatePolicy(ctx context.Context, patch policy.PolicyPatch) (acp.SessionSnapshot, error) {
	return h.runPolicySwitchWithRetry(ctx, func() (*PreparedModeSwitch, error) {
		return h.entry.session.PreparePolicySwitch(ctx, patch)
	})
}

func (h *connSessionHandle) runPolicySwitchWithRetry(ctx context.Context, prepare func() (*PreparedModeSwitch, error)) (acp.SessionSnapshot, error) {
	var lastErr error
	for attempt := 0; attempt < maxPolicySwitchCASRetries; attempt++ {
		if err := h.requireDriverForControl(); err != nil {
			return acp.SessionSnapshot{}, err
		}
		// Phase 1: Build candidate runner/tools OUTSIDE turnAdmissionMu & WITHOUT touching daemon.db.
		prep, err := prepare()
		if err != nil {
			return acp.SessionSnapshot{}, err
		}
		snap, commitErr := h.commitPreparedPolicySwitch(ctx, prep)
		prep.Cleanup()
		if commitErr == nil {
			return snap, nil
		}
		if !errors.Is(commitErr, errPolicyVersionConflict) {
			return acp.SessionSnapshot{}, commitErr
		}
		lastErr = commitErr
	}
	return acp.SessionSnapshot{}, lastErr
}

func (h *connSessionHandle) commitPreparedPolicySwitch(ctx context.Context, prep *PreparedModeSwitch) (acp.SessionSnapshot, error) {
	// Phase 2: Under turnAdmissionMu, re-verify driver control -> write pending_*
	// -> SetExecution -> promote/rollback (failing RPC if durable promotion fails).
	store := h.registry.daemon.store
	sid := h.entry.sessionID
	snap, err := h.entry.session.CommitModeSwitch(
		ctx,
		prep,
		func() error {
			if err := h.requireDriverForControl(); err != nil {
				return err
			}
			return store.BeginModeSwitchPendingWithPolicy(ctx, sid, prep.Mode, prep.SandboxPolicyJSON, prep.PolicyJSON)
		},
		func(setErr error) error {
			if setErr != nil {
				if rbErr := store.RollbackModeSwitchPending(context.Background(), sid); rbErr != nil {
					h.registry.daemon.recordPersistError(context.Background(), "acp", "RollbackModeSwitchPending", sid, rbErr, map[string]any{"mode": prep.Mode})
				}
				return nil
			}
			if cmErr := store.CommitModeSwitchPending(context.Background(), sid); cmErr != nil {
				h.registry.daemon.recordPersistError(context.Background(), "acp", "CommitModeSwitchPending", sid, cmErr, map[string]any{"mode": prep.Mode})
				if rbErr := store.RollbackModeSwitchPending(context.Background(), sid); rbErr != nil {
					h.registry.daemon.recordPersistError(context.Background(), "acp", "RollbackModeSwitchPending", sid, rbErr, map[string]any{"mode": prep.Mode})
				}
				return fmt.Errorf("persist policy switch: %w", cmErr)
			}
			return nil
		},
	)
	if err != nil && errors.Is(err, ErrExecutionCatalogInconsistent) {
		h.registry.daemon.recordPersistError(context.Background(), "acp", "RollbackExecutionCatalog", sid, err, map[string]any{"mode": prep.Mode})
	}
	return snap, err
}

func (h *connSessionHandle) Prompt(ctx context.Context, msg agent.Message) error {
	end, err := h.registry.daemon.admitTurn()
	if err != nil {
		return err
	}
	defer end()

	h.entry.mu.Lock()
	if h.entry.closed || h.entry.deleting {
		h.entry.mu.Unlock()
		return durable.ErrClosed
	}
	detachedTurn := h.entry.detachedTurnPendingLocked()
	if h.entry.attachedConns[h.connID] == nil && (!detachedTurn || h.entry.detachedDriver != h.connID) {
		h.entry.mu.Unlock()
		return errors.New("daemon: connection is not attached to session")
	}
	if h.entry.activeDriverConnID != "" {
		driver := h.entry.activeDriverConnID
		h.entry.mu.Unlock()
		return fmt.Errorf("%w: session %s is currently driven by %s", ErrNotActiveDriver, h.entry.sessionID, driver)
	}
	if detachedTurn && h.entry.detachedDriver != h.connID {
		h.entry.mu.Unlock()
		return fmt.Errorf("%w: session %s has pending prompts from a detached connection", ErrNotActiveDriver, h.ID())
	}

	turnCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	h.entry.activeDriverConnID = h.connID
	h.entry.turnCancel = cancel
	h.entry.turnDone = done
	sess := h.entry.session
	ephMCP := h.entry.ephemeralMCP
	h.bindDriverInteractionBridgeLocked()
	h.entry.mu.Unlock()
	acp.MarkPromptAdmitted(turnCtx)
	defer func() {
		cancel()
		h.entry.mu.Lock()
		h.bindInteractionBridgeLocked("", nil)
		if h.entry.activeDriverConnID == h.connID {
			h.entry.activeDriverConnID = ""
			h.entry.turnCancel = nil
			h.entry.turnDone = nil
		}
		h.entry.mu.Unlock()
		close(done)
	}()

	// Use daemon's loopCtx as the durable operation lifetime context so that when
	// this connection cancels or disconnects (EOF), sess.Abort() can cleanly commit
	// durable cancellation and retire state.Active=0 instead of leaving a suspended
	// generation blocking peer connections!
	driveCtx := h.registry.daemon.loopCtx
	if driveCtx == nil {
		driveCtx = context.WithoutCancel(turnCtx)
	}
	stopAbort := context.AfterFunc(turnCtx, func() {
		sess.Abort()
	})
	defer stopAbort()

	// An unfinished (running or parked) generation still owns the session:
	// refuse the new prompt from the kernel's own state before touching the run
	// record, so session/resume_turn and the supervisor keep seeing it.
	if pending, err := sess.Tasks(turnCtx); err != nil {
		return err
	} else if pending.GenerationID != 0 {
		return fmt.Errorf("%w: session %s has an unfinished turn; signal or resume it first", sdk.ErrBusy, h.entry.sessionID)
	}

	// Turn keys must stay unique across daemon restarts: a reused key with a
	// different input is rejected by the kernel as a conflict.
	turnKey := fmt.Sprintf("acp:%s:%s", h.entry.sessionID, rand.Text())
	daemon := h.registry.daemon
	if err := daemon.store.MarkTurnActive(driveCtx, h.ID(), turnKey, turnKey, ephMCP); err != nil {
		daemon.recordPersistError(driveCtx, "acp", "MarkTurnActive", h.ID(), err, map[string]any{"turnKey": turnKey})
		return err
	}

	promptErr := sess.PromptMessageWithKey(driveCtx, turnKey, msg)
	if errors.Is(promptErr, sdk.ErrBusy) {
		// A refused prompt must not settle the existing generation.
		return promptErr
	}
	if promptErr != nil || turnCtx.Err() != nil {
		daemon.handleTurnResult(driveCtx, h.ID(), turnKey, promptErr)
		return promptErr
	}
	// Keep the mirror live until the inbox check completes or the next primary
	// receipt replaces it, so takeover also covers the gap between generations.
	return daemon.resumeACPTurn(driveCtx, sess, h.ID(), turnKey, ephMCP)
}
