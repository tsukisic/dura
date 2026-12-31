package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/sdk"
)

// ErrorClass categorizes turn execution errors for supervisor retry/triage.
type ErrorClass string

const (
	ErrClassCanceled  ErrorClass = "canceled"
	ErrClassPermanent ErrorClass = "permanent"
	ErrClassTransient ErrorClass = "transient"
	ErrClassOther     ErrorClass = "other"
)

// ClassifyError classifies an error into canceled, permanent auth/config (401/403),
// transient retryable (429/503/rate-limit/temp net), or non-transient failure.
func ClassifyError(err error) ErrorClass {
	if err == nil {
		return ErrClassOther
	}
	if errors.Is(err, context.Canceled) {
		return ErrClassCanceled
	}
	var apiErr *provider.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.StatusCode {
		case 401, 403:
			return ErrClassPermanent
		case 408, 429, 500, 502, 503, 504, 529:
			return ErrClassTransient
		}
	}
	if _, retryable := agent.ModelRetryAdvice(err); retryable {
		return ErrClassTransient
	}
	var netErr net.Error
	if errors.As(err, &netErr) && (netErr.Timeout()) {
		return ErrClassTransient
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "context canceled") {
		return ErrClassCanceled
	}
	for _, pat := range []string{
		"http 401", "status 401", "401 unauthorized", "unauthorized", "invalid api key", "invalid_api_key", "authentication_error",
		"http 403", "status 403", "403 forbidden", "forbidden", "permission_error",
	} {
		if strings.Contains(msg, pat) {
			return ErrClassPermanent
		}
	}
	for _, pat := range []string{
		"http 429", "status 429", "429 ", "too many requests", "rate limit", "rate_limit",
		"http 503", "status 503", "503 ", "service unavailable", "temporarily unavailable",
		"http 502", "status 502", "bad gateway",
		"http 504", "status 504", "gateway timeout",
		"http 500", "status 500", "internal server error", "overloaded",
		"connection refused", "connection reset", "broken pipe", "i/o timeout", "unexpected eof",
	} {
		if strings.Contains(msg, pat) {
			return ErrClassTransient
		}
	}
	return ErrClassOther
}

func (d *Daemon) handleTurnResult(ctx context.Context, sessionID, attemptKey string, err error) {
	if errors.Is(err, sdk.ErrSessionParked) {
		// Parked by this process: its gates were just evaluated, so the
		// supervisor only needs to reopen it once its deadline passes.
		d.gateReevaluated.Store(sessionID, struct{}{})
		if parkErr := d.store.TransitionParked(ctx, sessionID, "session_parked", time.Time{}); parkErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionParked", sessionID, parkErr, nil)
		}
		return
	}
	if err == nil {
		if tErr := d.store.TransitionTerminal(ctx, sessionID, RunStateCompleted, "", ""); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionTerminal", sessionID, tErr, map[string]any{"state": RunStateCompleted, "attemptKey": attemptKey})
		}
		d.store.RecordEvent(ctx, "supervisor", "turn_completed", sessionID, "turn completed", "", map[string]any{"attemptKey": attemptKey})
		return
	}

	class := ClassifyError(err)
	var failure *durablesession.RunFailure
	if errors.As(err, &failure) {
		d.needsAttention(ctx, sessionID, failure.Code, err.Error())
		return
	}
	switch class {
	case ErrClassCanceled:
		if tErr := d.store.TransitionTerminal(ctx, sessionID, RunStateCanceled, "canceled", err.Error()); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionTerminal", sessionID, tErr, map[string]any{"state": RunStateCanceled, "attemptKey": attemptKey})
		}
		d.store.RecordEvent(ctx, "supervisor", "turn_canceled", sessionID, "turn canceled", err.Error(), map[string]any{"attemptKey": attemptKey})
	case ErrClassPermanent:
		if _, _, tErr := d.store.TransitionNeedsAttention(ctx, sessionID, "auth_or_config_error", err.Error()); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionNeedsAttention", sessionID, tErr, map[string]any{"reason": "auth_or_config_error", "attemptKey": attemptKey})
		}
		d.store.RecordEvent(ctx, "supervisor", "needs_attention", sessionID, "permanent auth/config error", err.Error(), map[string]any{"reason": "auth_or_config_error"})
	default:
		if tErr := d.store.TransitionTerminal(ctx, sessionID, RunStateFailed, "turn_failed", err.Error()); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionTerminal", sessionID, tErr, map[string]any{"state": RunStateFailed, "attemptKey": attemptKey})
		}
		d.store.RecordEvent(ctx, "supervisor", "turn_failed", sessionID, "turn failed", err.Error(), map[string]any{"attemptKey": attemptKey})
	}
}

func (d *Daemon) resumeACPTurn(ctx context.Context, sess ManagedSession, sessionID, key string, ephemeralMCP bool) error {
	key, err := d.driveACPTurn(ctx, sess, sessionID, key, ephemeralMCP)
	if key != "" && ctx.Err() == nil {
		d.handleTurnResult(ctx, sessionID, key, err)
	}
	return err
}

// driveACPTurn publishes each admitted follow-up before it can run and returns
// the turn key to settle. The session DB remains authoritative if publishing
// the new key fails, in which case the caller must not settle an older turn.
func (d *Daemon) driveACPTurn(ctx context.Context, sess ManagedSession, sessionID, key string, ephemeralMCP bool) (string, error) {
	var err, mirrorErr error
	if queued, ok := sess.(interface {
		ResumeWithQueuedTurn(context.Context, func(context.Context, string) error) error
	}); ok {
		err = queued.ResumeWithQueuedTurn(ctx, func(ctx context.Context, nextKey string) error {
			mirrorErr = d.store.MarkTurnActive(ctx, sessionID, nextKey, nextKey, ephemeralMCP)
			if mirrorErr != nil {
				d.recordPersistError(ctx, "acp", "MarkTurnActive", sessionID, mirrorErr, map[string]any{"turnKey": nextKey})
				return mirrorErr
			}
			key = nextKey
			return nil
		})
	} else {
		err = sess.Resume(ctx)
	}
	if mirrorErr != nil {
		key = ""
	}
	return key, err
}

// finishRecoveredTurn completes the ownership handoff before publishing the
// recovered outcome. Keep ACP attachment serialized across both operations.
func (d *Daemon) finishRecoveredTurn(ctx context.Context, sess ManagedSession, run SupervisedRun, key string, turnErr error) {
	lock := d.registry.sessionLock(run.SessionID)
	lock.Lock()
	defer lock.Unlock()
	if err := sess.Close(); err != nil {
		d.recordPersistError(ctx, "supervisor", "CloseSession", run.SessionID, err, nil)
		return
	}
	if (key != "" || run.Source != "acp") && ctx.Err() == nil {
		d.handleTurnResult(ctx, run.SessionID, key, turnErr)
	}
}

func (d *Daemon) recoverACPRoot(ctx context.Context, run SupervisedRun, raw durable.RawInspection) (SupervisedRun, error) {
	if run.Source != "acp" || run.State == RunStateNeedsAttention {
		return run, nil
	}
	active, _, err := durablesession.ReadGenerationStateFromRaw(raw)
	if err != nil || active == 0 {
		return run, err
	}
	for _, sub := range raw.Submissions {
		if !sub.IsPrimary || sub.ConversationID != durable.RootConversationID || sub.GenerationID != active || sub.Status.Terminal() {
			continue
		}
		if isSupervisedRunLive(run.State) && run.ActiveAttemptKey == sub.TurnKey {
			break
		}
		if err := d.store.MarkTurnActive(ctx, run.SessionID, sub.TurnKey, sub.TurnKey, run.EphemeralMCPBound); err != nil {
			return run, err
		}
		run.State, run.Reason = RunStateActive, ""
		run.BaseTurnKey, run.ActiveAttemptKey = sub.TurnKey, sub.TurnKey
		run.NextRetryAt, run.LastError, run.AttemptCount = "", "", 0
		break
	}
	return run, nil
}

func (d *Daemon) needsAttention(ctx context.Context, sessionID, reason, message string) {
	if _, _, err := d.store.TransitionNeedsAttention(ctx, sessionID, reason, message); err != nil {
		d.recordPersistError(ctx, "supervisor", "TransitionNeedsAttention", sessionID, err, map[string]any{"reason": reason})
	}
	d.store.RecordEvent(ctx, "supervisor", "needs_attention", sessionID, reason, message, nil)
}

// gateAlreadyReevaluated reports whether this process has seen the session
// park after evaluating its gates (recorded by handleTurnResult). Until then
// the supervisor reopens it, so a failed reopen is retried on the next tick.
func (d *Daemon) gateAlreadyReevaluated(sessionID string) bool {
	_, ok := d.gateReevaluated.Load(sessionID)
	return ok
}

func isSupervisedRunLive(state string) bool {
	return state == RunStateActive || state == RunStateBackoff || state == RunStateParked
}

func (d *Daemon) runSupervisorLoop(ctx context.Context) {
	// Run an immediate startup triage pass before entering the periodic loop.
	d.ReconcileSupervisedRuns(ctx)

	tick := d.cfg.TickInterval
	if tick <= 0 {
		tick = time.Second
	}
	timer := time.NewTicker(tick)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			d.registry.reapDetachedProcesses(ctx)
			d.ReconcileSupervisedRuns(ctx)
		}
	}
}

func hasPendingPolicySwitch(run SupervisedRun) bool {
	return strings.TrimSpace(run.PendingExecMode) != "" || strings.TrimSpace(run.PendingPolicyJSON) != ""
}

// ReconcileSupervisedRuns inspects all supervised live runs in daemon.db
// (plus any idle/terminal runs with an unreconciled pending_* mode switch or
// unchecked detached background tasks after restart), performs single-lock
// crash safety triage, resumes live tasks, executes due RetryFailedTurn backoff
// attempts, and classifies terminal outcomes.
func (d *Daemon) ReconcileSupervisedRuns(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	ver, verErr := d.store.SupervisedRunsVersion(ctx)
	if verErr == nil {
		d.reconcileCacheMu.Lock()
		idleSkip := d.reconcileIdleValid && d.reconcileIdleVer == ver
		d.reconcileCacheMu.Unlock()
		if idleSkip {
			return
		}
	}
	runs, err := d.store.ListSupervisedRunsForReconcile(ctx)
	if err != nil {
		d.store.RecordEvent(ctx, "supervisor", "list_error", "", "failed to list supervised runs", err.Error(), nil)
		return
	}
	seen := make(map[string]bool, len(runs))
	for _, run := range runs {
		if ctx.Err() != nil {
			return
		}
		seen[run.SessionID] = true
		d.reconcileRun(ctx, run, false)
	}
	skipTerminalSweep := false
	if verErr == nil {
		d.reconcileCacheMu.Lock()
		skipTerminalSweep = d.terminalSweepValid && d.terminalSweepVer == ver
		d.reconcileCacheMu.Unlock()
	}
	allTerminalChecked := skipTerminalSweep
	if !skipTerminalSweep {
		allRuns, err := d.store.ListSupervisedRuns(ctx)
		if err != nil {
			d.store.RecordEvent(ctx, "supervisor", "list_error", "", "failed to list terminal runs for background recovery", err.Error(), nil)
			return
		}
		allTerminalChecked = true
		for _, run := range allRuns {
			if ctx.Err() != nil {
				return
			}
			if seen[run.SessionID] || isSupervisedRunLive(run.State) || hasPendingPolicySwitch(run) {
				continue
			}
			checkedKey := terminalBgCheckKey(run)
			if _, done := d.terminalBgChecked.Load(checkedKey); done {
				continue
			}
			if strings.TrimSpace(run.SessionDB) == "" {
				d.terminalBgChecked.Store(checkedKey, struct{}{})
				continue
			}
			if _, statErr := os.Stat(run.SessionDB); errors.Is(statErr, os.ErrNotExist) {
				d.terminalBgChecked.Store(checkedKey, struct{}{})
				continue
			}
			hasLive, liveErr := durable.HasLiveTasks(ctx, run.SessionDB)
			if liveErr != nil {
				if errors.Is(liveErr, os.ErrNotExist) {
					d.terminalBgChecked.Store(checkedKey, struct{}{})
					continue
				}
				allTerminalChecked = false
				continue
			}
			if !hasLive {
				d.terminalBgChecked.Store(checkedKey, struct{}{})
				continue
			}
			allTerminalChecked = false
			d.reconcileRun(ctx, run, true)
		}
	}
	if verErr == nil && ctx.Err() == nil && allTerminalChecked {
		if verAfter, afterErr := d.store.SupervisedRunsVersion(ctx); afterErr == nil && verAfter == ver {
			d.reconcileCacheMu.Lock()
			d.terminalSweepValid = true
			d.terminalSweepVer = ver
			d.reconcileIdleValid = len(runs) == 0
			d.reconcileIdleVer = ver
			d.reconcileCacheMu.Unlock()
		}
	}
}

func terminalBgCheckKey(run SupervisedRun) string {
	return run.SessionID + "\x00" + run.UpdatedAt
}

func (d *Daemon) backgroundCtx(fallback context.Context) context.Context {
	if d.loopCtx != nil {
		return d.loopCtx
	}
	return fallback
}

// handoffBackgroundSession transfers an already-claimed background worker and
// open session handle to a tracked goroutine that drives detached background
// tasks to completion and closes the session.
func (d *Daemon) handoffBackgroundSession(ctx context.Context, sessionID, checkedKey string, sess ManagedSession, releaseQueueSlot func()) {
	bgCtx := d.backgroundCtx(ctx)
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		defer d.releaseBackgroundWorker(sessionID)
		if releaseQueueSlot != nil {
			defer releaseQueueSlot()
		}
		err := sess.WaitForBackgroundIdle(bgCtx)
		if err != nil && bgCtx.Err() == nil {
			d.recordPersistError(bgCtx, "supervisor", "WaitForBackgroundIdle", sessionID, err, nil)
		} else if err == nil && checkedKey != "" {
			d.terminalBgChecked.Store(checkedKey, struct{}{})
		}
		if closeErr := sess.Close(); closeErr != nil {
			d.recordPersistError(context.WithoutCancel(bgCtx), "supervisor", "CloseSession", sessionID, closeErr, nil)
		}
	}()
}

func (d *Daemon) reconcileOneRun(ctx context.Context, run SupervisedRun) {
	d.reconcileRun(ctx, run, false)
}

func (d *Daemon) reconcileRun(ctx context.Context, run SupervisedRun, checkTerminalBg bool) {
	if d.registry.HasOpenSession(run.SessionID) {
		return
	}
	now := time.Now().UTC()
	if run.State == RunStateBackoff && run.NextRetryAt != "" && !hasPendingPolicySwitch(run) {
		if retryAt, err := time.Parse(time.RFC3339Nano, run.NextRetryAt); err == nil && now.Before(retryAt) {
			return
		}
	}

	if !d.claimBackgroundWorker(run.SessionID) {
		return
	}
	backgroundOwnsSession := false
	defer func() {
		if !backgroundOwnsSession {
			d.releaseBackgroundWorker(run.SessionID)
		}
	}()
	var releaseQueueSlot func()
	defer func() {
		if releaseQueueSlot != nil {
			releaseQueueSlot()
		}
	}()
	claimQueueSlot := func() bool {
		if run.Source != "queue" || releaseQueueSlot != nil {
			return true
		}
		key := queueSessionSlotKey(run.SessionID)
		if !d.claimQueueSlot(key, run.SessionID) {
			return false
		}
		releaseQueueSlot = func() { d.releaseQueueSlot(key) }
		return true
	}
	handoffQueueSlot := func() func() {
		release := releaseQueueSlot
		releaseQueueSlot = nil
		return release
	}

	// Re-read fresh row under worker claim.
	fresh, ok, err := d.store.GetSupervisedRun(ctx, run.SessionID)
	if err != nil {
		d.recordPersistError(ctx, "supervisor", "GetSupervisedRun", run.SessionID, err, nil)
		return
	}
	if !ok || (!isSupervisedRunLive(fresh.State) && !hasPendingPolicySwitch(fresh) && !checkTerminalBg) {
		return
	}
	run = fresh
	checkedKey := terminalBgCheckKey(run)

	// Serialize inspection of ACP sessions and idle/terminal policy recovery
	// with attachment. Keep the registry lock until the inspection owner is
	// released or handed to a managed session that will drive the turn.
	unlockAttachment := func() {}
	if !isSupervisedRunLive(run.State) || run.Source == "acp" {
		idMu := d.registry.sessionLock(run.SessionID)
		idMu.Lock()
		unlockAttachment = sync.OnceFunc(idMu.Unlock)
		defer unlockAttachment()
		if d.registry.HasOpenSession(run.SessionID) {
			return
		}
		latest, exists, err := d.store.GetSupervisedRun(ctx, run.SessionID)
		if err != nil {
			d.recordPersistError(ctx, "supervisor", "GetSupervisedRun", run.SessionID, err, nil)
			return
		}
		if !exists || (!isSupervisedRunLive(latest.State) && !hasPendingPolicySwitch(latest) && !checkTerminalBg) {
			return
		}
		run = latest
		checkedKey = terminalBgCheckKey(run)
	}

	// Acquire single exclusive OwnerHandle for triage + handover.
	owner, err := durable.AcquireOwnership(run.SessionDB)
	if err != nil {
		if errors.Is(err, durable.ErrOwnerLocked) {
			return // owned by another process (e.g., standalone CLI)
		}
		d.store.RecordEvent(ctx, "supervisor", "lock_error", run.SessionID, "failed to acquire owner lock", err.Error(), nil)
		return
	}
	closeOwner := func() {
		if owner != nil {
			if err := owner.Close(); err != nil {
				d.recordPersistError(ctx, "supervisor", "CloseOwner", run.SessionID, err, nil)
			}
			owner = nil
		}
	}
	defer closeOwner()

	raw, err := owner.InspectRaw(ctx)
	if err != nil {
		d.store.RecordEvent(ctx, "supervisor", "inspect_error", run.SessionID, "InspectRaw failed", err.Error(), nil)
		return
	}
	run, err = d.recoverACPRoot(ctx, run, raw)
	if err != nil {
		d.recordPersistError(ctx, "supervisor", "RecoverACPRoot", run.SessionID, err, nil)
		return
	}
	terminalBgOnly := !isSupervisedRunLive(run.State) && !hasPendingPolicySwitch(run)

	if terminalBgOnly && len(raw.LiveTasks) == 0 {
		d.terminalBgChecked.Store(checkedKey, struct{}{})
		return
	}
	rootActive, rootAborted, stateErr := durablesession.ReadGenerationStateFromRaw(raw)
	hasLiveRoot := slices.ContainsFunc(raw.LiveTasks, func(task durable.Task) bool {
		return task.ID == rootActive || (task.Owner == 0 && !task.Background && task.ConversationID == durable.RootConversationID)
	})
	if hasLiveRoot && run.State == RunStateParked && !hasPendingPolicySwitch(run) && raw.Parked && !raw.CancelRequested &&
		(raw.ParkUntil.IsZero() || now.Before(raw.ParkUntil)) && d.gateAlreadyReevaluated(run.SessionID) {
		if !raw.ParkUntil.IsZero() && run.NextRetryAt != formatTS(raw.ParkUntil) {
			if err := d.store.TransitionParked(ctx, run.SessionID, run.Reason, raw.ParkUntil); err != nil {
				d.recordPersistError(ctx, "supervisor", "TransitionParked", run.SessionID, err, nil)
			}
		}
		return
	}

	// Refresh model mirror from authoritative session SQLite DB.
	if savedModel := durablesession.ReadSavedModelFromRaw(raw); savedModel != "" && savedModel != run.Model {
		if mErr := d.store.UpdateModelMirror(ctx, run.SessionID, savedModel, run.ThinkingLevel); mErr != nil {
			d.recordPersistError(ctx, "supervisor", "UpdateModelMirror", run.SessionID, mErr, map[string]any{"model": savedModel})
		}
		run.Model = savedModel
	}

	// Build live tool candidates for fingerprint check when live tasks or pending mode switch exist.
	var candidates []ToolCandidate
	var candidateClosers []toolCandidateCloser
	var candidateBuildErrs []error
	closeCandidates := func() bool {
		return d.closeToolCandidates(ctx, run.SessionID, "supervisor recovery", &candidateClosers) == nil
	}
	defer closeCandidates()

	activePol, pendingPol, err := decodeRunPolicies(run)
	if err != nil {
		if terminalBgOnly {
			d.store.RecordEvent(ctx, "supervisor", "background_recovery_blocked", run.SessionID, "invalid_policy_snapshot", err.Error(), nil)
			return
		}
		d.needsAttention(ctx, run.SessionID, "invalid_policy_snapshot", err.Error())
		return
	}
	interruptedPolicy, ipErr := d.effectiveInterruptedPolicy(run.InterruptedPolicy)
	if ipErr != nil {
		if terminalBgOnly {
			d.store.RecordEvent(ctx, "supervisor", "background_recovery_blocked", run.SessionID, "invalid_interrupted_policy", ipErr.Error(), nil)
			return
		}
		d.needsAttention(ctx, run.SessionID, "invalid_interrupted_policy", ipErr.Error())
		return
	}
	hasLiveTasks := len(raw.LiveTasks) > 0
	hasPendingChildIntents := len(childConversationsNeedingFingerprint(raw)) > 0
	hasPendingMode := hasPendingPolicySwitch(run)
	requireFPCheck := false
	if (hasLiveTasks || hasPendingChildIntents || hasPendingMode) && !run.EphemeralMCPBound && raw.Exists && !raw.Uninitialized {
		requireFPCheck = true
		activeCand, activeCloser, err := d.buildToolCandidate(ctx, "active", sessionOpenParamsForRun(run, raw, run.ActiveExecMode, activePol, nil), raw)
		if err == nil {
			candidates = append(candidates, activeCand)
			if activeCloser != nil {
				candidateClosers = append(candidateClosers, toolCandidateCloser{name: "active", close: activeCloser})
			}
		} else {
			candidateBuildErrs = append(candidateBuildErrs, fmt.Errorf("active candidate: %w", err))
		}
		if hasPendingMode {
			pendingCand, pendingCloser, err := d.buildToolCandidate(ctx, "pending", sessionOpenParamsForRun(run, raw, run.PendingExecMode, pendingPol, nil), raw)
			if err == nil {
				candidates = append(candidates, pendingCand)
				if pendingCloser != nil {
					candidateClosers = append(candidateClosers, toolCandidateCloser{name: "pending", close: pendingCloser})
				}
			} else {
				candidateBuildErrs = append(candidateBuildErrs, fmt.Errorf("pending candidate: %w", err))
			}
		}
	}

	verdict := CheckRecoverySafety(ctx, SafetyCheckInput{
		SessionDB:                run.SessionDB,
		JournalDir:               run.JournalDir,
		Raw:                      raw,
		AcknowledgedIntents:      run.AcknowledgedIntentSet(),
		EphemeralMCPBound:        run.EphemeralMCPBound,
		PendingRetry:             run.State == RunStateBackoff,
		LiveToolsCandidates:      candidates,
		CheckLatestWhenIdle:      hasPendingMode,
		RequireFingerprintCheck:  requireFPCheck,
		CandidateBuildErrors:     candidateBuildErrs,
		InterruptedPolicy:        interruptedPolicy,
		ConversationSandboxModes: buildConversationSandboxModes(run, raw),
	})
	if !verdict.Safe {
		meta := map[string]any{
			"reason":          verdict.Reason,
			"blockingIntents": verdict.BlockingIntents,
		}
		if len(verdict.InterruptedTools) > 0 {
			meta["interruptedTools"] = verdict.InterruptedTools
		}
		if terminalBgOnly {
			d.store.RecordEvent(ctx, "supervisor", "background_recovery_blocked", run.SessionID, "blocked detached background recovery", verdict.Details, meta)
			return
		}
		if _, _, tErr := d.store.TransitionNeedsAttention(ctx, run.SessionID, verdict.Reason, verdict.Details, verdict.InterruptedTools...); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionNeedsAttention", run.SessionID, tErr, map[string]any{"reason": verdict.Reason})
		}
		d.store.RecordEvent(ctx, "supervisor", "needs_attention", run.SessionID, "blocked recovery", verdict.Details, meta)
		return
	}

	// Release candidate resources before committing a policy handoff or opening.
	if !closeCandidates() {
		return
	}

	// Reconcile pending_* mode switch if present.
	if hasPendingMode {
		var modeErr error
		run, activePol, modeErr = d.reconcilePendingModeSwitch(ctx, "supervisor", run, verdict, activePol, pendingPol)
		if modeErr != nil {
			return
		}
	}
	if len(verdict.AutoContinuedTools) > 0 {
		if err := d.handleAutoContinuedTools(ctx, run.SessionID, "supervisor", interruptedPolicy, true, &run, nil, verdict.AutoContinuedTools); err != nil {
			return
		}
	}
	action := decideReconcileAction(reconcileDecisionInput{
		run: run, now: now, terminalBgOnly: terminalBgOnly, hasLiveRoot: hasLiveRoot,
		rootActive: rootActive, rootAborted: rootAborted, stateErr: stateErr,
		hasLiveTasks: hasLiveTasks, submissions: raw.Submissions,
	})
	switch action {
	case reconcileActionParkForACPClient:
		const reason = "acp_client_required"
		if run.State != RunStateParked || run.Reason != reason {
			if err := d.store.TransitionParked(ctx, run.SessionID, reason, time.Time{}); err != nil {
				d.recordPersistError(ctx, "supervisor", "TransitionParked", run.SessionID, err, nil)
			}
		}
		return

	case reconcileActionResumeDetachedBackground:
		// If this run is already terminal/idle, only take over detached background
		// tasks (without mutating the settled root run or event_queue).
		if !claimQueueSlot() {
			return
		}
		sess, openErr := d.factory.OpenSession(ctx, sessionOpenParamsForRun(run, raw, run.ActiveExecMode, activePol, owner))
		if openErr != nil {
			d.store.RecordEvent(ctx, "supervisor", "open_error", run.SessionID, "OpenSession for detached background recovery failed", openErr.Error(), nil)
			return
		}
		owner = nil // consumed by sess
		d.store.RecordEvent(ctx, "supervisor", "resume_background", run.SessionID, "resuming detached durable background tasks", "", map[string]any{"liveTasks": len(raw.LiveTasks)})
		backgroundOwnsSession = true
		d.handoffBackgroundSession(ctx, run.SessionID, checkedKey, sess, handoffQueueSlot())
		return

	case reconcileActionNoop, reconcileActionWaitBackoff:
		closeOwner()
		return
	case reconcileActionSkipUnadmittedQueueBackground:
		return
	case reconcileActionResumeLiveForeground, reconcileActionResumeLiveBackgroundOnly:
		if !claimQueueSlot() {
			return
		}
		sess, openErr := d.factory.OpenSession(ctx, sessionOpenParamsForRun(run, raw, run.ActiveExecMode, activePol, owner))
		if openErr != nil {
			d.store.RecordEvent(ctx, "supervisor", "open_error", run.SessionID, "OpenSession for Resume failed", openErr.Error(), nil)
			return
		}
		owner = nil // consumed by sess
		d.store.RecordEvent(ctx, "supervisor", "resume_start", run.SessionID, "resuming live durable tasks", "", map[string]any{"liveTasks": len(raw.LiveTasks)})
		if action == reconcileActionResumeLiveBackgroundOnly {
			d.classifySettledRun(ctx, run, raw)
			backgroundOwnsSession = true
			d.handoffBackgroundSession(ctx, run.SessionID, "", sess, handoffQueueSlot())
			return
		}
		// The live session now owns the DB. ACP attach should not wait for
		// model execution under the registry lock.
		unlockAttachment()
		key := run.ActiveAttemptKey
		var resumeErr error
		if run.Source == "acp" {
			key, resumeErr = d.driveACPTurn(ctx, sess, run.SessionID, key, run.EphemeralMCPBound)
			if resumeErr != nil && !errors.Is(resumeErr, sdk.ErrSessionParked) && ctx.Err() == nil {
				d.store.RecordEvent(ctx, "supervisor", "resume_error", run.SessionID, "ACP resume failed", resumeErr.Error(), nil)
			}
		} else {
			resumeErr = sess.Resume(ctx)
		}
		d.finishRecoveredTurn(ctx, sess, run, key, resumeErr)
		return
	case reconcileActionRetryBackoff:
		// Admit a due retry using the same OwnerHandle.
		if !claimQueueSlot() {
			return
		}
		if run.BaseTurnKey == "" {
			if tErr := d.store.TransitionTerminal(ctx, run.SessionID, RunStateFailed, "missing_base_turn_key", "cannot retry backoff without base_turn_key"); tErr != nil {
				d.recordPersistError(ctx, "supervisor", "TransitionTerminal", run.SessionID, tErr, map[string]any{"state": RunStateFailed, "reason": "missing_base_turn_key"})
			}
			return
		}
		nextAttemptKey := nextRetryAttemptKey(run)
		if mErr := d.store.MarkTurnActive(ctx, run.SessionID, run.BaseTurnKey, nextAttemptKey, run.EphemeralMCPBound); mErr != nil {
			d.recordPersistError(ctx, "supervisor", "MarkTurnActive", run.SessionID, mErr, map[string]any{"nextAttemptKey": nextAttemptKey})
		}
		sess, openErr := d.factory.OpenSession(ctx, sessionOpenParamsForRun(run, raw, run.ActiveExecMode, activePol, owner))
		if openErr != nil {
			d.store.RecordEvent(ctx, "supervisor", "open_error", run.SessionID, "OpenSession for RetryFailedTurn failed", openErr.Error(), nil)
			return
		}
		owner = nil // consumed by sess
		d.store.RecordEvent(ctx, "supervisor", "retry_start", run.SessionID, "retrying failed turn via RetryFailedTurn", "", map[string]any{
			"baseTurnKey":    run.BaseTurnKey,
			"nextAttemptKey": nextAttemptKey,
			"attemptCount":   run.AttemptCount,
		})
		unlockAttachment()
		retryErr := sess.RetryFailedTurn(ctx, run.BaseTurnKey, nextAttemptKey)
		d.finishRecoveredTurn(ctx, sess, run, nextAttemptKey, retryErr)
		return
	case reconcileActionClassifySettled:
		// No live work remains. Reconcile the persisted turn receipt.
		d.classifySettledRun(ctx, run, raw)
	}
}

func sessionOpenParamsForRun(run SupervisedRun, raw durable.RawInspection, mode string, pol *policy.EffectivePolicy, owner *durable.OwnerHandle) SessionOpenParams {
	params := SessionOpenParams{
		SessionID:           run.SessionID,
		SessionDB:           run.SessionDB,
		JournalDir:          run.JournalDir,
		CWD:                 run.CWD,
		Source:              run.Source,
		ExecMode:            mode,
		Model:               run.Model,
		Policy:              pol,
		AcknowledgedIntents: run.AcknowledgedIntentSet(),
		// Only fall back to hasSubagentDocument(raw) for legacy runs that lack
		// an explicit persisted EffectivePolicy snapshot; an explicit policy
		// snapshot (including AgentsEnabled=false) is authoritative.
		EnableSubagents: pol == nil && hasSubagentDocument(raw),
		Owner:           owner,
	}
	// Fingerprint candidates have neither ownership nor an approval bridge.
	if owner != nil {
		params.approvalMode = run.ApprovalMode
	}
	return params
}

func (d *Daemon) reconcilePendingModeSwitch(ctx context.Context, source string, run SupervisedRun, verdict SafetyCheckResult, activePol, pendingPol *policy.EffectivePolicy) (SupervisedRun, *policy.EffectivePolicy, error) {
	if verdict.MatchedCandidate == "pending" {
		if err := d.store.CommitModeSwitchPending(ctx, run.SessionID); err != nil {
			d.recordPersistError(ctx, source, "CommitModeSwitchPending", run.SessionID, err, map[string]any{"pendingMode": run.PendingExecMode})
			return run, activePol, fmt.Errorf("reconcile pending policy switch: %w", err)
		}
		if run.PendingExecMode != "" {
			run.ActiveExecMode = run.PendingExecMode
			run.ActiveSandboxPolicyJSON = run.PendingSandboxPolicyJSON
		}
		if run.PendingPolicyJSON != "" {
			run.ActivePolicyJSON = run.PendingPolicyJSON
			run.PolicySnapshotVersion = policy.PolicySnapshotVersion
		}
		activePol = pendingPol
	} else {
		if err := d.store.RollbackModeSwitchPending(ctx, run.SessionID); err != nil {
			d.recordPersistError(ctx, source, "RollbackModeSwitchPending", run.SessionID, err, map[string]any{"pendingMode": run.PendingExecMode})
			return run, activePol, fmt.Errorf("rollback pending policy switch: %w", err)
		}
	}
	run.PendingExecMode = ""
	run.PendingSandboxPolicyJSON = ""
	run.PendingPolicyJSON = ""

	return run, activePol, nil
}

type reconcileAction uint8

const (
	reconcileActionNoop reconcileAction = iota
	reconcileActionParkForACPClient
	reconcileActionResumeDetachedBackground
	reconcileActionWaitBackoff
	reconcileActionSkipUnadmittedQueueBackground
	reconcileActionResumeLiveBackgroundOnly
	reconcileActionResumeLiveForeground
	reconcileActionRetryBackoff
	reconcileActionClassifySettled
)

type reconcileDecisionInput struct {
	run            SupervisedRun
	now            time.Time
	terminalBgOnly bool // Captured before resolving any pending policy switch.
	hasLiveRoot    bool
	hasLiveTasks   bool
	rootActive     durable.TaskID
	rootAborted    bool
	stateErr       error
	submissions    []durable.TurnSubmission
}

func decideReconcileAction(in reconcileDecisionInput) reconcileAction {
	run := in.run
	// A crash after settling the original ACP receipt can leave an accepted
	// follow-up in the inbox before its generation is admitted.
	queuedACP := run.Source == "acp" && !in.terminalBgOnly && run.State != RunStateBackoff &&
		in.rootActive == 0 && in.stateErr == nil && slices.ContainsFunc(in.submissions, func(sub durable.TurnSubmission) bool {
		return sub.ConversationID == durable.RootConversationID && sub.Kind == durable.SubmissionKindInput && sub.Status == durable.SubmissionQueued
	}) && slices.ContainsFunc(in.submissions, func(sub durable.TurnSubmission) bool {
		return sub.IsPrimary && sub.ConversationID == durable.RootConversationID && sub.TurnKey == run.ActiveAttemptKey && sub.Status == durable.SubmissionCompleted
	})

	// An interrupted interactive turn (approval mode "external" or "ask") must
	// be driven by an attached ACP client. Leave the kernel checkpoint available
	// for explicit resume so unattended background replay never fails closed on
	// missing approval bridge.
	effectiveApproval := strings.ToLower(strings.TrimSpace(run.ApprovalMode))
	if effectiveApproval == "" {
		effectiveApproval = approvalModeAuto
	}
	if (in.hasLiveRoot || queuedACP) && isSupervisedRunLive(run.State) && effectiveApproval != approvalModeAuto && !in.rootAborted {
		return reconcileActionParkForACPClient
	}
	if !isSupervisedRunLive(run.State) {
		if in.hasLiveTasks && !in.hasLiveRoot && in.stateErr == nil {
			return reconcileActionResumeDetachedBackground
		}
		return reconcileActionNoop
	}
	if run.State == RunStateBackoff && run.NextRetryAt != "" {
		if retryAt, parseErr := time.Parse(time.RFC3339Nano, run.NextRetryAt); parseErr == nil && in.now.Before(retryAt) {
			return reconcileActionWaitBackoff
		}
	}

	// Independent background work cannot supply the outcome of the root turn.
	// A due retry still needs foreground admission when only background tasks live.
	backgroundOnly := in.hasLiveTasks && !in.hasLiveRoot && !queuedACP && in.stateErr == nil
	if backgroundOnly && run.Source == "queue" && run.State == RunStateActive &&
		!slices.ContainsFunc(in.submissions, func(sub durable.TurnSubmission) bool {
			return sub.IsPrimary && sub.ConversationID == durable.RootConversationID && sub.TurnKey == run.ActiveAttemptKey
		}) {
		return reconcileActionSkipUnadmittedQueueBackground
	}
	if backgroundOnly && run.State != RunStateBackoff {
		return reconcileActionResumeLiveBackgroundOnly
	}
	if queuedACP || (in.hasLiveTasks && !backgroundOnly) {
		return reconcileActionResumeLiveForeground
	}
	if run.State == RunStateBackoff {
		return reconcileActionRetryBackoff
	}
	return reconcileActionClassifySettled
}

func nextRetryAttemptKey(run SupervisedRun) string {
	switch {
	case run.IncidentSeq > 0 && run.AttemptCount == 0:
		return fmt.Sprintf("%s:approve:%d", run.BaseTurnKey, run.IncidentSeq)
	case run.IncidentSeq > 0:
		return fmt.Sprintf("%s:inc:%d:retry:%d", run.BaseTurnKey, run.IncidentSeq, run.AttemptCount)
	default:
		return fmt.Sprintf("%s:retry:%d", run.BaseTurnKey, max(1, run.AttemptCount))
	}
}

type toolCandidateCloser struct {
	name  string
	close func() error
}

// closeToolCandidates consumes the closers before invoking them so deferred
// cleanup and the explicit handoff use the same one-shot path.
func (d *Daemon) closeToolCandidates(ctx context.Context, sessionID, phase string, closers *[]toolCandidateCloser) error {
	pending := *closers
	*closers = nil
	var closeErr error
	for _, candidate := range pending {
		if err := candidate.close(); err != nil {
			closeErr = errors.Join(closeErr, fmt.Errorf("%s candidate: %w", candidate.name, err))
		}
	}
	if closeErr != nil {
		d.recordPersistError(ctx, "supervisor", "CloseToolCandidates", sessionID, closeErr, map[string]any{"phase": phase})
	}
	return closeErr
}

func (d *Daemon) buildToolCandidate(ctx context.Context, name string, params SessionOpenParams, raw durable.RawInspection) (ToolCandidate, func() error, error) {
	childIDs := childConversationsNeedingFingerprint(raw)
	if builder, ok := d.factory.(ToolCandidateFactory); ok {
		return builder.BuildToolCandidate(ctx, name, params, childIDs, raw)
	}
	tools, closer, err := d.factory.BuildToolCatalog(ctx, params)
	if err != nil {
		return ToolCandidate{}, nil, err
	}
	return ToolCandidate{Name: name, Tools: tools}, closer, nil
}

func hasSubagentDocument(raw durable.RawInspection) bool {
	doc, ok := raw.Document("dura.subagents")
	return ok && len(doc.Value) > 0
}

func decodeRunPolicy(raw, storedMode string, fallback *policy.EffectivePolicy) (*policy.EffectivePolicy, error) {
	var mode policy.SandboxMode
	if strings.TrimSpace(storedMode) != "" {
		var err error
		mode, err = policy.DecodeStoredMode(storedMode)
		if err != nil {
			return nil, err
		}
	}

	var p policy.EffectivePolicy
	if strings.TrimSpace(raw) != "" {
		var err error
		p, err = policy.UnmarshalSnapshot(raw)
		if err != nil {
			return nil, err
		}
	} else if fallback != nil && mode != "" {
		p = *fallback
	} else {
		return nil, nil
	}
	if mode != "" {
		p.SandboxMode = mode
	}
	return &p, nil
}

func decodeRunPolicies(run SupervisedRun) (activePol, pendingPol *policy.EffectivePolicy, err error) {
	activePol, err = decodeRunPolicy(run.ActivePolicyJSON, run.ActiveExecMode, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid active policy: %w", err)
	}
	pendingPol, err = decodeRunPolicy(run.PendingPolicyJSON, run.PendingExecMode, activePol)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid pending policy: %w", err)
	}
	return activePol, pendingPol, nil
}

func (d *Daemon) classifySettledRun(ctx context.Context, run SupervisedRun, raw durable.RawInspection) {
	if failure := durablesession.ReadRunFailureFromRaw(raw); failure != nil {
		d.needsAttention(ctx, run.SessionID, failure.Code, failure.Error())
		return
	}
	transition := func(state, reason, lastErr string) {
		if tErr := d.store.TransitionTerminal(ctx, run.SessionID, state, reason, lastErr); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionTerminal", run.SessionID, tErr, map[string]any{"state": state, "reason": reason})
		}
	}

	active, aborted, err := durablesession.ReadGenerationStateFromRaw(raw)
	if err != nil {
		transition(RunStateFailed, "corrupt_state", err.Error())
		return
	}

	var attempt, base, latest *durable.TurnSubmission
	var submittedGenerations int
	for i := range raw.Submissions {
		sub := &raw.Submissions[i]
		if !sub.IsPrimary || sub.ConversationID != durable.RootConversationID {
			continue
		}
		if sub.GenerationID != 0 {
			if sub.GenerationID == active || !sub.Status.Terminal() {
				transition(RunStateFailed, "corrupt_state", fmt.Sprintf("generation %d has unsettled state without live work", sub.GenerationID))
				return
			}
			submittedGenerations++
		}
		if sub.TurnKey == run.ActiveAttemptKey {
			attempt = sub
		}
		if sub.TurnKey == run.BaseTurnKey {
			base = sub
		}
		if latest == nil || sub.GenerationID > latest.GenerationID {
			latest = sub
		}
	}

	// Generation admission writes a submission in the same transaction, even
	// when the caller supplies no external turn key.
	var rootGenerations int
	var latestGeneration durable.TaskID
	for _, task := range raw.Tasks {
		if task.Kind == "dura.conversation.generate" && task.ConversationID == durable.RootConversationID {
			rootGenerations++
			latestGeneration = max(latestGeneration, task.ID)
		}
	}
	if rootGenerations > submittedGenerations || (latestGeneration != 0 && (latest == nil || latestGeneration > latest.GenerationID)) {
		transition(RunStateFailed, "corrupt_state", fmt.Sprintf("root generation without a matching submission (latest generation %d)", latestGeneration))
		return
	}

	rec := attempt
	if rec == nil {
		rec = base
	}
	if rec == nil && run.ActiveAttemptKey == "" && run.BaseTurnKey == "" {
		rec = latest
	}
	if rec != nil {
		switch rec.Status {
		case durable.SubmissionCompleted:
			transition(RunStateCompleted, "", "")
			d.store.RecordEvent(ctx, "supervisor", "settled_completed", run.SessionID, "classified settled turn as completed", "", nil)
			return
		case durable.SubmissionCanceled:
			transition(RunStateCanceled, "canceled", rec.Error)
			d.store.RecordEvent(ctx, "supervisor", "settled_canceled", run.SessionID, "classified settled turn as canceled", rec.Error, nil)
			return
		case durable.SubmissionFailed:
			if rec.Error != "" {
				class := ClassifyError(errors.New(rec.Error))
				if class == ErrClassPermanent {
					d.handleTurnResult(ctx, run.SessionID, run.ActiveAttemptKey, errors.New(rec.Error))
					return
				}
			}
			transition(RunStateFailed, "turn_failed", rec.Error)
			d.store.RecordEvent(ctx, "supervisor", "settled_failed", run.SessionID, "classified settled turn as failed", rec.Error, nil)
			return
		}
	}

	if aborted {
		transition(RunStateCanceled, "canceled", "")
		return
	}
	// If source == "queue" and no turn was submitted yet, keep active so scheduler State ② submits it.
	if run.Source == "queue" {
		return
	}
	transition(RunStateIdle, "", "")
}

// reconcilePendingPolicyForOpen reconciles any unreconciled pending_* policy
// switch on a run being opened from disk (for example after a crash between
// BeginModeSwitchPendingWithPolicy and CommitModeSwitchPending on an idle
// session), sharing the exact same fingerprint triage contract as the supervisor.
func (d *Daemon) effectiveInterruptedPolicy(overrides ...InterruptedRecoveryPolicy) (InterruptedRecoveryPolicy, error) {
	for _, raw := range overrides {
		if strings.TrimSpace(string(raw)) == "" {
			continue
		}
		return ParseInterruptedRecoveryPolicy(string(raw))
	}
	if d != nil && strings.TrimSpace(string(d.cfg.InterruptedPolicy)) != "" {
		return ParseInterruptedRecoveryPolicy(string(d.cfg.InterruptedPolicy))
	}
	return InterruptedPolicyFailClosed, nil
}

func (d *Daemon) handleAutoContinuedTools(
	ctx context.Context,
	sessionID, source string,
	effectivePolicy InterruptedRecoveryPolicy,
	persistAck bool,
	run *SupervisedRun,
	ackSet map[string]bool,
	tools []InterruptedToolSummary,
) error {
	if len(tools) == 0 {
		return nil
	}
	intentIDs := make([]string, 0, len(tools))
	descs := make([]string, 0, len(tools))
	for _, t := range tools {
		if t.IntentID != "" {
			intentIDs = append(intentIDs, t.IntentID)
		}
		descs = append(descs, fmt.Sprintf("%s (%s:%s)", t.IntentID, t.ToolName, t.AutoContinueKind))
	}
	if len(intentIDs) > 0 {
		if persistAck {
			updatedJSON, err := d.store.AcknowledgeIntents(ctx, sessionID, intentIDs)
			if err != nil {
				d.recordPersistError(ctx, source, "AcknowledgeIntents", sessionID, err, map[string]any{"intents": intentIDs})
				return err
			}
			if run != nil {
				run.AcknowledgedIntentsJSON = updatedJSON
			}
		} else if run != nil {
			merged := run.AcknowledgedIntentSet()
			for _, id := range intentIDs {
				merged[id] = true
			}
			sorted := make([]string, 0, len(merged))
			for id := range merged {
				sorted = append(sorted, id)
			}
			slices.Sort(sorted)
			rawJSON, err := json.Marshal(sorted)
			if err != nil {
				d.recordPersistError(ctx, source, "MarshalAcknowledgedIntents", sessionID, err, map[string]any{"intents": intentIDs})
				return err
			}
			run.AcknowledgedIntentsJSON = string(rawJSON)
		}
		if ackSet != nil {
			for _, id := range intentIDs {
				ackSet[id] = true
			}
		}
	}
	d.store.RecordEvent(ctx, "supervisor", "replay_unsafe_auto_continued", sessionID,
		fmt.Sprintf("auto-continued %d interrupted ReplayUnsafe tool(s): %s", len(tools), strings.Join(descs, ", ")),
		"",
		map[string]any{
			"source":            source,
			"interruptedPolicy": string(effectivePolicy),
			"count":             len(tools),
			"tools":             tools,
		},
	)
	return nil
}

// verifyReadOnlyBashAutoContinue proves via tool fingerprint verification that
// the on-disk intent(s) matched by read_only_bash were pinned against the
// active read-only tool catalog rather than a mismatched write-mode catalog.
func (d *Daemon) verifyReadOnlyBashAutoContinue(
	ctx context.Context,
	run SupervisedRun,
	raw durable.RawInspection,
	activePol *policy.EffectivePolicy,
	cwd, journalDir, model string,
	ackIntents map[string]bool,
	interruptedPolicy InterruptedRecoveryPolicy,
	verdict SafetyCheckResult,
) (SafetyCheckResult, error) {
	if !verdict.Safe || !hasReadOnlyBashAutoContinue(verdict.AutoContinuedTools) {
		return verdict, nil
	}
	var candidates []ToolCandidate
	var candidateClosers []toolCandidateCloser
	var candidateBuildErrs []error

	activeCand, activeCloser, err := d.buildToolCandidate(ctx, "active", SessionOpenParams{
		SessionID:           run.SessionID,
		SessionDB:           run.SessionDB,
		JournalDir:          journalDir,
		CWD:                 cwd,
		Source:              run.Source,
		ExecMode:            run.ActiveExecMode,
		Model:               model,
		Policy:              activePol,
		AcknowledgedIntents: ackIntents,
		EnableSubagents:     activePol == nil && hasSubagentDocument(raw),
	}, raw)
	if err == nil {
		candidates = append(candidates, activeCand)
		if activeCloser != nil {
			candidateClosers = append(candidateClosers, toolCandidateCloser{name: "active", close: activeCloser})
		}
	} else {
		candidateBuildErrs = append(candidateBuildErrs, fmt.Errorf("active candidate: %w", err))
	}

	rechecked := CheckRecoverySafety(ctx, SafetyCheckInput{
		SessionDB:                run.SessionDB,
		JournalDir:               journalDir,
		Raw:                      raw,
		AcknowledgedIntents:      ackIntents,
		EphemeralMCPBound:        run.EphemeralMCPBound,
		PendingRetry:             run.State == RunStateBackoff,
		LiveToolsCandidates:      candidates,
		CheckLatestWhenIdle:      true,
		RequireFingerprintCheck:  true,
		CandidateBuildErrors:     candidateBuildErrs,
		InterruptedPolicy:        interruptedPolicy,
		ConversationSandboxModes: buildConversationSandboxModes(run, raw),
	})
	closeErr := d.closeToolCandidates(ctx, run.SessionID, "read_only_bash verify", &candidateClosers)
	return rechecked, closeErr
}

func (d *Daemon) reconcilePendingPolicyForOpen(
	ctx context.Context,
	run SupervisedRun,
	raw durable.RawInspection,
	cwd, journalDir, model string,
) (SupervisedRun, *policy.EffectivePolicy, SafetyCheckResult, error) {
	activePol, pendingPol, err := decodeRunPolicies(run)
	if err != nil {
		return run, nil, SafetyCheckResult{}, err
	}
	interruptedPolicy, err := d.effectiveInterruptedPolicy(run.InterruptedPolicy)
	if err != nil {
		return run, nil, SafetyCheckResult{}, err
	}
	var candidates []ToolCandidate
	var candidateClosers []toolCandidateCloser
	var candidateBuildErrs []error

	requireFPCheck := !run.EphemeralMCPBound && raw.Exists && !raw.Uninitialized
	if requireFPCheck {
		activeCand, activeCloser, err := d.buildToolCandidate(ctx, "active", SessionOpenParams{
			SessionID:           run.SessionID,
			SessionDB:           run.SessionDB,
			JournalDir:          journalDir,
			CWD:                 cwd,
			Source:              run.Source,
			ExecMode:            run.ActiveExecMode,
			Model:               model,
			Policy:              activePol,
			AcknowledgedIntents: run.AcknowledgedIntentSet(),
			EnableSubagents:     activePol == nil && hasSubagentDocument(raw),
		}, raw)
		if err == nil {
			candidates = append(candidates, activeCand)
			if activeCloser != nil {
				candidateClosers = append(candidateClosers, toolCandidateCloser{name: "active", close: activeCloser})
			}
		} else {
			candidateBuildErrs = append(candidateBuildErrs, fmt.Errorf("active candidate: %w", err))
		}
		pendingCand, pendingCloser, err := d.buildToolCandidate(ctx, "pending", SessionOpenParams{
			SessionID:           run.SessionID,
			SessionDB:           run.SessionDB,
			JournalDir:          journalDir,
			CWD:                 cwd,
			Source:              run.Source,
			ExecMode:            run.PendingExecMode,
			Model:               model,
			Policy:              pendingPol,
			AcknowledgedIntents: run.AcknowledgedIntentSet(),
			EnableSubagents:     pendingPol == nil && hasSubagentDocument(raw),
		}, raw)
		if err == nil {
			candidates = append(candidates, pendingCand)
			if pendingCloser != nil {
				candidateClosers = append(candidateClosers, toolCandidateCloser{name: "pending", close: pendingCloser})
			}
		} else {
			candidateBuildErrs = append(candidateBuildErrs, fmt.Errorf("pending candidate: %w", err))
		}
	}

	verdict := CheckRecoverySafety(ctx, SafetyCheckInput{
		SessionDB:                run.SessionDB,
		JournalDir:               journalDir,
		Raw:                      raw,
		AcknowledgedIntents:      run.AcknowledgedIntentSet(),
		EphemeralMCPBound:        run.EphemeralMCPBound,
		PendingRetry:             run.State == RunStateBackoff,
		LiveToolsCandidates:      candidates,
		CheckLatestWhenIdle:      true,
		RequireFingerprintCheck:  requireFPCheck,
		CandidateBuildErrors:     candidateBuildErrs,
		InterruptedPolicy:        interruptedPolicy,
		ConversationSandboxModes: buildConversationSandboxModes(run, raw),
	})
	closeErr := d.closeToolCandidates(ctx, run.SessionID, "session load", &candidateClosers)
	if !verdict.Safe || closeErr != nil {
		return run, activePol, verdict, closeErr
	}

	run, activePol, err = d.reconcilePendingModeSwitch(ctx, "acp", run, verdict, activePol, pendingPol)
	if err == nil && len(verdict.AutoContinuedTools) > 0 {
		err = d.handleAutoContinuedTools(ctx, run.SessionID, "acp", interruptedPolicy, true, &run, nil, verdict.AutoContinuedTools)
	}
	return run, activePol, verdict, err
}

// ApproveRequest carries parameters for `durad approve`.
type ApproveRequest struct {
	SessionDB           string   `json:"sessionDb"`
	Action              string   `json:"action"` // "ack-interrupted" | "unfreeze" | "retry"
	Intents             []string `json:"intents,omitempty"`
	ExpectedIncidentSeq int      `json:"expectedIncidentSeq,omitempty"`
}

// Approve handles human approval actions (`ack-interrupted`, `unfreeze`, `retry`).
func (d *Daemon) Approve(ctx context.Context, req ApproveRequest) (SupervisedRun, error) {
	action := strings.ToLower(strings.TrimSpace(req.Action))
	switch action {
	case "ack-interrupted", "unfreeze", "retry":
	default:
		return SupervisedRun{}, fmt.Errorf("unknown approve action %q (use ack-interrupted, unfreeze, or retry)", req.Action)
	}
	run, ok, err := d.store.GetSupervisedRunByDB(ctx, req.SessionDB)
	if err != nil {
		return SupervisedRun{}, err
	}
	if !ok {
		return SupervisedRun{}, fmt.Errorf("supervised run not found for %q", req.SessionDB)
	}
	sessionLock := d.registry.sessionLock(run.SessionID)
	sessionLock.Lock()
	defer sessionLock.Unlock()
	if d.registry.HasOpenSession(run.SessionID) {
		return SupervisedRun{}, errors.New("close the ACP session before approving supervisor recovery")
	}
	if run.State != RunStateNeedsAttention {
		return SupervisedRun{}, fmt.Errorf("supervised run %q is in state %q (approval requires %s)", run.SessionID, run.State, RunStateNeedsAttention)
	}
	if req.ExpectedIncidentSeq > 0 && run.IncidentSeq != req.ExpectedIncidentSeq {
		return SupervisedRun{}, fmt.Errorf("supervised run %q incident_seq mismatch: current=%d expected=%d", run.SessionID, run.IncidentSeq, req.ExpectedIncidentSeq)
	}

	intents := req.Intents
	var unfrozenDirs []string
	if action == "unfreeze" {
		if err := unfreezeRunJournals(ctx, run, &unfrozenDirs); err != nil {
			return SupervisedRun{}, err
		}
	}
	if action == "ack-interrupted" && len(intents) == 0 {
		interruptedPolicy, ipErr := d.effectiveInterruptedPolicy(run.InterruptedPolicy)
		if ipErr != nil {
			return SupervisedRun{}, ipErr
		}
		// Auto-collect currently blocking unsafe intents under OwnerHandle.
		if owner, lockErr := durable.AcquireOwnership(run.SessionDB); lockErr == nil {
			if raw, inspErr := owner.InspectRaw(ctx); inspErr == nil {
				verdict := CheckRecoverySafety(ctx, SafetyCheckInput{
					SessionDB:                run.SessionDB,
					JournalDir:               run.JournalDir,
					Raw:                      raw,
					AcknowledgedIntents:      run.AcknowledgedIntentSet(),
					InterruptedPolicy:        interruptedPolicy,
					ConversationSandboxModes: buildConversationSandboxModes(run, raw),
				})
				intents = verdict.BlockingIntents
			}
			_ = owner.Close()
		}
	}

	updated, err := d.store.ApproveRunForIncident(ctx, run.SessionID, action, intents, run.IncidentSeq)
	if err != nil {
		return SupervisedRun{}, err
	}
	meta := map[string]any{
		"action":      action,
		"intents":     intents,
		"incidentSeq": run.IncidentSeq,
	}
	if len(unfrozenDirs) > 0 {
		meta["unfrozenJournals"] = unfrozenDirs
	}
	d.store.RecordEvent(ctx, "supervisor", "approved", run.SessionID, "approved recovery action", "", meta)
	return updated, nil
}

func unfreezeRunJournals(_ context.Context, run SupervisedRun, unfrozenDirs *[]string) error {
	if jDir := strings.TrimSpace(run.JournalDir); jDir != "" {
		frozenPath := filepath.Join(jDir, "frozen")
		if err := os.Remove(frozenPath); err == nil {
			*unfrozenDirs = append(*unfrozenDirs, jDir)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove frozen marker %s: %w", frozenPath, err)
		}
	}
	return nil
}
