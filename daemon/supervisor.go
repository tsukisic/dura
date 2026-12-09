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
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/provider"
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

func (d *Daemon) retryDelay(attempt int) time.Duration {
	base := d.cfg.RetryBaseDelay
	if base <= 0 {
		base = 2 * time.Second
	}
	maxDelay := d.cfg.RetryMaxDelay
	if maxDelay <= 0 {
		maxDelay = 60 * time.Second
	}
	shift := max(0, attempt-1)
	if shift > 10 {
		shift = 10
	}
	delay := base * time.Duration(1<<shift)
	if delay > maxDelay {
		delay = maxDelay
	}
	return delay
}

func (d *Daemon) maxRetryAttempts() int {
	if d.cfg.MaxRetryAttempts <= 0 {
		return 5
	}
	return d.cfg.MaxRetryAttempts
}

func (d *Daemon) handleTurnResult(ctx context.Context, sessionID, attemptKey string, err error) {
	if err == nil {
		if tErr := d.store.TransitionTerminal(ctx, sessionID, RunStateCompleted, "", ""); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionTerminal", sessionID, tErr, map[string]any{"state": RunStateCompleted, "attemptKey": attemptKey})
		}
		d.store.RecordEvent(ctx, "supervisor", "turn_completed", sessionID, "turn completed", "", map[string]any{"attemptKey": attemptKey})
		return
	}

	run, ok, getErr := d.store.GetSupervisedRun(ctx, sessionID)
	if getErr != nil {
		d.recordPersistError(ctx, "supervisor", "GetSupervisedRun", sessionID, getErr, map[string]any{"attemptKey": attemptKey})
	}
	class := ClassifyError(err)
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
	case ErrClassTransient:
		nextAttempt := 1
		if ok {
			nextAttempt = run.AttemptCount + 1
		}
		if nextAttempt > d.maxRetryAttempts() {
			if _, _, tErr := d.store.TransitionNeedsAttention(ctx, sessionID, "retry_exhausted", err.Error()); tErr != nil {
				d.recordPersistError(ctx, "supervisor", "TransitionNeedsAttention", sessionID, tErr, map[string]any{"reason": "retry_exhausted", "attempts": nextAttempt})
			}
			d.store.RecordEvent(ctx, "supervisor", "needs_attention", sessionID, "retry attempts exhausted", err.Error(), map[string]any{"attempts": nextAttempt})
			return
		}
		nextAt := time.Now().UTC().Add(d.retryDelay(nextAttempt))
		if bErr := d.store.TransitionBackoff(ctx, sessionID, "transient_error", err.Error(), nextAttempt, nextAt); bErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionBackoff", sessionID, bErr, map[string]any{"attemptCount": nextAttempt})
		}
		d.store.RecordEvent(ctx, "supervisor", "turn_backoff", sessionID, "scheduled transient retry backoff", err.Error(), map[string]any{
			"attemptCount": nextAttempt,
			"nextRetryAt":  formatTS(nextAt),
		})
	default:
		if tErr := d.store.TransitionTerminal(ctx, sessionID, RunStateFailed, "turn_failed", err.Error()); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionTerminal", sessionID, tErr, map[string]any{"state": RunStateFailed, "attemptKey": attemptKey})
		}
		d.store.RecordEvent(ctx, "supervisor", "turn_failed", sessionID, "turn failed", err.Error(), map[string]any{"attemptKey": attemptKey})
	}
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
			d.ReconcileSupervisedRuns(ctx)
		}
	}
}

func hasPendingPolicySwitch(run SupervisedRun) bool {
	return strings.TrimSpace(run.PendingExecMode) != "" || strings.TrimSpace(run.PendingPolicyJSON) != ""
}

// ReconcileSupervisedRuns inspects all active and backoff runs in daemon.db
// (plus any idle/terminal runs with an unreconciled pending_* mode switch),
// performs single-lock crash safety triage, resumes live tasks, executes due
// RetryFailedTurn backoff attempts, and classifies terminal outcomes.
func (d *Daemon) ReconcileSupervisedRuns(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	runs, err := d.store.ListSupervisedRunsForReconcile(ctx)
	if err != nil {
		d.store.RecordEvent(ctx, "supervisor", "list_error", "", "failed to list supervised runs", err.Error(), nil)
		return
	}
	for _, run := range runs {
		if ctx.Err() != nil {
			return
		}
		d.reconcileOneRun(ctx, run)
	}
}

func (d *Daemon) reconcileOneRun(ctx context.Context, run SupervisedRun) {
	now := time.Now().UTC()
	if run.State == RunStateBackoff && run.NextRetryAt != "" && !hasPendingPolicySwitch(run) {
		if retryAt, err := time.Parse(time.RFC3339Nano, run.NextRetryAt); err == nil && now.Before(retryAt) {
			return
		}
	}

	if !d.claimBackgroundWorker(run.SessionID) {
		return
	}
	defer d.releaseBackgroundWorker(run.SessionID)

	// Re-read fresh row under worker claim.
	fresh, ok, err := d.store.GetSupervisedRun(ctx, run.SessionID)
	if err != nil {
		d.recordPersistError(ctx, "supervisor", "GetSupervisedRun", run.SessionID, err, nil)
		return
	}
	if !ok || (fresh.State != RunStateActive && fresh.State != RunStateBackoff && !hasPendingPolicySwitch(fresh)) {
		return
	}
	run = fresh

	// For fast pending-policy reconciliation on idle/terminal runs, serialize with
	// SessionRegistry.OpenSession via sessionLock so concurrent session/load never
	// hits a transient ErrOwnerLocked against in-process reconciliation.
	if run.State != RunStateActive && run.State != RunStateBackoff {
		idMu := d.registry.sessionLock(run.SessionID)
		idMu.Lock()
		defer idMu.Unlock()
		// Re-check row under sessionLock in case OpenSession just reconciled it.
		if latest, exists, gErr := d.store.GetSupervisedRun(ctx, run.SessionID); gErr == nil && exists {
			run = latest
			if !hasPendingPolicySwitch(run) {
				return
			}
		}
	}

	// If session is currently open in ACP SessionRegistry:
	// - active/idle/etc: currently managed in-process by ACP -> do not interfere.
	// - backoff (due): attempt in-process retry through registry if idle.
	if d.registry.HasOpenSession(run.SessionID) {
		if run.State == RunStateBackoff && run.BaseTurnKey != "" {
			if run.NextRetryAt != "" {
				if retryAt, parseErr := time.Parse(time.RFC3339Nano, run.NextRetryAt); parseErr == nil && now.Before(retryAt) {
					return
				}
			}
			nextAttemptKey := nextRetryAttemptKey(run)
			if mErr := d.store.MarkTurnActive(ctx, run.SessionID, run.BaseTurnKey, nextAttemptKey, run.EphemeralMCPBound); mErr != nil {
				d.recordPersistError(ctx, "supervisor", "MarkTurnActive", run.SessionID, mErr, map[string]any{"nextAttemptKey": nextAttemptKey})
			}
			handled, retryErr := d.registry.TryRunBackoffRetryOnOpenSession(ctx, run.SessionID, run.BaseTurnKey, nextAttemptKey)
			if handled {
				d.handleTurnResult(ctx, run.SessionID, nextAttemptKey, retryErr)
				return
			}
		}
		return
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
			_ = owner.Close()
			owner = nil
		}
	}
	defer closeOwner()

	raw, err := owner.InspectRaw(ctx)
	if err != nil {
		d.store.RecordEvent(ctx, "supervisor", "inspect_error", run.SessionID, "InspectRaw failed", err.Error(), nil)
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
	var candidateClosers []func() error
	var candidateBuildErrs []error
	defer func() {
		for _, fn := range candidateClosers {
			_ = fn()
		}
	}()

	activePol, pendingPol := decodeRunPolicies(run)
	hasLiveTasks := len(raw.LiveTasks) > 0
	hasPendingMode := hasPendingPolicySwitch(run)
	requireFPCheck := false
	if (hasLiveTasks || hasPendingMode) && !run.EphemeralMCPBound && raw.Exists && !raw.Uninitialized {
		requireFPCheck = true
		activeTools, activeCloser, err := d.factory.BuildToolCatalog(ctx, SessionOpenParams{
			SessionID:           run.SessionID,
			SessionDB:           run.SessionDB,
			JournalDir:          run.JournalDir,
			CWD:                 run.CWD,
			Source:              run.Source,
			ExecMode:            run.ActiveExecMode,
			SandboxImage:        run.ActiveSandboxImageRef,
			Model:               run.Model,
			Policy:              activePol,
			AcknowledgedIntents: run.AcknowledgedIntentSet(),
			// Only fall back to hasSubagentDocument(raw) for legacy runs that lack
			// an explicit persisted EffectivePolicy snapshot; an explicit policy
			// snapshot (including AgentsEnabled=false) is authoritative.
			EnableSubagents: activePol == nil && hasSubagentDocument(raw),
		})
		if err == nil {
			candidates = append(candidates, ToolCandidate{Name: "active", Tools: activeTools})
			if activeCloser != nil {
				candidateClosers = append(candidateClosers, activeCloser)
			}
		} else {
			candidateBuildErrs = append(candidateBuildErrs, fmt.Errorf("active candidate: %w", err))
		}
		if hasPendingMode {
			pendingTools, pendingCloser, err := d.factory.BuildToolCatalog(ctx, SessionOpenParams{
				SessionID:           run.SessionID,
				SessionDB:           run.SessionDB,
				JournalDir:          run.JournalDir,
				CWD:                 run.CWD,
				Source:              run.Source,
				ExecMode:            run.PendingExecMode,
				SandboxImage:        run.PendingSandboxImageRef,
				Model:               run.Model,
				Policy:              pendingPol,
				AcknowledgedIntents: run.AcknowledgedIntentSet(),
				EnableSubagents:     pendingPol == nil && hasSubagentDocument(raw),
			})
			if err == nil {
				candidates = append(candidates, ToolCandidate{Name: "pending", Tools: pendingTools})
				if pendingCloser != nil {
					candidateClosers = append(candidateClosers, pendingCloser)
				}
			} else {
				candidateBuildErrs = append(candidateBuildErrs, fmt.Errorf("pending candidate: %w", err))
			}
		}
	}

	verdict := CheckRecoverySafety(ctx, SafetyCheckInput{
		SessionDB:               run.SessionDB,
		JournalDir:              run.JournalDir,
		Raw:                     raw,
		AcknowledgedIntents:     run.AcknowledgedIntentSet(),
		EphemeralMCPBound:       run.EphemeralMCPBound,
		PendingRetry:            run.State == RunStateBackoff,
		LiveToolsCandidates:     candidates,
		CheckLatestWhenIdle:     hasPendingMode,
		RequireFingerprintCheck: requireFPCheck,
		CandidateBuildErrors:    candidateBuildErrs,
	})
	if !verdict.Safe {
		closeOwner()
		if _, _, tErr := d.store.TransitionNeedsAttention(ctx, run.SessionID, verdict.Reason, verdict.Details); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionNeedsAttention", run.SessionID, tErr, map[string]any{"reason": verdict.Reason})
		}
		d.store.RecordEvent(ctx, "supervisor", "needs_attention", run.SessionID, "blocked recovery", verdict.Details, map[string]any{
			"reason":          verdict.Reason,
			"blockingIntents": verdict.BlockingIntents,
		})
		return
	}

	// Reconcile pending_* mode switch if present.
	if hasPendingMode {
		if verdict.MatchedCandidate == "pending" {
			if cErr := d.store.CommitModeSwitchPending(ctx, run.SessionID); cErr != nil {
				d.recordPersistError(ctx, "supervisor", "CommitModeSwitchPending", run.SessionID, cErr, map[string]any{"pendingMode": run.PendingExecMode})
				return
			}
			if run.PendingExecMode != "" {
				run.ActiveExecMode = run.PendingExecMode
				run.ActiveSandboxPolicyJSON = run.PendingSandboxPolicyJSON
				run.ActiveSandboxImageRef = run.PendingSandboxImageRef
			}
			if run.PendingPolicyJSON != "" {
				run.ActivePolicyJSON = run.PendingPolicyJSON
				run.PolicySnapshotVersion = policy.PolicySnapshotVersion
			}
			activePol = pendingPol
		} else {
			if rErr := d.store.RollbackModeSwitchPending(ctx, run.SessionID); rErr != nil {
				d.recordPersistError(ctx, "supervisor", "RollbackModeSwitchPending", run.SessionID, rErr, map[string]any{"pendingMode": run.PendingExecMode})
				return
			}
		}
		run.PendingExecMode = ""
		run.PendingSandboxPolicyJSON = ""
		run.PendingSandboxImageRef = ""
		run.PendingPolicyJSON = ""
	}

	// Close candidate tool backends before opening the real session.
	for _, fn := range candidateClosers {
		_ = fn()
	}
	candidateClosers = nil

	// If this run was only inspected to reconcile a pending policy switch while
	// idle/terminal (or while backoff is not yet due), stop here without mutating
	// its lifecycle state.
	if run.State != RunStateActive && run.State != RunStateBackoff {
		closeOwner()
		return
	}
	if run.State == RunStateBackoff && run.NextRetryAt != "" {
		if retryAt, parseErr := time.Parse(time.RFC3339Nano, run.NextRetryAt); parseErr == nil && now.Before(retryAt) {
			closeOwner()
			return
		}
	}

	// Branch 1: Live tasks present -> hand SAME OwnerHandle to OpenWithOwner + Session.Resume.
	if hasLiveTasks {
		sess, openErr := d.factory.OpenSession(ctx, SessionOpenParams{
			SessionID:           run.SessionID,
			SessionDB:           run.SessionDB,
			JournalDir:          run.JournalDir,
			CWD:                 run.CWD,
			Source:              run.Source,
			ExecMode:            run.ActiveExecMode,
			SandboxImage:        run.ActiveSandboxImageRef,
			Model:               run.Model,
			Policy:              activePol,
			Owner:               owner,
			AcknowledgedIntents: run.AcknowledgedIntentSet(),
			EnableSubagents:     activePol == nil && hasSubagentDocument(raw),
		})
		if openErr != nil {
			d.store.RecordEvent(ctx, "supervisor", "open_error", run.SessionID, "OpenSession for Resume failed", openErr.Error(), nil)
			return
		}
		owner = nil // consumed by sess
		d.store.RecordEvent(ctx, "supervisor", "resume_start", run.SessionID, "resuming live durable tasks", "", map[string]any{"liveTasks": len(raw.LiveTasks)})
		resumeErr := sess.Resume(ctx)
		_ = sess.Close()
		d.handleTurnResult(ctx, run.SessionID, run.ActiveAttemptKey, resumeErr)
		return
	}

	// Branch 2: No live tasks + due retryable backoff -> hand SAME OwnerHandle to OpenWithOwner + RetryFailedTurn.
	if run.State == RunStateBackoff {
		if run.BaseTurnKey == "" {
			closeOwner()
			if tErr := d.store.TransitionTerminal(ctx, run.SessionID, RunStateFailed, "missing_base_turn_key", "cannot retry backoff without base_turn_key"); tErr != nil {
				d.recordPersistError(ctx, "supervisor", "TransitionTerminal", run.SessionID, tErr, map[string]any{"state": RunStateFailed, "reason": "missing_base_turn_key"})
			}
			return
		}
		nextAttemptKey := nextRetryAttemptKey(run)
		if mErr := d.store.MarkTurnActive(ctx, run.SessionID, run.BaseTurnKey, nextAttemptKey, run.EphemeralMCPBound); mErr != nil {
			d.recordPersistError(ctx, "supervisor", "MarkTurnActive", run.SessionID, mErr, map[string]any{"nextAttemptKey": nextAttemptKey})
		}
		sess, openErr := d.factory.OpenSession(ctx, SessionOpenParams{
			SessionID:           run.SessionID,
			SessionDB:           run.SessionDB,
			JournalDir:          run.JournalDir,
			CWD:                 run.CWD,
			Source:              run.Source,
			ExecMode:            run.ActiveExecMode,
			SandboxImage:        run.ActiveSandboxImageRef,
			Model:               run.Model,
			Policy:              activePol,
			Owner:               owner,
			AcknowledgedIntents: run.AcknowledgedIntentSet(),
			EnableSubagents:     activePol == nil && hasSubagentDocument(raw),
		})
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
		retryErr := sess.RetryFailedTurn(ctx, run.BaseTurnKey, nextAttemptKey)
		_ = sess.Close()
		d.handleTurnResult(ctx, run.SessionID, nextAttemptKey, retryErr)
		return
	}

	// Branch 3: No live tasks + non-backoff -> inspect latest persisted TurnOutcome
	// (NEVER misclassify failed/canceled as completed!).
	closeOwner()
	d.classifySettledRun(ctx, run, raw)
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

func hasSubagentDocument(raw durable.RawInspection) bool {
	doc, ok := raw.Document("dura.subagents")
	return ok && len(doc.Value) > 0
}

func applyStoredModeOverride(p policy.EffectivePolicy, storedMode string) (policy.EffectivePolicy, bool) {
	sm, sb, err := policy.DecodeStoredMode(storedMode)
	if err != nil {
		return p, false
	}
	p.Version = policy.PolicySnapshotVersion
	p.SandboxMode = sm
	// Preserve an explicit backend already persisted in the snapshot (e.g. a
	// legacy "sandbox" row whose snapshot recorded sandboxBackend="docker");
	// only fill from the legacy alias when the snapshot has no backend set.
	if p.SandboxBackend == "" {
		if sb != "" {
			p.SandboxBackend = sb
		} else {
			p.SandboxBackend = policy.BackendOS
		}
	}
	return p, true
}

func decodeRunPolicies(run SupervisedRun) (activePol, pendingPol *policy.EffectivePolicy) {
	if run.PolicySnapshotVersion <= 0 {
		return nil, nil
	}
	if strings.TrimSpace(run.ActivePolicyJSON) != "" {
		if p, err := policy.UnmarshalSnapshot(run.ActivePolicyJSON); err == nil {
			if strings.TrimSpace(run.ActiveExecMode) != "" {
				if sm, _, decErr := policy.DecodeStoredMode(run.ActiveExecMode); decErr == nil && (p.SandboxMode != sm || p.SandboxBackend == "") {
					if adjusted, ok := applyStoredModeOverride(p, run.ActiveExecMode); ok {
						p = adjusted
					}
				}
			}
			activePol = &p
		}
	}
	if strings.TrimSpace(run.PendingExecMode) != "" {
		if strings.TrimSpace(run.PendingPolicyJSON) != "" {
			if p, err := policy.UnmarshalSnapshot(run.PendingPolicyJSON); err == nil {
				if sm, _, decErr := policy.DecodeStoredMode(run.PendingExecMode); decErr == nil && (p.SandboxMode != sm || p.SandboxBackend == "") {
					if adjusted, ok := applyStoredModeOverride(p, run.PendingExecMode); ok {
						p = adjusted
					}
				}
				pendingPol = &p
			}
		} else if activePol != nil {
			if adjusted, ok := applyStoredModeOverride(*activePol, run.PendingExecMode); ok {
				pendingPol = &adjusted
			}
		}
	}
	return activePol, pendingPol
}

func (d *Daemon) classifySettledRun(ctx context.Context, run SupervisedRun, raw durable.RawInspection) {
	transition := func(state, reason, lastErr string) {
		if tErr := d.store.TransitionTerminal(ctx, run.SessionID, state, reason, lastErr); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionTerminal", run.SessionID, tErr, map[string]any{"state": state, "reason": reason})
		}
	}

	conv, err := durablesession.ParseRawConversation(raw)
	if err != nil {
		transition(RunStateFailed, "corrupt_state", err.Error())
		return
	}

	// Look up the persisted TurnRecord for ActiveAttemptKey, then BaseTurnKey, then latest GenerationID.
	var (
		rec   durablesession.TurnRecord
		found bool
	)
	if run.ActiveAttemptKey != "" {
		rec, found = conv.Turns[run.ActiveAttemptKey]
	}
	if !found && run.BaseTurnKey != "" {
		rec, found = conv.Turns[run.BaseTurnKey]
	}
	if !found && len(conv.Turns) > 0 {
		for _, cand := range conv.Turns {
			if !found || cand.GenerationID > rec.GenerationID {
				rec = cand
				found = true
			}
		}
	}

	if found {
		switch rec.Status {
		case "completed":
			transition(RunStateCompleted, "", "")
			d.store.RecordEvent(ctx, "supervisor", "settled_completed", run.SessionID, "classified settled turn as completed", "", nil)
			return
		case "canceled":
			transition(RunStateCanceled, "canceled", rec.Error)
			d.store.RecordEvent(ctx, "supervisor", "settled_canceled", run.SessionID, "classified settled turn as canceled", rec.Error, nil)
			return
		case "failed":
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

	// Fallback: inspect latest generation task status if TurnRecord was absent (legacy / unkeyed).
	var latestGen *durable.Task
	for i := range raw.Tasks {
		t := raw.Tasks[i]
		if t.Kind == "dura.conversation.generate" {
			if latestGen == nil || t.ID > latestGen.ID {
				tc := t
				latestGen = &tc
			}
		}
	}
	if latestGen != nil {
		switch latestGen.Status {
		case durable.Completed:
			transition(RunStateCompleted, "", "")
			return
		case durable.Canceled:
			transition(RunStateCanceled, "canceled", latestGen.Error)
			return
		case durable.Failed, durable.Faulted, durable.Orphaned:
			transition(RunStateFailed, string(latestGen.Status), latestGen.Error)
			return
		}
	}
	if conv.Aborted {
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
func (d *Daemon) reconcilePendingPolicyForOpen(
	ctx context.Context,
	run SupervisedRun,
	raw durable.RawInspection,
	cwd, journalDir, model string,
) (SupervisedRun, *policy.EffectivePolicy, SafetyCheckResult, error) {
	activePol, pendingPol := decodeRunPolicies(run)
	var candidates []ToolCandidate
	var candidateClosers []func() error
	var candidateBuildErrs []error
	defer func() {
		for _, fn := range candidateClosers {
			_ = fn()
		}
	}()

	requireFPCheck := !run.EphemeralMCPBound && raw.Exists && !raw.Uninitialized
	if requireFPCheck {
		activeTools, activeCloser, err := d.factory.BuildToolCatalog(ctx, SessionOpenParams{
			SessionID:           run.SessionID,
			SessionDB:           run.SessionDB,
			JournalDir:          journalDir,
			CWD:                 cwd,
			Source:              run.Source,
			ExecMode:            run.ActiveExecMode,
			SandboxImage:        run.ActiveSandboxImageRef,
			Model:               model,
			Policy:              activePol,
			AcknowledgedIntents: run.AcknowledgedIntentSet(),
			EnableSubagents:     activePol == nil && hasSubagentDocument(raw),
		})
		if err == nil {
			candidates = append(candidates, ToolCandidate{Name: "active", Tools: activeTools})
			if activeCloser != nil {
				candidateClosers = append(candidateClosers, activeCloser)
			}
		} else {
			candidateBuildErrs = append(candidateBuildErrs, fmt.Errorf("active candidate: %w", err))
		}
		pendingTools, pendingCloser, err := d.factory.BuildToolCatalog(ctx, SessionOpenParams{
			SessionID:           run.SessionID,
			SessionDB:           run.SessionDB,
			JournalDir:          journalDir,
			CWD:                 cwd,
			Source:              run.Source,
			ExecMode:            run.PendingExecMode,
			SandboxImage:        run.PendingSandboxImageRef,
			Model:               model,
			Policy:              pendingPol,
			AcknowledgedIntents: run.AcknowledgedIntentSet(),
			EnableSubagents:     pendingPol == nil && hasSubagentDocument(raw),
		})
		if err == nil {
			candidates = append(candidates, ToolCandidate{Name: "pending", Tools: pendingTools})
			if pendingCloser != nil {
				candidateClosers = append(candidateClosers, pendingCloser)
			}
		} else {
			candidateBuildErrs = append(candidateBuildErrs, fmt.Errorf("pending candidate: %w", err))
		}
	}

	verdict := CheckRecoverySafety(ctx, SafetyCheckInput{
		SessionDB:               run.SessionDB,
		JournalDir:              journalDir,
		Raw:                     raw,
		AcknowledgedIntents:     run.AcknowledgedIntentSet(),
		EphemeralMCPBound:       run.EphemeralMCPBound,
		PendingRetry:            run.State == RunStateBackoff,
		LiveToolsCandidates:     candidates,
		CheckLatestWhenIdle:     true,
		RequireFingerprintCheck: requireFPCheck,
		CandidateBuildErrors:    candidateBuildErrs,
	})
	if !verdict.Safe {
		return run, activePol, verdict, nil
	}

	if verdict.MatchedCandidate == "pending" {
		if err := d.store.CommitModeSwitchPending(ctx, run.SessionID); err != nil {
			d.recordPersistError(ctx, "acp", "CommitModeSwitchPending", run.SessionID, err, map[string]any{"pendingMode": run.PendingExecMode})
			return run, activePol, verdict, fmt.Errorf("reconcile pending policy switch: %w", err)
		}
		if run.PendingExecMode != "" {
			run.ActiveExecMode = run.PendingExecMode
			run.ActiveSandboxPolicyJSON = run.PendingSandboxPolicyJSON
			run.ActiveSandboxImageRef = run.PendingSandboxImageRef
		}
		if run.PendingPolicyJSON != "" {
			run.ActivePolicyJSON = run.PendingPolicyJSON
			run.PolicySnapshotVersion = policy.PolicySnapshotVersion
		}
		activePol = pendingPol
	} else {
		if err := d.store.RollbackModeSwitchPending(ctx, run.SessionID); err != nil {
			d.recordPersistError(ctx, "acp", "RollbackModeSwitchPending", run.SessionID, err, map[string]any{"pendingMode": run.PendingExecMode})
			return run, activePol, verdict, fmt.Errorf("rollback pending policy switch: %w", err)
		}
	}
	run.PendingExecMode = ""
	run.PendingSandboxPolicyJSON = ""
	run.PendingSandboxImageRef = ""
	run.PendingPolicyJSON = ""
	return run, activePol, verdict, nil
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
		// Auto-collect currently blocking unsafe intents under OwnerHandle.
		if owner, lockErr := durable.AcquireOwnership(run.SessionDB); lockErr == nil {
			if raw, inspErr := owner.InspectRaw(ctx); inspErr == nil {
				verdict := CheckRecoverySafety(ctx, SafetyCheckInput{
					SessionDB:           run.SessionDB,
					JournalDir:          run.JournalDir,
					Raw:                 raw,
					AcknowledgedIntents: run.AcknowledgedIntentSet(),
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

type journalInspectOwner interface {
	InspectRaw(ctx context.Context) (durable.RawInspection, error)
	Close() error
}

func unfreezeRunJournals(ctx context.Context, run SupervisedRun, unfrozenDirs *[]string) error {
	return unfreezeRunJournalsWithAcquire(ctx, run, unfrozenDirs, func(dbPath string) (journalInspectOwner, error) {
		return durable.AcquireOwnership(dbPath)
	})
}

func unfreezeRunJournalsWithAcquire(
	ctx context.Context,
	run SupervisedRun,
	unfrozenDirs *[]string,
	acquire func(string) (journalInspectOwner, error),
) (retErr error) {
	if jDir := strings.TrimSpace(run.JournalDir); jDir != "" {
		frozenPath := filepath.Join(jDir, "frozen")
		if err := os.Remove(frozenPath); err == nil {
			*unfrozenDirs = append(*unfrozenDirs, jDir)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove frozen marker %s: %w", frozenPath, err)
		}
	}
	// Also inspect subagent records in session_db so child_journal_frozen unfreezes
	// the actual frozen child journal directory checked by NewChildPreOpenGuard.
	if strings.TrimSpace(run.SessionDB) == "" {
		if run.Reason == "child_journal_frozen" {
			return fmt.Errorf("cannot unfreeze child journal for %q: session_db is empty", run.SessionID)
		}
		return nil
	}
	owner, lockErr := acquire(run.SessionDB)
	if lockErr != nil {
		if run.Reason == "child_journal_frozen" {
			return fmt.Errorf("acquire session ownership to unfreeze child journal: %w", lockErr)
		}
		return nil
	}
	defer func() {
		if closeErr := owner.Close(); closeErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("release session ownership after unfreezing journals for %q: %w", run.SessionID, closeErr))
		}
	}()

	raw, inspErr := owner.InspectRaw(ctx)
	if inspErr != nil {
		if run.Reason == "child_journal_frozen" {
			return fmt.Errorf("inspect session db to unfreeze child journal: %w", inspErr)
		}
		return nil
	}
	subDoc, ok := raw.Document(orchestrate.SubagentsDocument.Key)
	if !ok || len(subDoc.Value) == 0 {
		if run.Reason == "child_journal_frozen" {
			return fmt.Errorf("cannot locate frozen child journal for %q: subagents document missing", run.SessionID)
		}
		return nil
	}
	var tree orchestrate.SubagentTreeState
	if err := json.Unmarshal(subDoc.Value, &tree); err != nil {
		if run.Reason == "child_journal_frozen" {
			return fmt.Errorf("decode subagents document to unfreeze child journal: %w", err)
		}
		return nil
	}
	ids := make([]string, 0, len(tree.Agents))
	for id := range tree.Agents {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		rec := tree.Agents[id]
		if rec.Mode == "readonly" || rec.Mode == "explorer" {
			continue
		}
		childJDir := strings.TrimSpace(rec.JournalDir)
		if childJDir == "" {
			continue
		}
		frozenPath := filepath.Join(childJDir, "frozen")
		if err := os.Remove(frozenPath); err == nil {
			*unfrozenDirs = append(*unfrozenDirs, childJDir)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove child frozen marker %s: %w", frozenPath, err)
		}
	}
	return nil
}
