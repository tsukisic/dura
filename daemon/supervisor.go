package daemon

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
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
		if _, _, tErr := d.store.TransitionNeedsAttentionWithOutbox(
			ctx, sessionID, "supervisor", "auth_or_config_error",
			fmt.Sprintf("Session %s failed with auth/config error", sessionID),
			err.Error(), "",
			map[string]any{"sessionId": sessionID, "attemptKey": attemptKey, "reason": "auth_or_config_error"},
			err.Error(),
		); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionNeedsAttentionWithOutbox", sessionID, tErr, map[string]any{"reason": "auth_or_config_error", "attemptKey": attemptKey})
		}
		d.store.RecordEvent(ctx, "supervisor", "needs_attention", sessionID, "permanent auth/config error", err.Error(), map[string]any{"reason": "auth_or_config_error"})
		if fErr := d.FlushOutbox(ctx); fErr != nil {
			d.recordPersistError(ctx, "supervisor", "FlushOutbox", sessionID, fErr, map[string]any{"reason": "auth_or_config_error"})
		}
	case ErrClassTransient:
		nextAttempt := 1
		if ok {
			nextAttempt = run.AttemptCount + 1
		}
		if nextAttempt > d.maxRetryAttempts() {
			if _, _, tErr := d.store.TransitionNeedsAttentionWithOutbox(
				ctx, sessionID, "supervisor", "retry_exhausted",
				fmt.Sprintf("Session %s exhausted transient retries", sessionID),
				err.Error(), "",
				map[string]any{"sessionId": sessionID, "attemptKey": attemptKey, "attempts": nextAttempt},
				err.Error(),
			); tErr != nil {
				d.recordPersistError(ctx, "supervisor", "TransitionNeedsAttentionWithOutbox", sessionID, tErr, map[string]any{"reason": "retry_exhausted", "attempts": nextAttempt})
			}
			d.store.RecordEvent(ctx, "supervisor", "needs_attention", sessionID, "retry attempts exhausted", err.Error(), map[string]any{"attempts": nextAttempt})
			if fErr := d.FlushOutbox(ctx); fErr != nil {
				d.recordPersistError(ctx, "supervisor", "FlushOutbox", sessionID, fErr, map[string]any{"reason": "retry_exhausted"})
			}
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

// ReconcileSupervisedRuns inspects all active and backoff runs in daemon.db,
// performs single-lock crash safety triage, resumes live tasks, executes due
// RetryFailedTurn backoff attempts, and classifies terminal outcomes.
func (d *Daemon) ReconcileSupervisedRuns(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	runs, err := d.store.ListSupervisedRuns(ctx, RunStateActive, RunStateBackoff)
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
	if run.State == RunStateBackoff && run.NextRetryAt != "" {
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
	if !ok || (fresh.State != RunStateActive && fresh.State != RunStateBackoff) {
		return
	}
	run = fresh

	// If session is currently open in ACP SessionRegistry:
	// - active: currently driven by an ACP client connection -> do not interfere.
	// - backoff (due): attempt in-process retry through registry if idle.
	if d.registry.HasOpenSession(run.SessionID) {
		if run.State == RunStateBackoff && run.BaseTurnKey != "" {
			nextAttemptKey := fmt.Sprintf("%s:retry:%d", run.BaseTurnKey, max(1, run.AttemptCount))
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
	hasPendingMode := strings.TrimSpace(run.PendingExecMode) != ""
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
			EnableSubagents:     hasSubagentDocument(raw),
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
				EnableSubagents:     hasSubagentDocument(raw),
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
		if _, _, tErr := d.store.TransitionNeedsAttentionWithOutbox(
			ctx, run.SessionID, "supervisor", verdict.Reason,
			fmt.Sprintf("Session %s needs attention (%s)", run.SessionID, verdict.Reason),
			verdict.Details, "",
			map[string]any{
				"sessionId":       run.SessionID,
				"sessionDb":       run.SessionDB,
				"reason":          verdict.Reason,
				"blockingIntents": verdict.BlockingIntents,
			},
			verdict.Details,
		); tErr != nil {
			d.recordPersistError(ctx, "supervisor", "TransitionNeedsAttentionWithOutbox", run.SessionID, tErr, map[string]any{"reason": verdict.Reason})
		}
		d.store.RecordEvent(ctx, "supervisor", "needs_attention", run.SessionID, "blocked recovery", verdict.Details, map[string]any{
			"reason":          verdict.Reason,
			"blockingIntents": verdict.BlockingIntents,
		})
		if fErr := d.FlushOutbox(ctx); fErr != nil {
			d.recordPersistError(ctx, "supervisor", "FlushOutbox", run.SessionID, fErr, map[string]any{"reason": verdict.Reason})
		}
		return
	}

	// Reconcile pending_* mode switch if present.
	if hasPendingMode {
		if verdict.MatchedCandidate == "pending" {
			if cErr := d.store.CommitModeSwitchPending(ctx, run.SessionID); cErr != nil {
				d.recordPersistError(ctx, "supervisor", "CommitModeSwitchPending", run.SessionID, cErr, map[string]any{"pendingMode": run.PendingExecMode})
			}
			run.ActiveExecMode = run.PendingExecMode
			run.ActiveSandboxPolicyJSON = run.PendingSandboxPolicyJSON
			run.ActiveSandboxImageRef = run.PendingSandboxImageRef
			if run.PendingPolicyJSON != "" {
				run.ActivePolicyJSON = run.PendingPolicyJSON
				run.PolicySnapshotVersion = policy.PolicySnapshotVersion
			}
			activePol = pendingPol
		} else {
			if rErr := d.store.RollbackModeSwitchPending(ctx, run.SessionID); rErr != nil {
				d.recordPersistError(ctx, "supervisor", "RollbackModeSwitchPending", run.SessionID, rErr, map[string]any{"pendingMode": run.PendingExecMode})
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
			EnableSubagents:     hasSubagentDocument(raw),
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
		nextAttemptKey := fmt.Sprintf("%s:retry:%d", run.BaseTurnKey, max(1, run.AttemptCount))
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
			EnableSubagents:     hasSubagentDocument(raw),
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

func hasSubagentDocument(raw durable.RawInspection) bool {
	doc, ok := raw.Document("dura.subagents")
	return ok && len(doc.Value) > 0
}

func decodeRunPolicies(run SupervisedRun) (activePol, pendingPol *policy.EffectivePolicy) {
	if run.PolicySnapshotVersion <= 0 {
		return nil, nil
	}
	if strings.TrimSpace(run.ActivePolicyJSON) != "" {
		if p, err := policy.UnmarshalSnapshot(run.ActivePolicyJSON); err == nil {
			if strings.TrimSpace(run.ActiveExecMode) != "" && p.StoredModeString() != run.ActiveExecMode {
				if adjusted, adjErr := p.WithModeSwitch(run.ActiveExecMode); adjErr == nil {
					p = adjusted
				}
			}
			activePol = &p
		}
	}
	if strings.TrimSpace(run.PendingExecMode) != "" {
		if strings.TrimSpace(run.PendingPolicyJSON) != "" {
			if p, err := policy.UnmarshalSnapshot(run.PendingPolicyJSON); err == nil {
				if p.StoredModeString() != run.PendingExecMode {
					if adjusted, adjErr := p.WithModeSwitch(run.PendingExecMode); adjErr == nil {
						p = adjusted
					}
				}
				pendingPol = &p
			}
		} else if activePol != nil {
			if adjusted, err := activePol.WithModeSwitch(run.PendingExecMode); err == nil {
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

// ApproveRequest carries parameters for `durad approve`.
type ApproveRequest struct {
	SessionDB string   `json:"sessionDb"`
	Action    string   `json:"action"` // "ack-interrupted" | "unfreeze" | "retry"
	Intents   []string `json:"intents,omitempty"`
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

	intents := req.Intents
	if action == "unfreeze" && strings.TrimSpace(run.JournalDir) != "" {
		frozenPath := filepath.Join(run.JournalDir, "frozen")
		if err := os.Remove(frozenPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return SupervisedRun{}, fmt.Errorf("remove frozen marker %s: %w", frozenPath, err)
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

	updated, err := d.store.ApproveRun(ctx, run.SessionID, action, intents)
	if err != nil {
		return SupervisedRun{}, err
	}
	d.store.RecordEvent(ctx, "supervisor", "approved", run.SessionID, "approved recovery action", "", map[string]any{
		"action":  action,
		"intents": intents,
	})
	return updated, nil
}
