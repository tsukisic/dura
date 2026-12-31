package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
)

// ParseSchedule validates and computes the next run time strictly after from
// using ParseScheduleExpr ("@every <dur>", "@daily HH:MM[Z]", "@hourly",
// "@daily", "@weekly", or 5-field UTC Cron).
func ParseSchedule(schedule string, from time.Time) (time.Time, error) {
	return ParseScheduleExpr(schedule, from)
}

func (d *Daemon) deriveQueuePaths(eventID, cwd string) (sessionID, sessionDB, journalDir string) {
	sum := sha256.Sum256([]byte(eventID))
	sessionID = "q-" + hex.EncodeToString(sum[:8])
	sessRoot := filepath.Join(d.cfg.DataDir, "queue-sessions")
	journalRoot := filepath.Join(d.cfg.DataDir, "queue-journals")
	sessionDB = filepath.Join(sessRoot, sessionID+".sqlite")
	journalDir = filepath.Join(journalRoot, sessionID)
	return sessionID, sessionDB, journalDir
}

func (d *Daemon) runSchedulerLoop(ctx context.Context) {
	// Immediate startup tick for 4-state reconciliation of running events.
	d.TickScheduler(ctx)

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
			d.TickScheduler(ctx)
		}
	}
}

// TickScheduler runs one deterministic pass of:
//  1. Single-tx scheduled_jobs timer advancement -> event_queue
//  2. 4-state reconciliation for running events without a live worker
//  3. Per-cwd serialized claim of queued events
func (d *Daemon) TickScheduler(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if n, err := d.store.AdvanceDueJobs(ctx, time.Now().UTC(), ParseSchedule); err != nil {
		d.store.RecordEvent(ctx, "scheduler", "advance_error", "", "AdvanceDueJobs failed", err.Error(), nil)
	} else if n > 0 {
		d.store.RecordEvent(ctx, "scheduler", "jobs_enqueued", "", fmt.Sprintf("enqueued %d due job event(s)", n), "", map[string]any{"count": n})
	}

	// Reconcile all running events without a live in-process worker.
	running, err := d.store.ListQueueEvents(ctx, QueueStatusRunning)
	if err != nil {
		d.store.RecordEvent(ctx, "scheduler", "list_running_error", "", "ListQueueEvents(running) failed", err.Error(), nil)
		return
	}
	for _, ev := range running {
		if ctx.Err() != nil {
			return
		}
		d.reconcileRunningEvent(ctx, ev)
	}

	// Claim queued events (per-cwd serialized) while worker slots remain.
	// Events left queued by the global cap stay pending for a later tick once
	// a worker releases its slot; the claim fast-path cache is only trusted for
	// the actual DB rows, never for capacity deferrals.
	for ctx.Err() == nil {
		if d.queueWorkerSlotsExhausted() {
			break
		}
		ev, claimed, err := d.store.ClaimNextQueuedEvent(ctx, d.deriveQueuePaths)
		if err != nil {
			d.store.RecordEvent(ctx, "scheduler", "claim_error", "", "ClaimNextQueuedEvent failed", err.Error(), nil)
			break
		}
		if !claimed {
			break
		}
		d.store.RecordEvent(ctx, "scheduler", "event_claimed", ev.SessionID, "claimed queued event", "", map[string]any{
			"eventId":  ev.ID,
			"cwd":      ev.CWD,
			"execMode": ev.ExecMode,
		})
		if d.cfg.TestHooks.AfterQueueClaimBeforeDBCreate != nil {
			if hookErr := d.cfg.TestHooks.AfterQueueClaimBeforeDBCreate(ev); hookErr != nil {
				d.store.RecordEvent(ctx, "scheduler", "test_hook_abort", ev.SessionID, "aborted after queue claim before DB create", hookErr.Error(), nil)
				return
			}
		}
		d.launchQueueEventWorker(ctx, ev)
	}

	if !d.cfg.TestHooks.DisableAutoLoopTick {
		d.TickLoops(ctx)
	}
}

func (d *Daemon) launchQueueEventWorker(ctx context.Context, ev QueueEvent) {
	if !d.claimQueueEventWorker(ev.ID, ev.SessionID) {
		return
	}
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		releaseQueueSlot := func() { d.releaseQueueEventWorker(ev.ID) }
		defer func() {
			if releaseQueueSlot != nil {
				releaseQueueSlot()
			}
		}()
		handoffQueueSlot := func() func() {
			r := releaseQueueSlot
			releaseQueueSlot = nil
			return r
		}
		d.executeQueueEvent(ctx, ev, handoffQueueSlot)
	}()
}

// reconcileRunningEvent performs the 4-state reconciliation on
// (supervised_runs.state, active_attempt_key) for running queue events without
// a live in-process worker:
//
//	① DB absent -> create DB, register supervised_runs, submit PromptMessageWithKey
//	② DB exists, unsubmitted -> ensure registered, submit PromptMessageWithKey
//	③ supervised_runs.state is active or backoff -> do NOT prematurely settle; let Supervisor finish/retry
//	④ supervised_runs.state is terminal -> settle event_queue ONCE
func (d *Daemon) reconcileRunningEvent(ctx context.Context, ev QueueEvent) {
	if d.isQueueEventWorkerActive(ev.ID) {
		return
	}

	run, hasRun, err := d.store.GetSupervisedRun(ctx, ev.SessionID)
	if err != nil {
		d.recordPersistError(ctx, "scheduler", "GetSupervisedRun", ev.SessionID, err, map[string]any{"eventId": ev.ID})
		return
	}

	// State ④: supervised_runs reached a terminal state -> settle event_queue ONCE.
	if hasRun && IsTerminalRunState(run.State) {
		summary, err := d.readEventTurnSummary(ctx, ev.SessionDB, run.ActiveAttemptKey, ev.ID)
		if err != nil {
			d.recordPersistError(ctx, "scheduler", "ReadEventTurnSummary", ev.SessionID, err, map[string]any{"eventId": ev.ID})
			return
		}
		settled, sErr := d.store.SettleQueueEvent(ctx, ev.ID, run.State, summary, run.LastError)
		if sErr != nil {
			d.recordPersistError(ctx, "scheduler", "SettleQueueEvent", ev.SessionID, sErr, map[string]any{"eventId": ev.ID, "status": run.State})
		} else if settled {
			d.store.RecordEvent(ctx, "scheduler", "event_settled", ev.SessionID, "settled queue event from terminal supervised_run", run.LastError, map[string]any{
				"eventId": ev.ID,
				"status":  run.State,
			})
		}
		return
	}

	submitted, err := d.isTurnSubmitted(ctx, ev.SessionDB, ev.ID)
	if err != nil {
		d.recordPersistError(ctx, "scheduler", "IsTurnSubmitted", ev.SessionID, err, map[string]any{"eventId": ev.ID})
		return
	}
	// State ③: Supervisor owns admitted turns while the run is live.
	if hasRun && isSupervisedRunLive(run.State) && submitted {
		return
	}
	// States ① and ②: create the database or complete first admission.
	d.launchQueueEventWorker(ctx, ev)
}

func (d *Daemon) isTurnSubmitted(ctx context.Context, sessionDB, turnKey string) (bool, error) {
	_, err := os.Lstat(sessionDB)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, active, found, err := durablesession.ReadTurn(ctx, sessionDB, durable.RootConversationID, turnKey)
	return found || active != 0, err
}

func (d *Daemon) readEventTurnSummary(ctx context.Context, sessionDB, attemptKey, baseKey string) (string, error) {
	if attemptKey != "" && attemptKey != baseKey {
		rec, _, _, err := durablesession.ReadTurn(ctx, sessionDB, durable.RootConversationID, attemptKey)
		if err != nil || rec.Summary != "" {
			return rec.Summary, err
		}
	}
	if baseKey == "" {
		return "", nil
	}
	rec, _, _, err := durablesession.ReadTurn(ctx, sessionDB, durable.RootConversationID, baseKey)
	return rec.Summary, err
}

func (d *Daemon) executeQueueEvent(ctx context.Context, ev QueueEvent, handoffQueueSlot func() func()) {
	if !d.claimBackgroundWorker(ev.SessionID) {
		return
	}
	backgroundOwnsSession := false
	defer func() {
		if !backgroundOwnsSession {
			d.releaseBackgroundWorker(ev.SessionID)
		}
	}()

	if err := os.MkdirAll(filepath.Dir(ev.SessionDB), 0o700); err != nil {
		d.store.RecordEvent(ctx, "scheduler", "mkdir_error", ev.SessionID, "failed to create queue session dir", err.Error(), nil)
		return
	}

	owner, err := durable.AcquireOwnership(ev.SessionDB)
	if err != nil {
		d.store.RecordEvent(ctx, "scheduler", "lock_error", ev.SessionID, "failed to acquire queue session owner lock", err.Error(), nil)
		return
	}
	closeOwner := func() {
		if owner != nil {
			if err := owner.Close(); err != nil {
				d.recordPersistError(ctx, "scheduler", "CloseOwner", ev.SessionID, err, map[string]any{"eventId": ev.ID})
			}
			owner = nil
		}
	}
	defer closeOwner()

	raw, err := owner.InspectRaw(ctx)
	if err != nil {
		d.store.RecordEvent(ctx, "scheduler", "inspect_error", ev.SessionID, "InspectRaw failed for queue event", err.Error(), nil)
		return
	}

	run, hasRun, getErr := d.store.GetSupervisedRun(ctx, ev.SessionID)
	if getErr != nil {
		d.recordPersistError(ctx, "scheduler", "GetSupervisedRun", ev.SessionID, getErr, map[string]any{"eventId": ev.ID})
		return
	}
	var ackIntents map[string]bool
	if hasRun {
		ackIntents = run.AcknowledgedIntentSet()
	} else {
		ackIntents = make(map[string]bool)
	}
	var policyErr error
	if hasRun {
		_, _, policyErr = decodeRunPolicies(run)
	}
	execMode := strings.TrimSpace(ev.ExecMode)
	if execMode == "" {
		execMode = string(policy.SandboxWorkspaceWrite)
	}
	if policyErr == nil {
		_, policyErr = policy.DecodeStoredMode(execMode)
	}
	var evPolicy *policy.EffectivePolicy
	if policyErr == nil {
		evPolicy, policyErr = decodeRunPolicy(ev.PolicyJSON, "", nil)
	}
	var interruptedPolicy InterruptedRecoveryPolicy
	if policyErr == nil {
		interruptedPolicy, policyErr = d.effectiveInterruptedPolicy(run.InterruptedPolicy, ev.InterruptedPolicy)
	}
	if policyErr != nil {
		closeOwner()
		d.store.RecordEvent(ctx, "scheduler", "open_error", ev.SessionID, "invalid queue event policy", policyErr.Error(), map[string]any{"eventId": ev.ID})
		if _, sErr := d.store.SettleQueueEvent(ctx, ev.ID, QueueStatusFailed, "", policyErr.Error()); sErr != nil {
			d.recordPersistError(ctx, "scheduler", "SettleQueueEvent", ev.SessionID, sErr, map[string]any{"eventId": ev.ID, "status": QueueStatusFailed})
		}
		return
	}

	model := strings.TrimSpace(ev.Model)
	if model == "" {
		model = d.cfg.Model
	}

	var autoAckRun SupervisedRun
	if hasRun {
		autoAckRun = run
	}
	var autoContinuedTools []InterruptedToolSummary
	if raw.Exists && !raw.Uninitialized {
		// Never synthesize sandbox proof from an incoming queue event's ExecMode
		// when !hasRun: an existing on-disk session DB without a settled
		// supervised_runs row stays strictly fail-closed for read_only_bash.
		verdict := CheckRecoverySafety(ctx, SafetyCheckInput{
			SessionDB:                ev.SessionDB,
			JournalDir:               ev.JournalDir,
			Raw:                      raw,
			AcknowledgedIntents:      ackIntents,
			InterruptedPolicy:        interruptedPolicy,
			ConversationSandboxModes: buildConversationSandboxModes(run, raw),
		})
		if verdict.Safe && hasRun && hasReadOnlyBashAutoContinue(verdict.AutoContinuedTools) {
			runActivePol, _, decErr := decodeRunPolicies(run)
			if decErr != nil {
				closeOwner()
				d.store.RecordEvent(ctx, "scheduler", "open_error", ev.SessionID, "invalid run policy snapshot", decErr.Error(), map[string]any{"eventId": ev.ID})
				if _, sErr := d.store.SettleQueueEvent(ctx, ev.ID, QueueStatusFailed, "", decErr.Error()); sErr != nil {
					d.recordPersistError(ctx, "scheduler", "SettleQueueEvent", ev.SessionID, sErr, map[string]any{"eventId": ev.ID, "status": QueueStatusFailed})
				}
				return
			}
			var fpErr error
			verdict, fpErr = d.verifyReadOnlyBashAutoContinue(ctx, run, raw, runActivePol, ev.CWD, ev.JournalDir, model, ackIntents, interruptedPolicy, verdict)
			if fpErr != nil {
				closeOwner()
				d.store.RecordEvent(ctx, "scheduler", "open_error", ev.SessionID, "failed to verify read-only bash fingerprints", fpErr.Error(), map[string]any{"eventId": ev.ID})
				if _, sErr := d.store.SettleQueueEvent(ctx, ev.ID, QueueStatusFailed, "", fpErr.Error()); sErr != nil {
					d.recordPersistError(ctx, "scheduler", "SettleQueueEvent", ev.SessionID, sErr, map[string]any{"eventId": ev.ID, "status": QueueStatusFailed})
				}
				return
			}
		}
		if !verdict.Safe {
			closeOwner()
			if !hasRun {
				var snapVer int
				if evPolicy != nil {
					snapVer = policy.PolicySnapshotVersion
				}
				if uErr := d.store.UpsertSupervisedRun(ctx, SupervisedRun{
					SessionID:             ev.SessionID,
					SessionDB:             ev.SessionDB,
					JournalDir:            ev.JournalDir,
					CWD:                   ev.CWD,
					Source:                "queue",
					State:                 RunStateActive,
					ActiveExecMode:        ev.ExecMode,
					PolicySnapshotVersion: snapVer,
					ActivePolicyJSON:      ev.PolicyJSON,
					InterruptedPolicy:     ev.InterruptedPolicy,
					BaseTurnKey:           ev.ID,
					ActiveAttemptKey:      ev.ID,
				}); uErr != nil {
					d.recordPersistError(ctx, "scheduler", "UpsertSupervisedRun", ev.SessionID, uErr, map[string]any{"eventId": ev.ID})
					return
				}
			}
			if _, _, tErr := d.store.TransitionNeedsAttention(ctx, ev.SessionID, verdict.Reason, verdict.Details, verdict.InterruptedTools...); tErr != nil {
				d.recordPersistError(ctx, "scheduler", "TransitionNeedsAttention", ev.SessionID, tErr, map[string]any{"eventId": ev.ID, "reason": verdict.Reason})
				return
			}
			meta := map[string]any{
				"eventId":         ev.ID,
				"reason":          verdict.Reason,
				"blockingIntents": verdict.BlockingIntents,
			}
			if len(verdict.InterruptedTools) > 0 {
				meta["interruptedTools"] = verdict.InterruptedTools
			}
			d.store.RecordEvent(ctx, "scheduler", "needs_attention", ev.SessionID, "queued task blocked recovery", verdict.Details, meta)
			if _, sErr := d.store.SettleQueueEvent(ctx, ev.ID, QueueStatusNeedsAttention, "", verdict.Details); sErr != nil {
				d.recordPersistError(ctx, "scheduler", "SettleQueueEvent", ev.SessionID, sErr, map[string]any{"eventId": ev.ID, "status": QueueStatusNeedsAttention})
			}
			return
		}
		autoContinuedTools = verdict.AutoContinuedTools
	}

	openAckIntents := mergeAcknowledgedIntents(ackIntents, autoContinuedTools)
	sess, err := d.factory.OpenSession(ctx, SessionOpenParams{
		SessionID:           ev.SessionID,
		SessionDB:           ev.SessionDB,
		JournalDir:          ev.JournalDir,
		CWD:                 ev.CWD,
		Source:              "queue",
		ExecMode:            execMode,
		Model:               model,
		Policy:              evPolicy,
		Owner:               owner,
		AcknowledgedIntents: openAckIntents,
	})
	if err != nil {
		d.store.RecordEvent(ctx, "scheduler", "open_error", ev.SessionID, "failed to open queue session", err.Error(), nil)
		// If sandbox/policy failed permanently at open, fail & settle queue event cleanly.
		if _, sErr := d.store.SettleQueueEvent(ctx, ev.ID, QueueStatusFailed, "", err.Error()); sErr != nil {
			d.recordPersistError(ctx, "scheduler", "SettleQueueEvent", ev.SessionID, sErr, map[string]any{"eventId": ev.ID, "status": QueueStatusFailed})
		}
		return
	}
	owner = nil // consumed by sess

	if len(autoContinuedTools) > 0 {
		if ackErr := d.handleAutoContinuedTools(ctx, ev.SessionID, "scheduler", interruptedPolicy, hasRun, &autoAckRun, ackIntents, autoContinuedTools); ackErr != nil {
			if closeErr := sess.Close(); closeErr != nil {
				d.recordPersistError(ctx, "scheduler", "CloseSession", ev.SessionID, closeErr, map[string]any{"eventId": ev.ID})
				ackErr = errors.Join(ackErr, closeErr)
			}
			if _, sErr := d.store.SettleQueueEvent(ctx, ev.ID, QueueStatusFailed, "", ackErr.Error()); sErr != nil {
				d.recordPersistError(ctx, "scheduler", "SettleQueueEvent", ev.SessionID, sErr, map[string]any{"eventId": ev.ID, "status": QueueStatusFailed})
			}
			return
		}
	}

	// Register supervised_runs ONLY AFTER session_db actually exists on disk!
	snapVer, snapJSON := extractPolicySnapshot(sess)
	if err := d.store.UpsertSupervisedRun(ctx, SupervisedRun{
		SessionID:               ev.SessionID,
		SessionDB:               ev.SessionDB,
		JournalDir:              ev.JournalDir,
		CWD:                     ev.CWD,
		Source:                  "queue",
		State:                   RunStateActive,
		AcknowledgedIntentsJSON: autoAckRun.AcknowledgedIntentsJSON,
		Model:                   sess.Model(),
		ActiveExecMode:          sess.ExecMode(),
		ActiveSandboxPolicyJSON: sess.SandboxPolicyJSON(),
		PolicySnapshotVersion:   snapVer,
		ActivePolicyJSON:        snapJSON,
		InterruptedPolicy:       ev.InterruptedPolicy,
		BaseTurnKey:             ev.ID,
		ActiveAttemptKey:        ev.ID,
	}); err != nil {
		d.recordPersistError(ctx, "scheduler", "UpsertSupervisedRun", ev.SessionID, err, map[string]any{"eventId": ev.ID})
		_ = sess.Close()
		return
	}

	msg := agent.Message{
		Role:    "user",
		Content: []agent.Block{{Type: "text", Text: ev.Prompt}},
	}
	promptErr := sess.PromptMessageWithKey(ctx, ev.ID, msg)
	closeSess := func() {
		if sess == nil {
			return
		}
		if err := sess.Close(); err != nil {
			d.recordPersistError(context.WithoutCancel(ctx), "scheduler", "CloseSession", ev.SessionID, err, nil)
		}
		sess = nil
	}
	defer closeSess()
	if ctx.Err() != nil {
		return
	}

	if d.cfg.TestHooks.AfterPromptSubmitBeforeQueueUpdate != nil {
		if hookErr := d.cfg.TestHooks.AfterPromptSubmitBeforeQueueUpdate(ev); hookErr != nil {
			d.store.RecordEvent(ctx, "scheduler", "test_hook_abort", ev.SessionID, "aborted after PromptMessageWithKey before queue update", hookErr.Error(), nil)
			return
		}
	}

	hasBg, bgErr := sess.HasBackgroundWork(ctx)
	if bgErr != nil && ctx.Err() == nil {
		d.recordPersistError(ctx, "scheduler", "HasBackgroundWork", ev.SessionID, bgErr, map[string]any{"eventId": ev.ID})
	}
	if !hasBg {
		closeSess()
	}

	d.handleTurnResult(ctx, ev.SessionID, ev.ID, promptErr)

	// Only settle event_queue if supervised_runs entered a terminal state!
	updatedRun, ok, err := d.store.GetSupervisedRun(ctx, ev.SessionID)
	if err != nil {
		d.recordPersistError(ctx, "scheduler", "GetSupervisedRun", ev.SessionID, err, map[string]any{"eventId": ev.ID})
		return
	}
	if ok && IsTerminalRunState(updatedRun.State) {
		summary, err := d.readEventTurnSummary(ctx, ev.SessionDB, updatedRun.ActiveAttemptKey, ev.ID)
		if err != nil {
			d.recordPersistError(ctx, "scheduler", "ReadEventTurnSummary", ev.SessionID, err, map[string]any{"eventId": ev.ID})
			return
		}
		if _, sErr := d.store.SettleQueueEvent(ctx, ev.ID, updatedRun.State, summary, updatedRun.LastError); sErr != nil {
			d.recordPersistError(ctx, "scheduler", "SettleQueueEvent", ev.SessionID, sErr, map[string]any{"eventId": ev.ID, "status": updatedRun.State})
		}
		if hasBg && sess != nil {
			backgroundOwnsSession = true
			handed := sess
			sess = nil
			d.handoffBackgroundSession(ctx, ev.SessionID, terminalBgCheckKey(updatedRun), handed, handoffQueueSlot())
		}
	}
}
