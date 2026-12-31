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
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/internal/sandboxfactory"
	"github.com/tsukisic/dura/internal/toolruntime"
)

const (
	defaultLoopVerifyTimeout     = 2 * time.Minute
	defaultLoopImmediateBackoff  = time.Second
	minLoopImmediateBackoff      = 10 * time.Millisecond
	maxVerifyOutputBytes         = 32 * 1024
	verifyHeadBytes              = 8 * 1024
	verifyOmitMarker             = "\n[... omitted ...]\n"
	verifyTailBytes              = maxVerifyOutputBytes - verifyHeadBytes - len(verifyOmitMarker)
	maxLoopInjectedFeedbackBytes = MaxLoopPayloadBytes - 256
)

// SignalLoopResult reports the outcome of delivering an external signal/webhook
// to a durable loop.
type SignalLoopResult struct {
	Accepted  bool        `json:"accepted"`
	Duplicate bool        `json:"duplicate"`
	Loop      DurableLoop `json:"loop"`
}

// CreateLoop persists a new durable loop and records its creation event.
// For same_session loops, deterministic session paths are pre-populated so
// callers observe the exact session ID that ticks will execute against.
func (d *Daemon) CreateLoop(ctx context.Context, loop DurableLoop) (DurableLoop, error) {
	loop.ID = strings.TrimSpace(loop.ID)
	if loop.ID == "" {
		id, err := generateLoopID()
		if err != nil {
			return DurableLoop{}, err
		}
		loop.ID = id
	}
	scope := strings.TrimSpace(loop.Scope)
	if scope == "" {
		scope = LoopScopeSameSession
	}
	loop.Scope = scope
	switch loop.Scope {
	case LoopScopeSameSession:
		loop.SessionID, loop.SessionDB, loop.JournalDir = d.deriveSameSessionLoopPaths(loop.ID)
	case LoopScopeFreshSession:
		loop.SessionID = ""
		loop.SessionDB = ""
		loop.JournalDir = ""
	}
	created, err := d.store.CreateLoop(ctx, loop)
	if err != nil {
		return DurableLoop{}, err
	}
	d.store.RecordEvent(ctx, "loops", "loop_created", created.SessionID, "created durable loop", "", map[string]any{
		"loopId":      created.ID,
		"name":        created.Name,
		"triggerKind": created.TriggerKind,
		"scope":       created.Scope,
		"cwd":         created.CWD,
		"execMode":    created.ExecMode,
		"maxRuns":     created.MaxRuns,
		"hasVerify":   created.VerifyCmd != "",
	})
	return created, nil
}

// DeleteLoop safely removes a durable loop. Active ticks or live active
// supervised runs are rejected with ErrLoopInvalidState; orphaned backoff or
// parked loop supervised runs with no open ACP session are canceled before
// deleting the loop row so same-CWD scheduling is never starved.
func (d *Daemon) DeleteLoop(ctx context.Context, id string) (bool, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return false, nil
	}
	loop, found, err := d.store.GetLoop(ctx, id)
	if err != nil {
		return false, err
	}
	if !found {
		return false, nil
	}
	if d.isLoopWorkerActive(id) || loop.State == LoopStateActive {
		return false, fmt.Errorf("%w: loop %q is active", ErrLoopInvalidState, id)
	}
	if sid := strings.TrimSpace(loop.SessionID); sid != "" {
		run, hasRun, err := d.store.GetSupervisedRun(ctx, sid)
		if err != nil {
			return false, err
		}
		if hasRun && run.Source == "loop" {
			switch run.State {
			case RunStateActive:
				return false, fmt.Errorf("%w: loop %q has an active supervised run", ErrLoopInvalidState, id)
			case RunStateBackoff, RunStateParked:
				if d.registry != nil && d.registry.HasOpenSession(sid) {
					return false, fmt.Errorf("%w: loop %q session is currently open", ErrLoopInvalidState, id)
				}
				if err := d.store.TransitionTerminal(ctx, sid, RunStateCanceled, "loop_deleted", ""); err != nil {
					return false, err
				}
			}
		}
	}
	deleted, err := d.store.DeleteLoop(ctx, id)
	if err != nil {
		return false, err
	}
	if deleted {
		d.store.RecordEvent(ctx, "loops", "loop_deleted", loop.SessionID, "deleted durable loop", "", map[string]any{
			"loopId": id,
		})
	}
	return deleted, nil
}

// SignalLoop delivers an idempotent signal/webhook payload to a durable loop.
func (d *Daemon) SignalLoop(ctx context.Context, loopID, idempotencyKey, payload string) (SignalLoopResult, error) {
	accepted, duplicate, loop, err := d.store.RecordLoopSignal(ctx, loopID, idempotencyKey, payload)
	if err != nil {
		return SignalLoopResult{}, err
	}
	if accepted {
		d.store.RecordEvent(ctx, "loops", "loop_signaled", loop.SessionID, "recorded loop signal", "", map[string]any{
			"loopId":         loop.ID,
			"idempotencyKey": strings.TrimSpace(idempotencyKey),
			"payloadBytes":   len(payload),
			"signalSeq":      loop.SignalSeq,
		})
	}
	return SignalLoopResult{
		Accepted:  accepted,
		Duplicate: duplicate,
		Loop:      loop,
	}, nil
}

func loopSlotKey(loopID string) string { return "loop:" + loopID }

func (d *Daemon) claimLoopWorker(loopID, sessionID string) bool {
	return d.claimQueueSlot(loopSlotKey(loopID), sessionID)
}

func (d *Daemon) releaseLoopWorker(loopID string) {
	d.releaseQueueSlot(loopSlotKey(loopID))
}

func (d *Daemon) isLoopWorkerActive(loopID string) bool {
	d.workerMu.Lock()
	defer d.workerMu.Unlock()
	_, active := d.activeQueueSlots[loopSlotKey(loopID)]
	return active
}

func (d *Daemon) loopImmediateBackoff() time.Duration {
	if d != nil && d.cfg.TickInterval > 0 && d.cfg.TickInterval < defaultLoopImmediateBackoff {
		if d.cfg.TickInterval < minLoopImmediateBackoff {
			return minLoopImmediateBackoff
		}
		return d.cfg.TickInterval
	}
	return defaultLoopImmediateBackoff
}

func (d *Daemon) deriveSameSessionLoopPaths(loopID string) (sessionID, sessionDB, journalDir string) {
	sessRoot := filepath.Join(d.cfg.DataDir, "loop-sessions")
	journalRoot := filepath.Join(d.cfg.DataDir, "loop-journals")
	sum := sha256.Sum256([]byte("loop:" + loopID))
	sessionID = "loop-" + hex.EncodeToString(sum[:8])
	sessionDB = filepath.Join(sessRoot, sessionID+".sqlite")
	journalDir = filepath.Join(journalRoot, sessionID)
	return sessionID, sessionDB, journalDir
}

func (d *Daemon) deriveLoopPaths(loop DurableLoop, claimSeq int64) (sessionID, sessionDB, journalDir, turnKey string) {
	turnKey = fmt.Sprintf("loop:%s:c%d", loop.ID, claimSeq)
	sessRoot := filepath.Join(d.cfg.DataDir, "loop-sessions")
	journalRoot := filepath.Join(d.cfg.DataDir, "loop-journals")

	if loop.Scope == LoopScopeSameSession {
		if strings.TrimSpace(loop.SessionID) != "" && strings.TrimSpace(loop.SessionDB) != "" {
			return loop.SessionID, loop.SessionDB, loop.JournalDir, turnKey
		}
		sessionID, sessionDB, journalDir = d.deriveSameSessionLoopPaths(loop.ID)
		return sessionID, sessionDB, journalDir, turnKey
	}

	sum := sha256.Sum256([]byte(turnKey))
	sessionID = fmt.Sprintf("loop-%s-c%d", hex.EncodeToString(sum[:6]), claimSeq)
	sessionDB = filepath.Join(sessRoot, sessionID+".sqlite")
	journalDir = filepath.Join(journalRoot, sessionID)
	return sessionID, sessionDB, journalDir, turnKey
}

// TickLoops runs one deterministic pass of:
//  1. Reconciling active durable_loops rows that have no live in-process worker.
//  2. Claiming due sleeping/signaled loops (per-CWD serialized) and executing
//     each tick in a tracked worker goroutine with 0-memory parking between ticks.
func (d *Daemon) TickLoops(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}

	activeLoops, err := d.store.ListLoops(ctx, LoopStateActive)
	if err != nil {
		d.store.RecordEvent(ctx, "loops", "list_active_error", "", "ListLoops(active) failed", err.Error(), nil)
		return
	}
	for _, loop := range activeLoops {
		if ctx.Err() != nil {
			return
		}
		if d.isLoopWorkerActive(loop.ID) {
			continue
		}
		d.reconcileActiveLoop(ctx, loop)
	}

	now := time.Now().UTC()
	for ctx.Err() == nil {
		if d.queueWorkerSlotsExhausted() {
			break
		}
		loop, claimed, err := d.store.ClaimNextDueLoop(ctx, now, d.deriveLoopPaths)
		if err != nil {
			d.store.RecordEvent(ctx, "loops", "claim_error", "", "ClaimNextDueLoop failed", err.Error(), nil)
			break
		}
		if !claimed {
			break
		}
		d.store.RecordEvent(ctx, "loops", "loop_tick_started", loop.SessionID, "claimed due durable loop tick", "", map[string]any{
			"loopId":        loop.ID,
			"turnKey":       loop.ActiveTurnKey,
			"runNum":        loop.RunCount + 1,
			"scope":         loop.Scope,
			"triggerKind":   loop.TriggerKind,
			"signalPending": loop.SignalPending,
		})
		d.launchLoopWorker(ctx, loop)
	}
}

func (d *Daemon) launchLoopWorker(ctx context.Context, loop DurableLoop) {
	if !d.claimLoopWorker(loop.ID, loop.SessionID) {
		return
	}
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		releaseSlot := func() { d.releaseLoopWorker(loop.ID) }
		defer func() {
			if releaseSlot != nil {
				releaseSlot()
			}
		}()
		handoffSlot := func() func() {
			r := releaseSlot
			releaseSlot = nil
			return r
		}
		d.executeLoopTick(ctx, loop, handoffSlot)
	}()
}

func (d *Daemon) launchLoopSettleWorker(ctx context.Context, loop DurableLoop, runState, runErr string) {
	if !d.claimLoopWorker(loop.ID, loop.SessionID) {
		return
	}
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		defer d.releaseLoopWorker(loop.ID)
		d.settleLoopTick(ctx, loop, runState, runErr)
	}()
}

func (d *Daemon) reconcileActiveLoop(ctx context.Context, loop DurableLoop) {
	if d.isLoopWorkerActive(loop.ID) {
		return
	}
	if strings.TrimSpace(loop.ActiveTurnKey) == "" || strings.TrimSpace(loop.SessionID) == "" || strings.TrimSpace(loop.SessionDB) == "" {
		d.store.RecordEvent(ctx, "loops", "reconcile_corrupt", loop.SessionID, "active loop missing turn metadata", "", map[string]any{
			"loopId": loop.ID,
		})
		return
	}

	run, hasRun, err := d.store.GetSupervisedRun(ctx, loop.SessionID)
	if err != nil {
		d.recordPersistError(ctx, "loops", "GetSupervisedRun", loop.SessionID, err, map[string]any{"loopId": loop.ID})
		return
	}

	if hasRun && run.BaseTurnKey == loop.ActiveTurnKey {
		switch {
		case run.State == RunStateNeedsAttention:
			marked, mErr := d.store.MarkLoopNeedsAttention(ctx, loop.ID, loop.ActiveTurnKey, run.LastError)
			if mErr != nil {
				d.recordPersistError(ctx, "loops", "MarkLoopNeedsAttention", loop.SessionID, mErr, map[string]any{"loopId": loop.ID})
				return
			}
			if marked {
				d.store.RecordEvent(ctx, "loops", "loop_needs_attention", loop.SessionID, "loop marked needs_attention from supervised run", run.LastError, map[string]any{
					"loopId":  loop.ID,
					"turnKey": loop.ActiveTurnKey,
				})
			}
			return

		case isSupervisedRunLive(run.State):
			submitted, subErr := d.isTurnSubmitted(ctx, loop.SessionDB, loop.ActiveTurnKey)
			if subErr != nil {
				d.recordPersistError(ctx, "loops", "IsTurnSubmitted", loop.SessionID, subErr, map[string]any{"loopId": loop.ID})
				return
			}
			if submitted {
				// Let Supervisor drive active/backoff/parked recovery first.
				return
			}
			// Crashed after UpsertSupervisedRun before PromptMessageWithKey.
			d.launchLoopWorker(ctx, loop)
			return

		case IsTerminalRunState(run.State):
			d.launchLoopSettleWorker(ctx, loop, run.State, run.LastError)
			return
		}
	}

	// Either no supervised_runs row yet, a stale row from an earlier same_session
	// tick (run.BaseTurnKey != loop.ActiveTurnKey), or idle before submission.
	found, _, rec, err := d.inspectLoopTurnSubmission(ctx, loop.SessionDB, loop.ActiveTurnKey)
	if err != nil {
		d.recordPersistError(ctx, "loops", "InspectLoopTurnSubmission", loop.SessionID, err, map[string]any{"loopId": loop.ID})
		return
	}
	if !found {
		d.launchLoopWorker(ctx, loop)
		return
	}
	switch rec.Status {
	case string(durable.SubmissionCompleted):
		d.launchLoopSettleWorker(ctx, loop, RunStateCompleted, "")
	case string(durable.SubmissionFailed):
		d.launchLoopSettleWorker(ctx, loop, RunStateFailed, rec.Error)
	case string(durable.SubmissionCanceled):
		d.launchLoopSettleWorker(ctx, loop, RunStateCanceled, rec.Error)
	default:
		d.launchLoopWorker(ctx, loop)
	}
}

func (d *Daemon) inspectLoopTurnSubmission(ctx context.Context, sessionDB, turnKey string) (found bool, active bool, rec durablesession.TurnRecord, err error) {
	_, statErr := os.Lstat(sessionDB)
	if errors.Is(statErr, os.ErrNotExist) {
		return false, false, durablesession.TurnRecord{}, nil
	}
	if statErr != nil {
		return false, false, durablesession.TurnRecord{}, statErr
	}
	rec, activeID, found, err := durablesession.ReadTurn(ctx, sessionDB, durable.RootConversationID, turnKey)
	if err != nil {
		return false, false, durablesession.TurnRecord{}, err
	}
	return found, activeID != 0, rec, nil
}

func (d *Daemon) executeLoopTick(ctx context.Context, loop DurableLoop, handoffSlot func() func()) {
	if !d.claimBackgroundWorker(loop.SessionID) {
		return
	}
	backgroundOwnsSession := false
	defer func() {
		if !backgroundOwnsSession {
			d.releaseBackgroundWorker(loop.SessionID)
		}
	}()

	if err := os.MkdirAll(filepath.Dir(loop.SessionDB), 0o700); err != nil {
		d.store.RecordEvent(ctx, "loops", "mkdir_error", loop.SessionID, "failed to create loop session dir", err.Error(), map[string]any{"loopId": loop.ID})
		d.failLoopTick(ctx, loop, err.Error())
		return
	}

	owner, err := durable.AcquireOwnership(loop.SessionDB)
	if err != nil {
		d.store.RecordEvent(ctx, "loops", "lock_error", loop.SessionID, "failed to acquire loop session owner lock", err.Error(), map[string]any{"loopId": loop.ID})
		return
	}
	closeOwner := func() {
		if owner != nil {
			if closeErr := owner.Close(); closeErr != nil {
				d.recordPersistError(context.WithoutCancel(ctx), "loops", "CloseOwner", loop.SessionID, closeErr, map[string]any{"loopId": loop.ID})
			}
			owner = nil
		}
	}
	defer closeOwner()

	raw, err := owner.InspectRaw(ctx)
	if err != nil {
		d.store.RecordEvent(ctx, "loops", "inspect_error", loop.SessionID, "InspectRaw failed for loop tick", err.Error(), map[string]any{"loopId": loop.ID})
		return
	}

	run, hasRun, getErr := d.store.GetSupervisedRun(ctx, loop.SessionID)
	if getErr != nil {
		d.recordPersistError(ctx, "loops", "GetSupervisedRun", loop.SessionID, getErr, map[string]any{"loopId": loop.ID})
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
	execMode := strings.TrimSpace(loop.ExecMode)
	if execMode == "" {
		execMode = string(policy.SandboxWorkspaceWrite)
	}
	if policyErr == nil {
		_, policyErr = policy.DecodeStoredMode(execMode)
	}
	var loopPolicy *policy.EffectivePolicy
	if policyErr == nil {
		loopPolicy, policyErr = decodeRunPolicy(loop.PolicyJSON, "", nil)
	}
	var interruptedPolicy InterruptedRecoveryPolicy
	if policyErr == nil {
		interruptedPolicy, policyErr = d.effectiveInterruptedPolicy(run.InterruptedPolicy, loop.InterruptedPolicy)
	}
	if policyErr != nil {
		closeOwner()
		d.store.RecordEvent(ctx, "loops", "open_error", loop.SessionID, "invalid loop policy", policyErr.Error(), map[string]any{"loopId": loop.ID})
		d.failLoopTick(ctx, loop, policyErr.Error())
		return
	}

	model := strings.TrimSpace(loop.Model)
	if model == "" {
		model = d.cfg.Model
	}

	var autoAckRun SupervisedRun
	if hasRun {
		autoAckRun = run
	}
	var autoContinuedTools []InterruptedToolSummary
	if raw.Exists && !raw.Uninitialized {
		// Fail closed when !hasRun on an existing DB: never synthesize sandbox
		// proof from the incoming loop row without a settled supervised_runs row.
		verdict := CheckRecoverySafety(ctx, SafetyCheckInput{
			SessionDB:                loop.SessionDB,
			JournalDir:               loop.JournalDir,
			Raw:                      raw,
			AcknowledgedIntents:      ackIntents,
			InterruptedPolicy:        interruptedPolicy,
			ConversationSandboxModes: buildConversationSandboxModes(run, raw),
		})
		if verdict.Safe && hasRun && hasReadOnlyBashAutoContinue(verdict.AutoContinuedTools) {
			runActivePol, _, decErr := decodeRunPolicies(run)
			if decErr != nil {
				closeOwner()
				d.store.RecordEvent(ctx, "loops", "open_error", loop.SessionID, "invalid run policy snapshot", decErr.Error(), map[string]any{"loopId": loop.ID})
				d.failLoopTick(ctx, loop, decErr.Error())
				return
			}
			var fpErr error
			verdict, fpErr = d.verifyReadOnlyBashAutoContinue(ctx, run, raw, runActivePol, loop.CWD, loop.JournalDir, model, ackIntents, interruptedPolicy, verdict)
			if fpErr != nil {
				closeOwner()
				d.store.RecordEvent(ctx, "loops", "open_error", loop.SessionID, "failed to verify read-only bash fingerprints", fpErr.Error(), map[string]any{"loopId": loop.ID})
				d.failLoopTick(ctx, loop, fpErr.Error())
				return
			}
		}
		if !verdict.Safe {
			closeOwner()
			if !hasRun {
				var snapVer int
				if loopPolicy != nil {
					snapVer = policy.PolicySnapshotVersion
				}
				if uErr := d.store.UpsertSupervisedRun(ctx, SupervisedRun{
					SessionID:             loop.SessionID,
					SessionDB:             loop.SessionDB,
					JournalDir:            loop.JournalDir,
					CWD:                   loop.CWD,
					Source:                "loop",
					State:                 RunStateActive,
					ActiveExecMode:        execMode,
					PolicySnapshotVersion: snapVer,
					ActivePolicyJSON:      loop.PolicyJSON,
					InterruptedPolicy:     loop.InterruptedPolicy,
					BaseTurnKey:           loop.ActiveTurnKey,
					ActiveAttemptKey:      loop.ActiveTurnKey,
				}); uErr != nil {
					d.recordPersistError(ctx, "loops", "UpsertSupervisedRun", loop.SessionID, uErr, map[string]any{"loopId": loop.ID})
					return
				}
			}
			if _, _, tErr := d.store.TransitionNeedsAttention(ctx, loop.SessionID, verdict.Reason, verdict.Details, verdict.InterruptedTools...); tErr != nil {
				d.recordPersistError(ctx, "loops", "TransitionNeedsAttention", loop.SessionID, tErr, map[string]any{"loopId": loop.ID, "reason": verdict.Reason})
				return
			}
			if _, mErr := d.store.MarkLoopNeedsAttention(ctx, loop.ID, loop.ActiveTurnKey, verdict.Details); mErr != nil {
				d.recordPersistError(ctx, "loops", "MarkLoopNeedsAttention", loop.SessionID, mErr, map[string]any{"loopId": loop.ID})
				return
			}
			meta := map[string]any{
				"loopId":          loop.ID,
				"turnKey":         loop.ActiveTurnKey,
				"reason":          verdict.Reason,
				"blockingIntents": verdict.BlockingIntents,
			}
			if len(verdict.InterruptedTools) > 0 {
				meta["interruptedTools"] = verdict.InterruptedTools
			}
			d.store.RecordEvent(ctx, "loops", "loop_needs_attention", loop.SessionID, "loop tick blocked recovery", verdict.Details, meta)
			return
		}
		autoContinuedTools = verdict.AutoContinuedTools
	}

	openAckIntents := mergeAcknowledgedIntents(ackIntents, autoContinuedTools)
	sess, err := d.factory.OpenSession(ctx, SessionOpenParams{
		SessionID:           loop.SessionID,
		SessionDB:           loop.SessionDB,
		JournalDir:          loop.JournalDir,
		CWD:                 loop.CWD,
		Source:              "loop",
		ExecMode:            execMode,
		Model:               model,
		Policy:              loopPolicy,
		Owner:               owner,
		AcknowledgedIntents: openAckIntents,
	})
	if err != nil {
		d.store.RecordEvent(ctx, "loops", "open_error", loop.SessionID, "failed to open loop session", err.Error(), map[string]any{"loopId": loop.ID})
		d.failLoopTick(ctx, loop, err.Error())
		return
	}
	owner = nil // consumed by sess

	closeSess := func() {
		if sess == nil {
			return
		}
		if closeErr := sess.Close(); closeErr != nil {
			d.recordPersistError(context.WithoutCancel(ctx), "loops", "CloseSession", loop.SessionID, closeErr, map[string]any{"loopId": loop.ID})
		}
		sess = nil
	}
	defer closeSess()

	if len(autoContinuedTools) > 0 {
		if ackErr := d.handleAutoContinuedTools(ctx, loop.SessionID, "loops", interruptedPolicy, hasRun, &autoAckRun, ackIntents, autoContinuedTools); ackErr != nil {
			closeSess()
			d.failLoopTick(ctx, loop, ackErr.Error())
			return
		}
	}

	// Register supervised_runs only after session_db exists on disk.
	snapVer, snapJSON := extractPolicySnapshot(sess)
	if err := d.store.UpsertSupervisedRun(ctx, SupervisedRun{
		SessionID:               loop.SessionID,
		SessionDB:               loop.SessionDB,
		JournalDir:              loop.JournalDir,
		CWD:                     loop.CWD,
		Source:                  "loop",
		State:                   RunStateActive,
		AcknowledgedIntentsJSON: autoAckRun.AcknowledgedIntentsJSON,
		Model:                   sess.Model(),
		ActiveExecMode:          sess.ExecMode(),
		ActiveSandboxPolicyJSON: sess.SandboxPolicyJSON(),
		PolicySnapshotVersion:   snapVer,
		ActivePolicyJSON:        snapJSON,
		InterruptedPolicy:       loop.InterruptedPolicy,
		BaseTurnKey:             loop.ActiveTurnKey,
		ActiveAttemptKey:        loop.ActiveTurnKey,
	}); err != nil {
		d.recordPersistError(ctx, "loops", "UpsertSupervisedRun", loop.SessionID, err, map[string]any{"loopId": loop.ID})
		closeSess()
		return
	}

	msg := agent.Message{
		Role:    "user",
		Content: []agent.Block{{Type: "text", Text: buildLoopTickPrompt(loop)}},
	}
	promptErr := sess.PromptMessageWithKey(ctx, loop.ActiveTurnKey, msg)
	if ctx.Err() != nil {
		return
	}

	hasBg, bgErr := sess.HasBackgroundWork(ctx)
	if bgErr != nil && ctx.Err() == nil {
		d.recordPersistError(ctx, "loops", "HasBackgroundWork", loop.SessionID, bgErr, map[string]any{"loopId": loop.ID})
	}
	// 0-memory parking guarantee: always close the session handle before
	// running verify_cmd, sleeping, or waiting for a signal (unless detached
	// background work must be handed off to the background monitor).
	if !hasBg {
		closeSess()
	}

	d.handleTurnResult(ctx, loop.SessionID, loop.ActiveTurnKey, promptErr)

	updatedRun, ok, err := d.store.GetSupervisedRun(ctx, loop.SessionID)
	if err != nil {
		d.recordPersistError(ctx, "loops", "GetSupervisedRun", loop.SessionID, err, map[string]any{"loopId": loop.ID})
		return
	}
	if !ok || !IsTerminalRunState(updatedRun.State) {
		return
	}

	if hasBg && sess != nil {
		backgroundOwnsSession = true
		handed := sess
		sess = nil
		d.handoffBackgroundSession(ctx, loop.SessionID, terminalBgCheckKey(updatedRun), handed, handoffSlot())
	}

	d.settleLoopTick(ctx, loop, updatedRun.State, updatedRun.LastError)
}

func (d *Daemon) failLoopTick(ctx context.Context, loop DurableLoop, errMsg string) {
	completed, err := d.store.CompleteLoopTick(ctx, loop.ID, loop.ActiveTurnKey, LoopStateFailed, "", loop.LastVerifyOutput, errMsg, false, false)
	if err != nil {
		d.recordPersistError(ctx, "loops", "CompleteLoopTick", loop.SessionID, err, map[string]any{"loopId": loop.ID, "nextState": LoopStateFailed})
		return
	}
	if completed {
		d.store.RecordEvent(ctx, "loops", "loop_failed", loop.SessionID, "loop tick failed", errMsg, map[string]any{
			"loopId":  loop.ID,
			"turnKey": loop.ActiveTurnKey,
		})
	}
}

func (d *Daemon) settleLoopTick(ctx context.Context, loop DurableLoop, runState, runErr string) {
	if ctx.Err() != nil {
		return
	}
	switch runState {
	case RunStateNeedsAttention:
		marked, err := d.store.MarkLoopNeedsAttention(ctx, loop.ID, loop.ActiveTurnKey, runErr)
		if err != nil {
			d.recordPersistError(ctx, "loops", "MarkLoopNeedsAttention", loop.SessionID, err, map[string]any{"loopId": loop.ID})
			return
		}
		if marked {
			d.store.RecordEvent(ctx, "loops", "loop_needs_attention", loop.SessionID, "loop marked needs_attention", runErr, map[string]any{
				"loopId":  loop.ID,
				"turnKey": loop.ActiveTurnKey,
			})
		}
		return

	case RunStateCanceled:
		settled, err := d.store.CompleteLoopTick(ctx, loop.ID, loop.ActiveTurnKey, LoopStateCanceled, "", loop.LastVerifyOutput, runErr, true, false)
		if err != nil {
			d.recordPersistError(ctx, "loops", "CompleteLoopTick", loop.SessionID, err, map[string]any{"loopId": loop.ID, "nextState": LoopStateCanceled})
			return
		}
		if settled {
			d.store.RecordEvent(ctx, "loops", "loop_canceled", loop.SessionID, "loop canceled", runErr, map[string]any{
				"loopId":  loop.ID,
				"turnKey": loop.ActiveTurnKey,
			})
		}
		return

	case RunStateFailed:
		settled, err := d.store.CompleteLoopTick(ctx, loop.ID, loop.ActiveTurnKey, LoopStateFailed, "", loop.LastVerifyOutput, runErr, true, false)
		if err != nil {
			d.recordPersistError(ctx, "loops", "CompleteLoopTick", loop.SessionID, err, map[string]any{"loopId": loop.ID, "nextState": LoopStateFailed})
			return
		}
		if settled {
			d.store.RecordEvent(ctx, "loops", "loop_failed", loop.SessionID, "loop tick failed", runErr, map[string]any{
				"loopId":  loop.ID,
				"turnKey": loop.ActiveTurnKey,
			})
		}
		return

	case RunStateCompleted:
		newRunCount := loop.RunCount + 1
		verifyOut := ""

		if strings.TrimSpace(loop.VerifyCmd) != "" {
			passed, out, verifyErr := d.runLoopVerifyCommand(ctx, loop)
			if verifyErr != nil {
				// Sandbox unavailable or infrastructure error: fail closed!
				settled, sErr := d.store.CompleteLoopTick(ctx, loop.ID, loop.ActiveTurnKey, LoopStateFailed, "", out, verifyErr.Error(), true, true)
				if sErr != nil {
					d.recordPersistError(ctx, "loops", "CompleteLoopTick", loop.SessionID, sErr, map[string]any{"loopId": loop.ID, "nextState": LoopStateFailed})
					return
				}
				if settled {
					d.store.RecordEvent(ctx, "loops", "loop_failed", loop.SessionID, "verify_cmd failed closed", verifyErr.Error(), map[string]any{
						"loopId":   loop.ID,
						"turnKey":  loop.ActiveTurnKey,
						"runCount": newRunCount,
					})
				}
				return
			}
			if passed {
				settled, sErr := d.store.CompleteLoopTick(ctx, loop.ID, loop.ActiveTurnKey, LoopStateCompleted, "", "", "", true, true)
				if sErr != nil {
					d.recordPersistError(ctx, "loops", "CompleteLoopTick", loop.SessionID, sErr, map[string]any{"loopId": loop.ID, "nextState": LoopStateCompleted})
					return
				}
				if settled {
					d.store.RecordEvent(ctx, "loops", "loop_verify_passed", loop.SessionID, "verify_cmd passed", "", map[string]any{
						"loopId":   loop.ID,
						"turnKey":  loop.ActiveTurnKey,
						"runCount": newRunCount,
					})
					d.store.RecordEvent(ctx, "loops", "loop_completed", loop.SessionID, "loop completed after verify_cmd passed", "", map[string]any{
						"loopId":   loop.ID,
						"runCount": newRunCount,
					})
				}
				return
			}
			verifyOut = out
			d.store.RecordEvent(ctx, "loops", "loop_verify_failed", loop.SessionID, "verify_cmd failed", "", map[string]any{
				"loopId":      loop.ID,
				"turnKey":     loop.ActiveTurnKey,
				"runCount":    newRunCount,
				"outputBytes": len(verifyOut),
			})
			if loop.MaxRuns > 0 && newRunCount >= loop.MaxRuns {
				const budgetErr = "max_runs reached without verify_cmd passing"
				settled, sErr := d.store.CompleteLoopTick(ctx, loop.ID, loop.ActiveTurnKey, LoopStateFailed, "", verifyOut, budgetErr, true, true)
				if sErr != nil {
					d.recordPersistError(ctx, "loops", "CompleteLoopTick", loop.SessionID, sErr, map[string]any{"loopId": loop.ID, "nextState": LoopStateFailed})
					return
				}
				if settled {
					d.store.RecordEvent(ctx, "loops", "loop_failed", loop.SessionID, budgetErr, budgetErr, map[string]any{
						"loopId":   loop.ID,
						"runCount": newRunCount,
						"maxRuns":  loop.MaxRuns,
					})
				}
				return
			}
		} else if loop.MaxRuns > 0 && newRunCount >= loop.MaxRuns {
			settled, sErr := d.store.CompleteLoopTick(ctx, loop.ID, loop.ActiveTurnKey, LoopStateCompleted, "", "", "", true, true)
			if sErr != nil {
				d.recordPersistError(ctx, "loops", "CompleteLoopTick", loop.SessionID, sErr, map[string]any{"loopId": loop.ID, "nextState": LoopStateCompleted})
				return
			}
			if settled {
				d.store.RecordEvent(ctx, "loops", "loop_completed", loop.SessionID, "loop completed after reaching max_runs", "", map[string]any{
					"loopId":   loop.ID,
					"runCount": newRunCount,
					"maxRuns":  loop.MaxRuns,
				})
			}
			return
		}

		// Park at 0 memory based on trigger_kind.
		now := time.Now().UTC()
		var nextState, nextRunAt string
		switch loop.TriggerKind {
		case LoopTriggerImmediate:
			nextState = LoopStateSleeping
			nextRunAt = formatTS(now.Add(d.loopImmediateBackoff()))
		case LoopTriggerSchedule:
			nextAt, schedErr := ParseScheduleExpr(loop.Schedule, now)
			if schedErr != nil {
				d.failLoopTick(ctx, loop, schedErr.Error())
				return
			}
			nextState = LoopStateSleeping
			nextRunAt = formatTS(nextAt)
		case LoopTriggerSignal:
			nextState = LoopStateWaitingSignal
			nextRunAt = ""
		default:
			d.failLoopTick(ctx, loop, fmt.Sprintf("unknown trigger_kind %q", loop.TriggerKind))
			return
		}

		settled, sErr := d.store.CompleteLoopTick(ctx, loop.ID, loop.ActiveTurnKey, nextState, nextRunAt, verifyOut, "", true, true)
		if sErr != nil {
			d.recordPersistError(ctx, "loops", "CompleteLoopTick", loop.SessionID, sErr, map[string]any{"loopId": loop.ID, "nextState": nextState})
			return
		}
		if settled {
			d.store.RecordEvent(ctx, "loops", "loop_parked", loop.SessionID, "loop parked at 0 memory", "", map[string]any{
				"loopId":    loop.ID,
				"nextState": nextState,
				"nextRunAt": nextRunAt,
				"runCount":  newRunCount,
			})
		}
	}
}

func buildLoopTickPrompt(loop DurableLoop) string {
	var b strings.Builder
	b.WriteString(loop.Prompt)

	hasVerify := strings.TrimSpace(loop.LastVerifyOutput) != ""
	hasSignal := loop.SignalPending || loop.ClaimedSignalSeq > 0 || loop.PendingSignalPayload != ""

	verifyText := loop.LastVerifyOutput
	if hasVerify && len(verifyText) > maxVerifyOutputBytes {
		verifyText = truncateHeadTailUTF8(verifyText, maxVerifyOutputBytes, verifyHeadBytes, verifyTailBytes)
	}

	signalBudget := MaxLoopPayloadBytes
	if hasVerify {
		rem := maxLoopInjectedFeedbackBytes - len(verifyText)
		if rem < 1024 {
			rem = 1024
		}
		if rem < signalBudget {
			signalBudget = rem
		}
	}

	if hasVerify {
		b.WriteString("\n\n[Previous verification command failed]\n")
		b.WriteString(verifyText)
	}
	if hasSignal {
		b.WriteString("\n\n[Incoming signal payload]\n")
		if loop.PendingSignalPayload == "" {
			b.WriteString("(empty)")
		} else {
			b.WriteString(truncateUTF8(loop.PendingSignalPayload, signalBudget))
		}
	}
	return b.String()
}

func (d *Daemon) loopSandboxRunnerFactory() func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
	type runnerProvider interface {
		SandboxRunnerFactory() func(codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error)
	}
	type factoryUnwrapper interface {
		Unwrap() SessionFactory
	}
	cur := d.factory
	for cur != nil {
		if sf, ok := cur.(*StandardSessionFactory); ok {
			return sf.cfg.SandboxRunnerFactory
		}
		if rp, ok := cur.(runnerProvider); ok {
			if fn := rp.SandboxRunnerFactory(); fn != nil {
				return fn
			}
		}
		if u, ok := cur.(factoryUnwrapper); ok {
			cur = u.Unwrap()
			continue
		}
		break
	}
	return nil
}

// runLoopVerifyCommand executes loop.VerifyCmd strictly inside the loop's
// resolved sandbox boundary (NEVER bare exec.Command), protecting session DB,
// journal directory, daemon.db, and Dura runtime paths.
func (d *Daemon) runLoopVerifyCommand(ctx context.Context, loop DurableLoop) (passed bool, output string, err error) {
	if err := ctx.Err(); err != nil {
		return false, "", err
	}
	cwd, err := toolruntime.ResolveCWD(loop.CWD)
	if err != nil {
		return false, "", fmt.Errorf("resolve verify_cmd cwd: %w", err)
	}

	execMode := strings.TrimSpace(loop.ExecMode)
	if execMode == "" {
		execMode = string(policy.SandboxWorkspaceWrite)
	}
	pol, err := decodeRunPolicy(loop.PolicyJSON, execMode, nil)
	if err != nil {
		return false, "", fmt.Errorf("decode verify_cmd policy: %w", err)
	}
	var (
		mode          policy.SandboxMode
		allowNetwork  bool
		readableRoots []string
	)
	if pol != nil {
		mode = pol.SandboxMode
		allowNetwork = pol.NetworkAccess
		readableRoots = pol.ReadableRoots
	} else {
		mode, err = policy.DecodeStoredMode(execMode)
		if err != nil {
			return false, "", fmt.Errorf("decode verify_cmd exec_mode %q: %w", execMode, err)
		}
	}

	var backend *codingtools.RestrictedHostBackend
	switch mode {
	case policy.SandboxReadOnly, policy.SandboxWorkspaceWrite:
		var sb codingtools.SandboxPolicy
		if mode == policy.SandboxReadOnly {
			sb = codingtools.ReadOnlySandboxPolicy(cwd, readableRoots)
		} else {
			sb = codingtools.WorkspaceWriteSandboxPolicy(cwd, allowNetwork, readableRoots)
		}
		sessProtected, protErr := sandboxfactory.ProtectedPaths(ctx, loop.SessionDB, loop.JournalDir)
		if protErr != nil {
			return false, "", fmt.Errorf("resolve session protected paths: %w", protErr)
		}
		sb.ProtectedPaths = append(sb.ProtectedPaths, sessProtected...)
		if d.store != nil && strings.TrimSpace(d.store.Path()) != "" {
			daemonProtected, dProtErr := durable.DatabaseProtectedPaths(ctx, d.store.Path())
			if dProtErr != nil {
				return false, "", fmt.Errorf("resolve daemon.db protected paths: %w", dProtErr)
			}
			sb.ProtectedPaths = append(sb.ProtectedPaths, daemonProtected...)
		}
		sb.OptionalDenyRead = append(sb.OptionalDenyRead, codingtools.DuraRuntimeDenyReadPaths(d.cfg.HomeDir, d.cfg.DataDir)...)

		built, buildErr := sandboxfactory.Build(ctx, sandboxfactory.Config{
			Policy: sb,
			Names:  []string{"bash"},
			Runner: d.loopSandboxRunnerFactory(),
		})
		if buildErr != nil {
			return false, "", fmt.Errorf("build verify_cmd sandbox: %w", buildErr)
		}
		backend = built.Backend
		defer func() {
			if closeErr := backend.Close(); closeErr != nil {
				d.recordPersistError(context.WithoutCancel(ctx), "loops", "CloseVerifyBackend", loop.SessionID, closeErr, map[string]any{"loopId": loop.ID})
			}
		}()
		if built.ReadOnlySandboxUnavailable {
			return false, "", fmt.Errorf("%w: read-only sandbox unavailable for verify_cmd", codingtools.ErrSandboxUnavailable)
		}

	case policy.SandboxDangerFullAccess:
		var buildErr error
		backend, buildErr = codingtools.NewRestrictedHostBackend(cwd, false)
		if buildErr != nil {
			return false, "", fmt.Errorf("build host verify_cmd backend: %w", buildErr)
		}
		defer func() {
			if closeErr := backend.Close(); closeErr != nil {
				d.recordPersistError(context.WithoutCancel(ctx), "loops", "CloseVerifyBackend", loop.SessionID, closeErr, map[string]any{"loopId": loop.ID})
			}
		}()

	default:
		return false, "", fmt.Errorf("unsupported verify_cmd sandbox mode %q", mode)
	}

	res, runErr := backend.RunCommand(ctx, loop.VerifyCmd, defaultLoopVerifyTimeout, nil)
	if runErr != nil {
		return false, "", fmt.Errorf("execute verify_cmd: %w", runErr)
	}
	if !res.TimedOut && !res.Canceled && res.Interrupted == nil && res.ExitObserved && res.ExitCode == 0 {
		return true, "", nil
	}

	var statusLine string
	switch {
	case res.TimedOut:
		statusLine = "verify_cmd timed out"
	case res.Canceled:
		statusLine = "verify_cmd canceled"
	case res.Interrupted != nil:
		statusLine = fmt.Sprintf("verify_cmd interrupted: %v", res.Interrupted)
	case !res.ExitObserved:
		statusLine = "verify_cmd exited without observable exit code"
	default:
		statusLine = fmt.Sprintf("verify_cmd exited with code %d", res.ExitCode)
	}

	combined := statusLine
	if strings.TrimSpace(res.Output) != "" {
		combined = statusLine + "\n" + res.Output
	}
	return false, truncateHeadTailUTF8(combined, maxVerifyOutputBytes, verifyHeadBytes, verifyTailBytes), nil
}

// truncateHeadTailUTF8 bounds s to at most maxBytes while preserving valid UTF-8
// rune boundaries across the leading head and trailing tail slices.
func truncateHeadTailUTF8(s string, maxBytes, headBytes, tailBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= len(verifyOmitMarker) {
		return truncateUTF8(s, maxBytes)
	}
	if headBytes+tailBytes+len(verifyOmitMarker) > maxBytes {
		avail := maxBytes - len(verifyOmitMarker)
		headBytes = avail / 4
		tailBytes = avail - headBytes
	}
	headEnd := headBytes
	if headEnd > len(s) {
		headEnd = len(s)
	}
	for headEnd > 0 && !utf8.RuneStart(s[headEnd]) {
		headEnd--
	}
	tailStart := len(s) - tailBytes
	if tailStart < headEnd {
		tailStart = headEnd
	}
	for tailStart < len(s) && !utf8.RuneStart(s[tailStart]) {
		tailStart++
	}
	return s[:headEnd] + verifyOmitMarker + s[tailStart:]
}
