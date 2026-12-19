package daemon

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/policy"
)

func TestDecideReconcileAction(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	acp := SupervisedRun{State: RunStateActive, Source: "acp", ActiveAttemptKey: "turn"}
	interactive := acp
	interactive.ApprovalMode = " ASK "
	queue := acp
	queue.Source = "queue"
	terminal := SupervisedRun{State: RunStateCompleted}
	due := SupervisedRun{State: RunStateBackoff, NextRetryAt: formatTS(now)}
	future := SupervisedRun{State: RunStateBackoff, NextRetryAt: formatTS(now.Add(time.Second))}
	queued := []durable.TurnSubmission{
		{ConversationID: durable.RootConversationID, Kind: durable.SubmissionKindInput, Status: durable.SubmissionQueued},
		{ConversationID: durable.RootConversationID, IsPrimary: true, TurnKey: "turn", Status: durable.SubmissionCompleted},
	}
	for _, tc := range []struct {
		name string
		in   reconcileDecisionInput
		want reconcileAction
	}{
		{"queued ACP", reconcileDecisionInput{run: acp, submissions: queued}, reconcileActionResumeLiveForeground},
		{"queued ACP before background", reconcileDecisionInput{run: acp, submissions: queued, hasLiveTasks: true}, reconcileActionResumeLiveForeground},
		{"queued ACP needs client", reconcileDecisionInput{run: interactive, submissions: queued}, reconcileActionParkForACPClient},
		{"queued without primary", reconcileDecisionInput{run: acp, submissions: queued[:1]}, reconcileActionClassifySettled},
		{"interactive root", reconcileDecisionInput{run: interactive, hasLiveRoot: true, hasLiveTasks: true}, reconcileActionParkForACPClient},
		{"aborted root", reconcileDecisionInput{run: interactive, hasLiveRoot: true, hasLiveTasks: true, rootAborted: true}, reconcileActionResumeLiveForeground},
		{"detached", reconcileDecisionInput{run: terminal, terminalBgOnly: true, hasLiveTasks: true}, reconcileActionResumeDetachedBackground},
		{"terminal state unreadable", reconcileDecisionInput{run: terminal, hasLiveTasks: true, stateErr: errors.New("read")}, reconcileActionNoop},
		{"live background", reconcileDecisionInput{run: acp, hasLiveTasks: true}, reconcileActionResumeLiveBackgroundOnly},
		{"queue missing primary", reconcileDecisionInput{run: queue, hasLiveTasks: true}, reconcileActionSkipUnadmittedQueueBackground},
		{"queue admitted", reconcileDecisionInput{run: queue, hasLiveTasks: true, submissions: queued[1:]}, reconcileActionResumeLiveBackgroundOnly},
		{"future retry", reconcileDecisionInput{run: future}, reconcileActionWaitBackoff},
		{"future retry with background", reconcileDecisionInput{run: future, hasLiveTasks: true}, reconcileActionWaitBackoff},
		{"due retry", reconcileDecisionInput{run: due}, reconcileActionRetryBackoff},
		{"due retry with background", reconcileDecisionInput{run: due, hasLiveTasks: true}, reconcileActionRetryBackoff},
		{"due retry with root", reconcileDecisionInput{run: due, hasLiveTasks: true, hasLiveRoot: true}, reconcileActionResumeLiveForeground},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.in.now = now
			if got := decideReconcileAction(tc.in); got != tc.want {
				t.Fatalf("action=%d want %d", got, tc.want)
			}
		})
	}
}

func TestReconcilePendingPolicyOnly(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	d, _, run := newTurnReconcileFixture(t)
	run.ActiveExecMode = "workspace-write"
	run.ActiveSandboxPolicyJSON = "{}"
	run.PendingPolicyJSON = `{"agentsEnabled":true}`
	ctx := t.Context()
	if err := d.store.UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	if err := d.store.BeginModeSwitchPendingWithPolicy(ctx, run.SessionID, "", "", run.PendingPolicyJSON); err != nil {
		t.Fatal(err)
	}
	pending := &policy.EffectivePolicy{}
	got, pol, err := d.reconcilePendingModeSwitch(ctx, "supervisor", run, SafetyCheckResult{MatchedCandidate: "pending"}, nil, pending)
	if err != nil || pol != pending || !hasPendingPolicySwitch(run) {
		t.Fatalf("policy-only switch did not promote pending policy: err=%v pol=%v", err, pol)
	}
	saved, found, err := d.store.GetSupervisedRun(ctx, run.SessionID)
	if err != nil || !found {
		t.Fatalf("read run: found=%t err=%v", found, err)
	}
	for name, r := range map[string]SupervisedRun{"returned": got, "stored": saved} {
		if r.ActiveExecMode != run.ActiveExecMode || r.ActiveSandboxPolicyJSON != run.ActiveSandboxPolicyJSON || r.ActivePolicyJSON != run.PendingPolicyJSON || r.PolicySnapshotVersion != policy.PolicySnapshotVersion || hasPendingPolicySwitch(r) || r.PendingSandboxPolicyJSON != "" {
			t.Errorf("%s run: %+v", name, r)
		}
	}
}

func TestReconcilePendingModeSwitchRollbackAndErrors(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	d, _, run := newTurnReconcileFixture(t)
	run.ActiveExecMode = "workspace-write"
	run.ActiveSandboxPolicyJSON = `{"active":true}`
	run.ActivePolicyJSON = `{"agentsEnabled":false}`
	run.PendingExecMode = "danger-full-access"
	run.PendingSandboxPolicyJSON = `{"pending":true}`
	run.PendingPolicyJSON = `{"agentsEnabled":true}`
	ctx := t.Context()
	if err := d.store.UpsertSupervisedRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	if err := d.store.BeginModeSwitchPendingWithPolicy(ctx, run.SessionID, run.PendingExecMode, run.PendingSandboxPolicyJSON, run.PendingPolicyJSON); err != nil {
		t.Fatal(err)
	}

	activePol := &policy.EffectivePolicy{}
	pendingPol := &policy.EffectivePolicy{}
	got, pol, err := d.reconcilePendingModeSwitch(ctx, "acp", run, SafetyCheckResult{MatchedCandidate: "active"}, activePol, pendingPol)
	if err != nil {
		t.Fatalf("rollback returned error: %v", err)
	}
	if pol != activePol {
		t.Fatalf("rollback replaced activePol: got=%p want=%p", pol, activePol)
	}
	saved, found, err := d.store.GetSupervisedRun(ctx, run.SessionID)
	if err != nil || !found {
		t.Fatalf("read run: found=%t err=%v", found, err)
	}
	for name, r := range map[string]SupervisedRun{"returned": got, "stored": saved} {
		if r.ActiveExecMode != run.ActiveExecMode || r.ActiveSandboxPolicyJSON != run.ActiveSandboxPolicyJSON || r.ActivePolicyJSON != run.ActivePolicyJSON || hasPendingPolicySwitch(r) || r.PendingSandboxPolicyJSON != "" {
			t.Errorf("%s run after rollback: %+v", name, r)
		}
	}

	if _, err := d.store.db.ExecContext(ctx, `
		CREATE TRIGGER fail_mode_switch BEFORE UPDATE ON supervised_runs
		BEGIN
			SELECT RAISE(ABORT, 'mode switch blocked');
		END;
	`); err != nil {
		t.Fatal(err)
	}
	gotCommit, polCommit, commitErr := d.reconcilePendingModeSwitch(ctx, "acp", run, SafetyCheckResult{MatchedCandidate: "pending"}, activePol, pendingPol)
	if commitErr == nil || !strings.Contains(commitErr.Error(), "reconcile pending policy switch") {
		t.Fatalf("commit error = %v, want wrapped reconcile pending policy switch", commitErr)
	}
	if polCommit != activePol || gotCommit.PendingExecMode != run.PendingExecMode || gotCommit.ActiveExecMode != run.ActiveExecMode {
		t.Fatalf("commit error mutated state: pol=%p run=%+v", polCommit, gotCommit)
	}

	gotRollback, polRollback, rollbackErr := d.reconcilePendingModeSwitch(ctx, "supervisor", run, SafetyCheckResult{MatchedCandidate: "active"}, activePol, pendingPol)
	if rollbackErr == nil || !strings.Contains(rollbackErr.Error(), "rollback pending policy switch") {
		t.Fatalf("rollback error = %v, want wrapped rollback pending policy switch", rollbackErr)
	}
	if polRollback != activePol || gotRollback.PendingExecMode != run.PendingExecMode || gotRollback.ActiveExecMode != run.ActiveExecMode {
		t.Fatalf("rollback error mutated state: pol=%p run=%+v", polRollback, gotRollback)
	}

	acpEvents, err := d.store.ListDaemonEvents(ctx, 10, "acp")
	if err != nil || len(acpEvents) == 0 || !strings.Contains(acpEvents[len(acpEvents)-1].Message, "CommitModeSwitchPending") {
		t.Fatalf("acp persist error event missing: err=%v events=%+v", err, acpEvents)
	}
	supEvents, err := d.store.ListDaemonEvents(ctx, 10, "supervisor")
	if err != nil || len(supEvents) == 0 || !strings.Contains(supEvents[len(supEvents)-1].Message, "RollbackModeSwitchPending") {
		t.Fatalf("supervisor persist error event missing: err=%v events=%+v", err, supEvents)
	}
}
