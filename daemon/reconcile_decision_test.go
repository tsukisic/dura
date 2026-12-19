package daemon

import (
	"errors"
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
	got, pol, ok := d.reconcilePendingModeSwitch(ctx, run, SafetyCheckResult{MatchedCandidate: "pending"}, nil, pending)
	if !ok || pol != pending || !hasPendingPolicySwitch(run) {
		t.Fatal("policy-only switch did not promote pending policy")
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
