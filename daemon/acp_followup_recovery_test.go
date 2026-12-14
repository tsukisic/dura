package daemon_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type followUpBarrierFactory struct {
	*daemon.StandardSessionFactory
	committed chan struct{}
	release   chan struct{}
}

func (f followUpBarrierFactory) OpenSession(ctx context.Context, params daemon.SessionOpenParams) (daemon.ManagedSession, error) {
	session, err := f.StandardSessionFactory.OpenSession(ctx, params)
	if err != nil {
		return nil, err
	}
	return followUpBarrierSession{ManagedSession: session, committed: f.committed, release: f.release}, nil
}

type followUpBarrierSession struct {
	daemon.ManagedSession
	committed chan struct{}
	release   chan struct{}
}

func (s followUpBarrierSession) FollowUpMessage(msg agent.Message) error {
	if err := s.ManagedSession.(interface{ FollowUpMessage(agent.Message) error }).FollowUpMessage(msg); err != nil {
		return err
	}
	close(s.committed)
	<-s.release
	return nil
}

func (s followUpBarrierSession) ResumeWithQueuedTurn(ctx context.Context, beforeDrive func(context.Context, string) error) error {
	return s.ManagedSession.(interface {
		ResumeWithQueuedTurn(context.Context, func(context.Context, string) error) error
	}).ResumeWithQueuedTurn(ctx, beforeDrive)
}

func TestACPFollowUpKeepsOwnSupervisedReceiptAcrossRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	root := shortTempDir(t)
	home := t.TempDir()
	dataDir := filepath.Join(root, "data")
	t.Setenv("HOME", home)
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", t.TempDir())
	// Follow-up recovery tests unattended turn adoption without an interactive
	// ACP client bridge; configure approvalMode=auto via user settings.
	if err := os.WriteFile(filepath.Join(home, "settings.json"), []byte(`{"approvalMode":"auto"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	committed, returnFollowUp := make(chan struct{}), make(chan struct{})
	defer close(returnFollowUp)
	prov := &cwScriptedProvider{cw: 128000, fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
		switch lastPromptText(req) {
		case "first":
			close(entered)
			select {
			case <-release:
				return textReply("answer A"), nil
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
		case "second":
			return toolCallReply("gate-B", "test_gate", map[string]any{}), nil
		default:
			return textReply("answer B"), nil
		}
	}}
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "test_gate"},
		Run: func(_ context.Context, invocation durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if invocation.Wake == nil {
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"continue"}}}, nil
			}
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{
				Output: []agent.Block{{Type: "text", Text: "finished gate B"}},
			}}, nil
		},
	}
	newDaemon := func() *daemon.Daemon {
		t.Helper()
		factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
			HomeDir: home, Provider: prov, Model: "test-model", DefaultSandboxMode: "danger-full-access",
			ExtraTools: []agent.Tool{tool},
		})
		d, err := daemon.Start(ctx, daemon.Config{
			DataDir: dataDir, HomeDir: home, DefaultCWD: root, Model: "test-model", DefaultSandboxMode: "danger-full-access",
			SessionFactory: followUpBarrierFactory{factory, committed, returnFollowUp}, DisableMemoryLoops: true, TickInterval: time.Hour,
		})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}

	first := newDaemon()
	t.Cleanup(func() {
		if err := first.Close(); err != nil {
			t.Error(err)
		}
	})
	backend := first.Registry().NewConnBackend()
	handle, err := backend.CreateSession(ctx, acp.CreateSessionRequest{CWD: root})
	if err != nil {
		t.Fatal(err)
	}
	text := func(value string) agent.Message {
		return agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: value}}}
	}
	promptDone := make(chan error, 1)
	go func() { promptDone <- handle.Prompt(ctx, text("first")) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	initial, _, err := first.Store().GetSupervisedRun(ctx, handle.ID())
	if err != nil {
		t.Fatal(err)
	}
	followUpDone := make(chan error, 1)
	go func() { followUpDone <- handle.(acp.FollowUpQueuer).FollowUp(ctx, text("second")) }()
	select {
	case <-committed:
	case err := <-followUpDone:
		t.Fatalf("enqueue before commit: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(release)
	select {
	case err := <-promptDone:
		if !errors.Is(err, sdk.ErrSessionParked) {
			t.Fatalf("follow-up result = %v, want parked while enqueue caller is still blocked", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	parked, _, err := first.Store().GetSupervisedRun(ctx, handle.ID())
	if err != nil || parked.State != daemon.RunStateParked || parked.ActiveAttemptKey == "" || parked.ActiveAttemptKey == initial.ActiveAttemptKey {
		t.Fatalf("follow-up mirror = %s/%q, first key=%q, err=%v", parked.State, parked.ActiveAttemptKey, initial.ActiveAttemptKey, err)
	}
	checkReceipts := func(wantB durable.SubmissionStatus) {
		t.Helper()
		raw, err := durable.ReadRawSnapshot(ctx, parked.SessionDB)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]durable.TurnSubmission{}
		for _, sub := range raw.Submissions {
			if sub.IsPrimary && sub.ConversationID == durable.RootConversationID {
				got[sub.TurnKey] = sub
			}
		}
		a, b := got[initial.ActiveAttemptKey], got[parked.ActiveAttemptKey]
		if len(got) != 2 || a.GenerationID == b.GenerationID || a.Status != durable.SubmissionCompleted || b.Status != wantB {
			t.Fatalf("primary receipts: A=%+v B=%+v, want completed/%s", a, b, wantB)
		}
	}
	checkReceipts(durable.SubmissionRunning)
	if err := backend.CloseSessionForConn(ctx, handle.ID()); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after the follow-up committed in the session DB but
	// before daemon.db learned about its primary receipt.
	if err := first.Store().UpsertSupervisedRun(ctx, initial); err != nil {
		t.Fatal(err)
	}
	if err := first.Store().TransitionTerminal(ctx, handle.ID(), daemon.RunStateCompleted, "", ""); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second := newDaemon()
	t.Cleanup(func() {
		if err := second.Close(); err != nil {
			t.Error(err)
		}
	})
	waitForCondition(t, 3*time.Second, "follow-up adoption", func() bool {
		run, _, err := second.Store().GetSupervisedRun(ctx, handle.ID())
		return err == nil && run.State == daemon.RunStateParked && run.ActiveAttemptKey == parked.ActiveAttemptKey
	})
	reconnected := second.Registry().NewConnBackend()
	resumed, err := reconnected.OpenSession(ctx, acp.OpenSessionRequest{SessionID: handle.ID(), CWD: root})
	if err != nil {
		t.Fatal(err)
	}
	resumer := resumed.(acp.TaskResumer)
	tasks, err := resumer.Tasks(ctx)
	if err != nil || len(tasks.Tasks) != 1 {
		t.Fatalf("follow-up tasks = %+v, err=%v", tasks, err)
	}
	if result, err := resumer.SignalTask(ctx, tasks.Tasks[0].TaskID, "continue", json.RawMessage("true")); err != nil || result != "delivered" {
		t.Fatalf("signal result = %q, err=%v", result, err)
	}
	if err := resumer.ResumeTurn(ctx); err != nil {
		t.Fatal(err)
	}
	checkReceipts(durable.SubmissionCompleted)
	final, _, err := second.Store().GetSupervisedRun(ctx, handle.ID())
	if err != nil || final.State != daemon.RunStateCompleted || final.ActiveAttemptKey != parked.ActiveAttemptKey {
		t.Fatalf("settled follow-up = %s/%q, err=%v", final.State, final.ActiveAttemptKey, err)
	}
}
