package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/transcript"
)

type terminalRecoveryProvider func(context.Context, agent.Request) (agent.Reply, error)

func (provider terminalRecoveryProvider) Stream(
	ctx context.Context, request agent.Request, _ func(agent.Block) error,
) (agent.Reply, error) {
	return provider(ctx, request)
}

func TestTerminalGenerationRecovery(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, tc := range []struct {
		task   durable.TaskStatus
		status durable.SubmissionStatus
		reason string
	}{
		{durable.Faulted, durable.SubmissionFailed, "generation crashed"},
		{durable.Canceled, durable.SubmissionCanceled, "stop requested"},
		{durable.Failed, durable.SubmissionFailed, modelRetryCanceled},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "session.sqlite")
			id := seedTerminalGeneration(t, ctx, path, tc.task, tc.reason)

			var requests []agent.Request
			config := sdk.Config{Model: "test", Provider: whiteboxProvider(
				func(_ context.Context, request agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
					requests = append(requests, request)
					return agent.Reply{
						Content: []agent.Block{{Type: "text", Text: "continued"}}, StopReason: "stop",
					}, nil
				},
			)}
			s, err := Open(ctx, path, config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			})
			task, err := s.rt.GetTask(ctx, id)
			if err != nil || task.Status != tc.task || task.Error != tc.reason {
				t.Fatalf("reopened task = %+v, %v", task, err)
			}
			sub, active, found, err := ReadTurn(ctx, path, durable.RootConversationID, "seed")
			if err != nil || !found || sub.GenerationID != id || sub.Status != string(tc.status) ||
				sub.Error != tc.reason || sub.Summary != "partial answer" || active != 0 || s.HasPending() {
				t.Fatalf("reopened turn = %+v, active=%d, found=%t, %v", sub, active, found, err)
			}
			state, err := s.readTaskState(ctx)
			wantQueued := 1
			if tc.task == durable.Canceled {
				wantQueued = 0
			}
			if err != nil || state.Aborted || len(state.Inbox) != 2*wantQueued {
				t.Fatalf("settled queues = %+v, %v", state, err)
			}
			progress, err := s.Progress(ctx)
			if err != nil || (progress.RunFailure != nil) != (tc.task == durable.Faulted) {
				t.Fatalf("reopened progress = %+v, %v", progress, err)
			}
			if _, err := s.Queue(ctx, true); err != nil {
				t.Fatal(err)
			}
			checkRecoveredToolPair(t, s.Messages())
			if err := s.Prompt(ctx, "new prompt"); err != nil {
				t.Fatal(err)
			}
			if len(requests) != 1 || len(requests[0].Messages) != 5 {
				t.Fatalf("continuation requests = %+v", requests)
			}
			checkRecoveredToolPair(t, requests[0].Messages[:4])
		})
	}
}

func checkRecoveredToolPair(t *testing.T, messages []agent.Message) {
	t.Helper()
	if len(messages) != 4 || messages[1].Role != "assistant" ||
		messages[2].Role != "tool" || messages[2].ToolCallID != "first" || messages[2].IsError ||
		messages[2].Content[0].Text != "recorded result" ||
		messages[3].Role != "tool" || messages[3].ToolCallID != "second" || !messages[3].IsError {
		t.Fatalf("recovered messages = %+v", messages)
	}
}

func seedTerminalGeneration(t *testing.T, ctx context.Context, path string, status durable.TaskStatus, reason string) durable.TaskID {
	t.Helper()
	rt, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rt.Close(); err != nil {
			t.Error(err)
		}
	}()
	s := &Session{rt: rt, lifeCtx: ctx}
	err = rt.Register(durable.TaskDefinition{
		Kind: generationKind, Version: schemaVersion, InitialPhase: phaseToolTasks,
		Phases: map[string]durable.PhaseFunc{
			phaseToolTasks: func(context.Context, *durable.TaskContext) error { return errors.New(reason) },
		},
		Abort: abortGeneration, OnTerminal: s.settleGenerationTx,
	})
	if err != nil {
		t.Fatal(err)
	}
	var id durable.TaskID
	if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		var state persistedState
		for _, mode := range []inboxMode{inboxSteer, inboxFollowUp} {
			if err := enqueueInput(tx, durable.RootConversationID, &state, mode, QueuedMessage{
				Message: textMessage("user", "queued "+string(mode)),
			}); err != nil {
				return err
			}
		}
		sub, err := s.admitSubmission(tx, &state, admission{
			submission: durable.TurnSubmission{ConversationID: durable.RootConversationID, TurnKey: "seed"},
			entries:    []transcript.Entry{transcript.MessageEntry(textMessage("user", "original prompt"))},
		})
		id = sub.GenerationID
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		for _, message := range []agent.Message{
			{Role: "assistant", Content: []agent.Block{
				{Type: "text", Text: "partial answer"},
				{Type: "tool_call", ID: "first", Name: "effect", Arguments: json.RawMessage(`{}`)},
				{Type: "tool_call", ID: "second", Name: "effect", Arguments: json.RawMessage(`{}`)},
			}},
			{Role: "tool", ToolCallID: "first", Content: []agent.Block{{Type: "text", Text: "recorded result"}}},
		} {
			entry := transcript.MessageEntry(message)
			if err := appendEntry(tx, &state, &entry); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if status != durable.Faulted {
		if err := rt.Cancel(ctx, id, reason); err != nil {
			t.Fatal(err)
		}
	}
	if err := rt.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestChildFaultSettlementRollsBackSignalAndLease(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dir := t.TempDir()
	path := filepath.Join(dir, "child.sqlite")
	resolveErr := errors.New("child provider unavailable")
	callbackErr := errors.New("reject child settlement")
	reject := true
	notified := make(chan durable.TurnSubmission, 2)
	s, err := OpenWithOptions(ctx, path, sdk.Config{
		Model: "test",
		Provider: terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
			return agent.Reply{}, errors.New("unexpected root provider call")
		}),
	}, Options{
		ChildResolver: func(context.Context, *Session, string) (ChildSpec, error) {
			return ChildSpec{}, resolveErr
		},
		OnChildSettleTx: func(tx *durable.Tx, sub durable.TurnSubmission, _ string) error {
			if err := tx.DeleteWriteLeasesByConversation(sub.ConversationID); err != nil {
				return err
			}
			if reject {
				return callbackErr
			}
			return nil
		},
		OnChildSettled: func(sub durable.TurnSubmission, _ string) { notified <- sub },
		Tasks: []durable.TaskDefinition{{
			Kind: "external-waiter", Version: 1, InitialPhase: "park",
			Phases: map[string]durable.PhaseFunc{
				"park": func(ctx context.Context, task *durable.TaskContext) error {
					return task.Commit(ctx, func(tx *durable.Tx) error {
						return tx.Sleep("park", nil, time.Time{}, "unrelated-wake")
					})
				},
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	req := ChildTurnRequest{ConversationID: "child", TurnKey: "child-turn", Prompt: "fault",
		NotifyKey: "child-done"}
	var id durable.TaskID
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		// The waiter stays parked so the test can inspect the committed signal.
		waiter, err := tx.Submit(durable.Submission{Kind: "external-waiter", Version: 1})
		if err != nil {
			return err
		}
		req.NotifyTaskID = waiter
		receipt, err := s.SubmitChildTurnTx(tx, req)
		if err != nil {
			return err
		}
		id = receipt.Submission.GenerationID
		return tx.PutWriteLease(durable.WriteLease{
			LeaseKey: "child-lease", ConversationID: req.ConversationID, TaskID: id, Path: dir,
		})
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.rt.RunUntilIdle(ctx); !errors.Is(err, callbackErr) {
		t.Fatalf("rejected settlement: %v", err)
	}
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		task, err := tx.GetTask(id)
		if err != nil {
			return err
		}
		state, err := readStateConv(tx, req.ConversationID)
		if err != nil {
			return err
		}
		sub, err := tx.SubmissionByGeneration(id)
		if err != nil {
			return err
		}
		leases, err := tx.ListWriteLeases()
		if err != nil {
			return err
		}
		signal, _, err := tx.ReadSignal(req.NotifyTaskID, req.NotifyKey)
		if err != nil {
			return err
		}
		if task.Status.Terminal() || state.Active != id || sub.Status != durable.SubmissionRunning ||
			len(leases) != 1 || signal != "" || len(notified) != 0 {
			t.Errorf("rollback task=%+v active=%d submission=%+v leases=%+v signal=%q callbacks=%d",
				task, state.Active, sub, leases, signal, len(notified))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	reject = false
	if err := s.rt.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case sub := <-notified:
		if sub.GenerationID != id || sub.Status != durable.SubmissionFailed || sub.Error != resolveErr.Error() {
			t.Fatalf("terminal callback = %+v", sub)
		}
	default:
		t.Fatal("missing terminal callback")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Open SQLite directly so Session startup cannot remove a stale lease.
	rt, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		task, err := tx.GetTask(id)
		if err != nil {
			return err
		}
		state, err := readStateConv(tx, req.ConversationID)
		if err != nil {
			return err
		}
		sub, err := tx.SubmissionByGeneration(id)
		if err != nil {
			return err
		}
		leases, err := tx.ListWriteLeases()
		if err != nil {
			return err
		}
		signal, raw, err := tx.ReadSignal(req.NotifyTaskID, req.NotifyKey)
		if err != nil {
			return err
		}
		var result durable.SubmissionSettled
		if err := json.Unmarshal(raw, &result); err != nil {
			return err
		}
		if task.Status != durable.Faulted || state.Active != 0 || sub.Status != durable.SubmissionFailed ||
			len(leases) != 0 || signal != "delivered" || result.GenerationID != id ||
			result.Status != sub.Status || result.Error != task.Error || len(notified) != 0 {
			t.Errorf("reopened task=%+v active=%d submission=%+v leases=%+v signal=%q:%+v extra callbacks=%d",
				task, state.Active, sub, leases, signal, result, len(notified))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestRetryAndQueueAllUseNativeSubmissionsAfterReopen(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "turns.sqlite")
	var calls int
	config := sdk.Config{Model: "test", Provider: terminalRecoveryProvider(
		func(_ context.Context, request agent.Request) (agent.Reply, error) {
			calls++
			switch calls {
			case 1:
				return agent.Reply{}, errors.New("first attempt failed")
			case 2:
				if len(request.Messages) != 1 || request.Messages[0].Content[0].Text != "original" {
					t.Errorf("retry messages: %+v", request.Messages)
				}
			case 3:
				return agent.Reply{}, errors.New("leave previously queued items pending")
			case 4:
				tail := request.Messages[len(request.Messages)-2:]
				if tail[0].Content[0].Text != "queue one" || tail[1].Content[0].Text != "queue two" {
					t.Errorf("queue order: %+v", tail)
				}
			}
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "answer"}}, StopReason: "stop"}, nil
		},
	)}
	var hookEvents []BeforePromptEvent
	opts := Options{Hooks: HookFuncs{OnBeforePrompt: func(_ context.Context, event BeforePromptEvent) (BeforePromptResult, error) {
		hookEvents = append(hookEvents, event)
		return BeforePromptResult{}, nil
	}}}
	s, err := OpenWithOptions(ctx, path, config, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	base, err := s.PromptWithKey(ctx, "base", "original")
	if err != nil || base.Status != "failed" {
		t.Fatalf("base outcome = %+v, %v", base, err)
	}
	if err := s.RetryFailedTurn(ctx, "base", "retry"); err != nil {
		t.Fatal(err)
	}
	if err := s.Controls().SetQueueMode(false, sdk.QueueAll); err != nil {
		t.Fatal(err)
	}
	for _, prompt := range []string{"queue one", "queue two"} {
		if err := s.FollowUpKeep(textMessage("user", prompt)); err != nil {
			t.Fatal(err)
		}
	}
	// The queued rows predate this prompt, but their generation starts after it.
	later, err := s.PromptWithKey(ctx, "later", "later prompt")
	if err != nil || later.Status != "failed" {
		t.Fatalf("later outcome: %+v, %v", later, err)
	}
	if err := s.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithOptions(ctx, path, config, opts)
	if err != nil {
		t.Fatal(err)
	}
	s = reopened
	if err := s.RetryFailedTurn(ctx, "base", "retry"); err != nil || calls != 4 {
		t.Fatalf("replay retry: provider calls=%d, %v", calls, err)
	}
	if len(hookEvents) != 4 || hookEvents[0].EventID != base.UserEntryID ||
		hookEvents[1].EventID != later.UserEntryID || hookEvents[2].Prompt != "queue one" || hookEvents[3].Prompt != "queue two" {
		t.Fatalf("hooks should route the original and each queued item once: %+v", hookEvents)
	}
	var latestGeneration durable.TaskID
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		retry, err := tx.SubmissionByKey(durable.RootConversationID, "retry")
		if err != nil {
			return err
		}
		queued, err := tx.LatestSubmission(durable.RootConversationID)
		if err != nil {
			return err
		}
		latestGeneration = queued.GenerationID
		laterSubmission, err := tx.SubmissionByKey(durable.RootConversationID, "later")
		if err != nil {
			return err
		}
		group, err := tx.GenerationSubmissions(queued.GenerationID)
		if err != nil {
			return err
		}
		if len(group) != 2 || group[0].IsPrimary || !group[1].IsPrimary || group[1].ID != queued.ID {
			t.Fatalf("QueueAll receipts: %+v", group)
		}
		for i, sub := range group {
			if sub.Status != durable.SubmissionCompleted || sub.CommitSeq != queued.CommitSeq || sub.ID >= laterSubmission.ID ||
				sub.UserEntryID != hookEvents[i+2].EventID || sub.PlacedEntryID != sub.UserEntryID ||
				!sub.Routed || sub.AnswerEntryID != queued.AnswerEntryID || sub.AnswerEntryID == "" {
				t.Fatalf("QueueAll settlement: %+v", sub)
			}
		}
		user, err := tx.EntryByID(durable.RootConversationID, queued.UserEntryID)
		if err != nil {
			return err
		}
		entry, err := decodeEntry(user)
		if err != nil {
			return err
		}
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if retry.Status != durable.SubmissionCompleted || retry.UserEntryID != base.UserEntryID ||
			retry.Kind != durable.SubmissionKindContinue || retry.SourceEntryID != base.UserEntryID || retry.PlacedEntryID != "" || !retry.Routed ||
			retry.InputHash != hashTurnPrompt("original") || queued.Status != durable.SubmissionCompleted ||
			queued.TurnKey == "retry" || queued.InputHash == "" || entry.Message.Content[0].Text != "queue two" ||
			state.Active != 0 || len(state.Inbox) != 0 {
			t.Errorf("retry=%+v queued=%+v last user=%+v active=%d follow-ups=%d",
				retry, queued, entry.Message, state.Active, len(state.Inbox))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := durable.ReadRecentConversationSnapshot(ctx, path, durable.RootConversationID, func(view durable.ConversationSnapshot) error {
		if len(view.Submissions) != 2 || view.Submissions[0].TurnKey != "later" ||
			view.Submissions[1].GenerationID != latestGeneration {
			return fmt.Errorf("recent generation receipts: %+v", view.Submissions)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	fullSnap, err := InspectSnapshot(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	recentSnap, err := InspectRecentConversationSnapshot(ctx, path, durable.RootConversationID)
	if err != nil {
		t.Fatal(err)
	}
	var latestKey string
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		sub, err := tx.LatestSubmission(durable.RootConversationID)
		latestKey = sub.TurnKey
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if fullSnap.LatestTurnKey != latestKey || recentSnap.LatestTurnKey != latestKey || fullSnap.LatestTurnKey == "later" {
		t.Fatalf("LatestTurnKey mismatch: full=%q recent=%q latest=%q", fullSnap.LatestTurnKey, recentSnap.LatestTurnKey, latestKey)
	}
}

func TestKeyedParkedAbortReplaysCommittedCancellation(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "park.sqlite")
	var calls int
	tool := durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "park"},
		Run: func(context.Context, durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"continue"}}}, nil
		},
	}
	cfg := sdk.Config{Model: "test", Tools: []agent.Tool{tool}, Provider: terminalRecoveryProvider(
		func(context.Context, agent.Request) (agent.Reply, error) {
			calls++
			return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
				Type: "tool_call", ID: "parked-call", Name: "park", Arguments: json.RawMessage(`{}`),
			}}}, nil
		},
	)}
	s, err := Open(ctx, path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	parked, err := s.PromptWithKey(ctx, "parked", "cancel me")
	if !errors.Is(err, durabletool.ErrSessionParked) {
		t.Fatalf("parked outcome = %+v, %v", parked, err)
	}
	s.Abort()
	if err := s.rt.RunForegroundUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	turn, active, found, err := ReadTurn(ctx, path, durable.RootConversationID, "parked")
	if err != nil || !found || turn.Status != "canceled" || active != 0 || turn.GenerationID != parked.GenerationID {
		t.Fatalf("turn before foreground retirement = %+v, active=%d, found=%t, %v", turn, active, found, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(ctx, path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	s = reopened
	replayed, err := s.PromptWithKey(ctx, "parked", "cancel me")
	if err != nil || replayed.Status != "canceled" || replayed.GenerationID != parked.GenerationID ||
		replayed.UserEntryID != parked.UserEntryID || calls != 1 || s.HasPending() {
		t.Fatalf("replay = %+v, calls=%d pending=%t, %v", replayed, calls, s.HasPending(), err)
	}
	messages := s.Messages()
	if len(messages) != 3 || messages[2].Role != "tool" || messages[2].ToolCallID != "parked-call" {
		t.Fatalf("reopened tool exchange = %+v", messages)
	}
}

func TestRetryRejectsSamePromptFromAnotherTurn(t *testing.T) {
	for _, park := range []bool{false, true} {
		name := "completed"
		if park {
			name = "running"
		}
		t.Run(name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			ctx := t.Context()
			calls := 0
			cfg := sdk.Config{
				Model: "test",
				Tools: []agent.Tool{durabletool.ToolRegistration{
					Definition: agent.ToolSpec{Name: "park"},
					Run: func(context.Context, durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
						return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"continue"}}}, nil
					},
				}},
				Provider: terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
					calls++
					switch {
					case calls == 1:
						return agent.Reply{}, errors.New("first attempt failed")
					case calls == 2 && park:
						return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
							Type: "tool_call", ID: "park", Name: "park", Arguments: json.RawMessage(`{}`),
						}}}, nil
					default:
						return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "answer"}}}, nil
					}
				}),
			}
			s, err := Open(ctx, filepath.Join(t.TempDir(), "retry.sqlite"), cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			})
			base, err := s.PromptWithKey(ctx, "base", "same prompt")
			if err != nil || base.Status != "failed" {
				t.Fatalf("base = %+v, %v", base, err)
			}
			other, err := s.PromptWithKey(ctx, "other", "same prompt")
			if park && !errors.Is(err, durabletool.ErrSessionParked) || !park && (err != nil || other.Status != "completed") {
				t.Fatalf("other = %+v, %v", other, err)
			}
			if err := s.RetryFailedTurn(ctx, "base", "other"); !errors.Is(err, durable.ErrConflict) || calls != 2 {
				t.Fatalf("retry of a different submission = %v, model calls=%d", err, calls)
			}
		})
	}
}

func TestSubmissionSummaryRejectsDanglingAnswer(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "answer.sqlite")
	rt, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Error(err)
		}
	})
	sub := durable.TurnSubmission{
		ConversationID: "child", TurnKey: "turn-1", Status: durable.SubmissionCompleted, AnswerEntryID: "missing-answer",
	}
	check := func(err error) {
		t.Helper()
		if !errors.Is(err, durable.ErrNotFound) {
			t.Fatalf("expected missing answer error, got %v", err)
		}
		for _, id := range []string{sub.ConversationID, sub.TurnKey, sub.AnswerEntryID} {
			if !strings.Contains(err.Error(), id) {
				t.Errorf("error %q omitted %q", err, id)
			}
		}
	}
	var summaryErr error
	if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		if err := tx.EnsureConversation(durable.Conversation{ID: sub.ConversationID, ParentID: durable.RootConversationID, Kind: "subagent", Status: "active"}); err != nil {
			return err
		}
		if _, err := tx.PutSubmission(sub); err != nil {
			return err
		}
		_, summaryErr = submissionSummaryTx(tx, sub)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	check(summaryErr)
	_, _, _, err = ReadTurn(ctx, path, sub.ConversationID, sub.TurnKey)
	check(err)
}

func TestRetryFailedTurnRejectsStaleContext(t *testing.T) {
	cases := []string{"switched_branch", "compacted_anchor", "later_user_turn"}
	for _, tc := range cases {
		t.Run(tc, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), tc+".sqlite")
			var failPromptA bool
			prov := terminalRecoveryProvider(func(_ context.Context, req agent.Request) (agent.Reply, error) {
				if failPromptA {
					return agent.Reply{}, errors.New("boom")
				}
				return agent.Reply{
					StopReason: "end_turn",
					Content:    []agent.Block{{Type: "text", Text: "ok"}},
				}, nil
			})
			controls := sdk.NewControls(false)
			controls.SetAutoRetry(false)
			s, err := Open(ctx, path, sdk.Config{Model: "test", Provider: prov, Controls: controls})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			})

			if err := s.Prompt(ctx, "seed"); err != nil {
				t.Fatal(err)
			}
			seedHead := s.Head()
			failPromptA = true
			out, err := s.PromptWithKey(ctx, "turn-a", "prompt-a")
			failPromptA = false
			if err == nil && out.Status != "failed" {
				t.Fatalf("expected turn-a to fail, got outcome=%+v err=%v", out, err)
			}

			switch tc {
			case "switched_branch":
				if _, err := s.NavigateTree(ctx, seedHead, transcript.TreeOptions{}); err != nil {
					t.Fatal(err)
				}
				if err := s.Prompt(ctx, "other-branch"); err != nil {
					t.Fatal(err)
				}
			case "compacted_anchor":
				if err := s.Prompt(ctx, "keep-tail"); err != nil {
					t.Fatal(err)
				}
				if err := s.Transaction(ctx, func(tx *durable.Tx) error {
					state, err := readState(tx)
					if err != nil {
						return err
					}
					entries, _, err := readConversationTranscriptTx(tx, durable.RootConversationID)
					if err != nil {
						return err
					}
					var keepID string
					for _, e := range entries {
						if e.Message != nil && e.Message.Role == "user" && len(e.Message.Content) > 0 && e.Message.Content[0].Text == "keep-tail" {
							keepID = e.ID
						}
					}
					entry := transcript.Entry{
						Type:       transcript.EntryCompaction,
						ParentID:   state.head(),
						Compaction: &transcript.Compaction{Summary: "summary", FirstKeptID: keepID},
					}
					if err := appendEntryConv(tx, durable.RootConversationID, &state, &entry); err != nil {
						return err
					}
					return putStateConv(tx, durable.RootConversationID, state)
				}); err != nil {
					t.Fatal(err)
				}
			case "later_user_turn":
				if _, err := s.PromptWithKey(ctx, "turn-b", "prompt-b"); err != nil {
					t.Fatal(err)
				}
			}

			if err := s.RetryFailedTurn(ctx, "turn-a", "retry-fresh"); !errors.Is(err, durable.ErrConflict) {
				t.Fatalf("RetryFailedTurn(%s) = %v, want ErrConflict", tc, err)
			}
		})
	}
}

// promptContextBlock is the exact block injectPromptContext appends to the
// anchor user message.
func promptContextBlock(additionalContext string) string {
	return "<prompt_context>\n" + strings.TrimSpace(additionalContext) + "\n</prompt_context>"
}

// checkPromptContextOnAnchor asserts the first (user) message of every request
// carries the same injected <prompt_context> block.
func checkPromptContextOnAnchor(t *testing.T, requests []agent.Request, want string) {
	t.Helper()
	for i, request := range requests {
		if len(request.Messages) == 0 || request.Messages[0].Role != "user" {
			t.Fatalf("request %d has no user anchor: %+v", i, request.Messages)
		}
		found := false
		for _, block := range request.Messages[0].Content {
			if block.Type == "text" && strings.Contains(block.Text, "<prompt_context>") {
				if block.Text != want {
					t.Fatalf("request %d prompt context = %q, want %q", i, block.Text, want)
				}
				found = true
			}
		}
		if !found {
			t.Fatalf("request %d lost the injected prompt context: %+v", i, request.Messages[0].Content)
		}
	}
}

// checkTranscriptCleanOfPromptContext asserts the persisted user entries never
// absorbed the injected context.
func checkTranscriptCleanOfPromptContext(t *testing.T, ctx context.Context, s *Session, prompt string) {
	t.Helper()
	var users int
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		records, err := tx.Entries(durable.RootConversationID)
		if err != nil {
			return err
		}
		for _, record := range records {
			entry, err := decodeEntry(record)
			if err != nil {
				return err
			}
			if entry.Message == nil {
				continue
			}
			for _, block := range entry.Message.Content {
				if strings.Contains(block.Text, "<prompt_context>") {
					t.Fatalf("persisted entry %q leaked prompt context: %q", entry.ID, block.Text)
				}
			}
			if entry.Message.Role == "user" {
				users++
				if len(entry.Message.Content) == 0 || entry.Message.Content[0].Text != prompt {
					t.Fatalf("persisted user entry %q = %+v, want %q", entry.ID, entry.Message.Content, prompt)
				}
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if users != 1 {
		t.Fatalf("persisted user entries = %d, want 1", users)
	}
}

var testPromptEchoTool = durabletool.ToolRegistration{
	Definition: agent.ToolSpec{Name: "echo"},
	Run: func(context.Context, durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
		return durabletool.ToolExecution{Result: &durabletool.ToolResult{
			Output: []agent.Block{{Type: "text", Text: "echoed"}},
		}}, nil
	},
}

func TestRetryFailedTurnKeepsBeforePromptContextAcrossGenerations(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "retained-prompt-context.sqlite")

	const card = "<topic-card>RETAINED_CARD</topic-card>"
	var promptCalls int
	var requests []agent.Request
	var calls int
	provider := terminalRecoveryProvider(func(_ context.Context, request agent.Request) (agent.Reply, error) {
		requests = append(requests, request)
		calls++
		switch calls {
		case 1, 2:
			return agent.Reply{}, errors.New("transient provider failure")
		case 3:
			return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
				Type: "tool_call", ID: "call-1", Name: "echo", Arguments: json.RawMessage(`{}`),
			}}}, nil
		default:
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done"}}}, nil
		}
	})
	controls := sdk.NewControls(false)
	controls.SetAutoRetry(false)
	cfg := sdk.Config{Model: "test", Controls: controls, Provider: provider, Tools: []agent.Tool{testPromptEchoTool}}
	opts := Options{Hooks: HookFuncs{OnBeforePrompt: func(context.Context, BeforePromptEvent) (BeforePromptResult, error) {
		promptCalls++
		return BeforePromptResult{AdditionalContext: card}, nil
	}}}

	s, err := OpenWithOptions(ctx, path, cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	base, err := s.PromptWithKey(ctx, "turn-a", "question")
	if err != nil || base.Status != "failed" {
		t.Fatalf("first attempt = %+v, %v", base, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenWithOptions(ctx, path, cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})

	if err := s.RetryFailedTurn(ctx, "turn-a", "retry-1"); err == nil {
		t.Fatal("expected the second attempt to fail")
	}
	if err := s.RetryFailedTurn(ctx, "retry-1", "retry-2"); err != nil {
		t.Fatalf("third attempt failed: %v", err)
	}

	if len(requests) != 4 {
		t.Fatalf("model requests = %d, want 4", len(requests))
	}
	checkPromptContextOnAnchor(t, requests, promptContextBlock(card))
	if promptCalls != 1 {
		t.Fatalf("BeforePrompt calls = %d, want 1", promptCalls)
	}
	checkTranscriptCleanOfPromptContext(t, ctx, s, "question")
}

func TestAutoRetryKeepsBeforePromptContextWithinGeneration(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "auto-retry-prompt-context.sqlite")

	const card = "<topic-card>AUTO_RETRY_CARD</topic-card>"
	var promptCalls int
	var requests []agent.Request
	provider := terminalRecoveryProvider(func(_ context.Context, request agent.Request) (agent.Reply, error) {
		requests = append(requests, request)
		switch len(requests) {
		case 1:
			return agent.Reply{}, io.ErrUnexpectedEOF
		case 2:
			return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
				Type: "tool_call", ID: "call-1", Name: "echo", Arguments: json.RawMessage(`{}`),
			}}}, nil
		default:
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done"}}}, nil
		}
	})
	controls := sdk.NewControls(true)
	cfg := sdk.Config{Model: "test", Controls: controls, Provider: provider, Tools: []agent.Tool{testPromptEchoTool}}
	opts := Options{Hooks: HookFuncs{OnBeforePrompt: func(context.Context, BeforePromptEvent) (BeforePromptResult, error) {
		promptCalls++
		return BeforePromptResult{AdditionalContext: card}, nil
	}}}

	s, err := OpenWithOptions(ctx, path, cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := s.Prompt(ctx, "question"); err != nil {
		t.Fatalf("prompt after an in-generation retry: %v", err)
	}

	if len(requests) != 3 {
		t.Fatalf("model requests = %d, want 3", len(requests))
	}
	checkPromptContextOnAnchor(t, requests, promptContextBlock(card))
	if promptCalls != 1 {
		t.Fatalf("BeforePrompt calls = %d, want 1", promptCalls)
	}
	checkTranscriptCleanOfPromptContext(t, ctx, s, "question")
}

func TestRetryFailedTurnRejectsFreshKeyAfterSuccess(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "retry-succeeded.sqlite")

	var calls int
	controls := sdk.NewControls(false)
	controls.SetAutoRetry(false)
	cfg := sdk.Config{Model: "test", Controls: controls, Provider: terminalRecoveryProvider(
		func(context.Context, agent.Request) (agent.Reply, error) {
			calls++
			if calls <= 2 {
				return agent.Reply{}, errors.New("transient provider failure")
			}
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "answer"}}}, nil
		},
	)}
	s, err := Open(ctx, path, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})

	base, err := s.PromptWithKey(ctx, "turn-a", "question")
	if err != nil || base.Status != "failed" {
		t.Fatalf("first attempt = %+v, %v", base, err)
	}
	if err := s.RetryFailedTurn(ctx, "turn-a", "turn-b"); err == nil {
		t.Fatal("expected the second attempt to fail")
	}
	if err := s.RetryFailedTurn(ctx, "turn-a", "turn-c"); err != nil {
		t.Fatalf("third attempt failed: %v", err)
	}

	// The already-admitted successful attempt replays instead of re-driving.
	if err := s.RetryFailedTurn(ctx, "turn-a", "turn-c"); err != nil || calls != 3 {
		t.Fatalf("replay of the successful attempt = %v, model calls=%d", err, calls)
	}
	// A brand new key must not duplicate the answered turn.
	conflict := s.RetryFailedTurn(ctx, "turn-a", "turn-d")
	if !errors.Is(conflict, durable.ErrConflict) || calls != 3 || !strings.Contains(conflict.Error(), "already succeeded") {
		t.Fatalf("fresh retry key after success = %v, model calls=%d", conflict, calls)
	}
}

func TestCorruptInboxDocumentFailsValidation(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	for name, raw := range map[string]string{
		"non_positive_id": `{"inbox":[{"submissionId":0,"mode":"steer","input":{"role":"user","content":[{"type":"text","text":"x"}]}}]}`,
		"missing_input":   `{"inbox":[{"submissionId":7,"mode":"followUp"}]}`,
		"unknown_mode":    `{"inbox":[{"submissionId":9,"mode":"bogus"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), name+".sqlite")
			rt, err := durable.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := rt.Close(); err != nil {
					t.Error(err)
				}
			})
			if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
				return tx.PutConversationDocument(durable.RootConversationID, stateDocument, json.RawMessage(raw))
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := InspectSnapshot(ctx, path); err == nil {
				t.Fatalf("expected corrupt inbox %s to fail validation", name)
			}
		})
	}
}

// lastUserPrompt returns the text of the newest user message in a request.
func lastUserPrompt(req agent.Request) string {
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if msg := req.Messages[i]; msg.Role == "user" && len(msg.Content) > 0 {
			return msg.Content[0].Text
		}
	}
	return ""
}

// followUpSeparatingProvider blocks the first answered turn until release is
// closed, answers it with answer, and fails the turn anchored on failOn.
func followUpSeparatingProvider(entered, release chan struct{}, answer, failOn string) agent.Provider {
	var once sync.Once
	return terminalRecoveryProvider(func(ctx context.Context, req agent.Request) (agent.Reply, error) {
		if prompt := lastUserPrompt(req); prompt == failOn {
			return agent.Reply{}, fmt.Errorf("provider failed for %q", prompt)
		}
		once.Do(func() { close(entered) })
		select {
		case <-release:
		case <-ctx.Done():
			return agent.Reply{}, ctx.Err()
		}
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: answer}}}, nil
	})
}

func awaitTestSignal(t *testing.T, ctx context.Context, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func readRootSubmissions(t *testing.T, ctx context.Context, s *Session) []durable.TurnSubmission {
	t.Helper()
	var subs []durable.TurnSubmission
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		subs, err = tx.Submissions(durable.RootConversationID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return subs
}

func generationReceipts(t *testing.T, ctx context.Context, s *Session, gen durable.TaskID) []durable.TurnSubmission {
	t.Helper()
	var subs []durable.TurnSubmission
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		subs, err = tx.GenerationSubmissions(gen)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return subs
}

func rootSubmissionSummary(t *testing.T, ctx context.Context, s *Session, sub durable.TurnSubmission) string {
	t.Helper()
	var summary string
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		summary, err = submissionSummaryTx(tx, sub)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return summary
}

// TestRootFollowUpSettlesInOwnGenerationAfterCompletedPrompt verifies that a
// follow-up queued while a root prompt runs is settled by its own generation:
// the answer that already completed keeps its completed receipt when the
// follow-up fails afterwards.
func TestRootFollowUpSettlesInOwnGenerationAfterCompletedPrompt(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	entered, release := make(chan struct{}), make(chan struct{})
	controls := sdk.NewControls(false)
	controls.SetAutoRetry(false)
	s, err := Open(ctx, filepath.Join(t.TempDir(), "root-followup.sqlite"), sdk.Config{
		Model: "fixture", Controls: controls,
		Provider: followUpSeparatingProvider(entered, release, "answer-A", "F"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})

	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "A") }()
	awaitTestSignal(t, ctx, entered)
	if err := s.FollowUp("F"); err != nil {
		t.Fatal(err)
	}
	queue, err := s.Queue(ctx, false)
	if err != nil || !slices.Equal(queue.FollowUp, []string{"F"}) {
		t.Fatalf("queued follow-up = %+v, %v", queue, err)
	}
	close(release)

	// A settles before F runs, so only F's own generation fails.
	if err := <-done; err == nil || !strings.Contains(err.Error(), `provider failed for "F"`) {
		t.Fatalf("prompt error = %v, want the follow-up failure", err)
	}

	subs := readRootSubmissions(t, ctx, s)
	if len(subs) != 2 {
		t.Fatalf("root receipts = %+v", subs)
	}
	prompt, followUp := subs[0], subs[1]
	if !prompt.IsPrimary || !followUp.IsPrimary {
		t.Fatalf("expected two primary receipts, got %+v", subs)
	}
	if prompt.GenerationID == 0 || followUp.GenerationID == 0 || prompt.GenerationID == followUp.GenerationID {
		t.Fatalf("generations = %d and %d, want distinct", prompt.GenerationID, followUp.GenerationID)
	}
	if prompt.Status != durable.SubmissionCompleted || prompt.AnswerEntryID == "" {
		t.Fatalf("prompt receipt = %+v", prompt)
	}
	if got := rootSubmissionSummary(t, ctx, s, prompt); got != "answer-A" {
		t.Fatalf("prompt answer = %q, want answer-A", got)
	}
	if followUp.Status != durable.SubmissionFailed || followUp.AnswerEntryID != "" {
		t.Fatalf("follow-up receipt = %+v", followUp)
	}
}

// TestPromptWithKeyLeavesQueuedFollowUpForResume verifies that PromptWithKey
// returns the completed outcome of its own generation while the queued
// follow-up stays queued until Resume drives it in a fresh generation.
func TestPromptWithKeyLeavesQueuedFollowUpForResume(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	entered, release := make(chan struct{}), make(chan struct{})
	controls := sdk.NewControls(false)
	controls.SetAutoRetry(false)
	s, err := Open(ctx, filepath.Join(t.TempDir(), "keyed-followup.sqlite"), sdk.Config{
		Model: "fixture", Controls: controls,
		Provider: followUpSeparatingProvider(entered, release, "answer-A", "F"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})

	type keyedOutcome struct {
		outcome TurnOutcome
		err     error
	}
	done := make(chan keyedOutcome, 1)
	go func() {
		outcome, err := s.PromptWithKey(ctx, "turn-a", "A")
		done <- keyedOutcome{outcome: outcome, err: err}
	}()
	awaitTestSignal(t, ctx, entered)
	if err := s.FollowUp("F"); err != nil {
		t.Fatal(err)
	}
	close(release)

	result := <-done
	if result.err != nil || result.outcome.Status != "completed" || result.outcome.Summary != "answer-A" {
		t.Fatalf("PromptWithKey = %+v, %v", result.outcome, result.err)
	}

	subs := readRootSubmissions(t, ctx, s)
	if len(subs) != 2 {
		t.Fatalf("root receipts = %+v", subs)
	}
	prompt, followUp := subs[0], subs[1]
	if prompt.Status != durable.SubmissionCompleted || prompt.GenerationID == 0 || !prompt.IsPrimary {
		t.Fatalf("prompt receipt = %+v", prompt)
	}
	if followUp.Status != durable.SubmissionQueued || followUp.GenerationID != 0 || followUp.IsPrimary {
		t.Fatalf("follow-up must stay queued after PromptWithKey: %+v", followUp)
	}

	// Resume drains the queue into a new generation; its failure is its own.
	if err := s.Resume(ctx); err == nil || !strings.Contains(err.Error(), `provider failed for "F"`) {
		t.Fatalf("resume = %v, want the follow-up failure", err)
	}
	subs = readRootSubmissions(t, ctx, s)
	if len(subs) != 2 {
		t.Fatalf("root receipts after resume = %+v", subs)
	}
	promptAfter, followUpAfter := subs[0], subs[1]
	if promptAfter.Status != durable.SubmissionCompleted || promptAfter.GenerationID != prompt.GenerationID {
		t.Fatalf("completed prompt was re-settled: %+v", promptAfter)
	}
	if followUpAfter.Status != durable.SubmissionFailed || !followUpAfter.IsPrimary ||
		followUpAfter.GenerationID == 0 || followUpAfter.GenerationID == promptAfter.GenerationID {
		t.Fatalf("follow-up receipt after resume = %+v", followUpAfter)
	}
}

// TestRootSteerStaysInGenerationWhileFollowUpSettlesAlone verifies that an
// in-turn steer is absorbed by the running generation while a queued follow-up
// still settles in its own generation.
func TestRootSteerStaysInGenerationWhileFollowUpSettlesAlone(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	toolEntered, releaseTool := make(chan struct{}), make(chan struct{})
	hold := rfSimpleTool{name: "hold", exec: func(ctx context.Context, _ json.RawMessage) ([]agent.Block, error) {
		close(toolEntered)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-releaseTool:
			return []agent.Block{{Type: "text", Text: "held"}}, nil
		}
	}}
	var calls atomic.Int32
	provider := rfProvider{fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
		if calls.Add(1) == 1 {
			return agent.Reply{
				StopReason: "tool_use",
				Content:    []agent.Block{{Type: "tool_call", ID: "c-hold", Name: "hold", Arguments: json.RawMessage(`{}`)}},
			}, nil
		}
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "answer-" + lastUserPrompt(req)}}}, nil
	}}
	s, err := Open(ctx, filepath.Join(t.TempDir(), "root-steer-followup.sqlite"), sdk.Config{
		Model: "fixture", Provider: provider, Tools: []agent.Tool{hold},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})

	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "A") }()
	awaitTestSignal(t, ctx, toolEntered)
	if err := s.Steer("S"); err != nil {
		t.Fatal(err)
	}
	if err := s.FollowUp("F"); err != nil {
		t.Fatal(err)
	}
	close(releaseTool)
	if err := <-done; err != nil {
		t.Fatalf("prompt = %v", err)
	}

	subs := readRootSubmissions(t, ctx, s)
	if len(subs) != 3 {
		t.Fatalf("root receipts = %+v", subs)
	}
	prompt, steer, followUp := subs[0], subs[1], subs[2]
	if prompt.GenerationID == 0 || steer.GenerationID != prompt.GenerationID {
		t.Fatalf("steer generation = %d, prompt generation = %d", steer.GenerationID, prompt.GenerationID)
	}
	if !prompt.IsPrimary || steer.IsPrimary || steer.PlacedEntryID == "" {
		t.Fatalf("steer must ride the prompt generation as an attached receipt: %+v", subs)
	}
	if followUp.GenerationID == 0 || followUp.GenerationID == prompt.GenerationID || !followUp.IsPrimary {
		t.Fatalf("follow-up receipt = %+v", followUp)
	}

	inTurn := generationReceipts(t, ctx, s, prompt.GenerationID)
	if len(inTurn) != 2 {
		t.Fatalf("generation #1 receipts = %+v", inTurn)
	}
	for i, sub := range inTurn {
		if sub.Status != durable.SubmissionCompleted || sub.IsPrimary != (i == 0) || sub.PlacedEntryID == "" {
			t.Fatalf("generation #1 receipt = %+v", inTurn)
		}
	}
	if got := rootSubmissionSummary(t, ctx, s, prompt); got != "answer-S" {
		t.Fatalf("generation #1 answer = %q, want answer-S (steer absorbed)", got)
	}
	alone := generationReceipts(t, ctx, s, followUp.GenerationID)
	if len(alone) != 1 || !alone[0].IsPrimary || alone[0].Status != durable.SubmissionCompleted {
		t.Fatalf("follow-up generation receipts = %+v", alone)
	}
	if got := rootSubmissionSummary(t, ctx, s, followUp); got != "answer-F" {
		t.Fatalf("follow-up answer = %q, want answer-F", got)
	}
}
