package durablesession

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type whiteboxProvider func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (fn whiteboxProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return fn(ctx, req, emit)
}

func TestLiveProgressRollbackDoesNotLeakUncommittedState(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := openProgressFixture(t, ctx)

	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		s.startToolProgressTx(tx, 1, "req", 0)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.appendToolProgress(ctx, "req", 0, "committed"); err != nil {
		t.Fatal(err)
	}

	rollbackErr := errors.New("simulated commit rollback")
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		s.clearToolProgress(tx, "req", 0)
		s.startToolProgressTx(tx, 2, "req", 1)
		if err := setRunFailureTx(tx, s.conversationID(), RunFailure{Code: "uncommitted"}); err != nil {
			return err
		}
		return rollbackErr
	})
	if !errors.Is(err, rollbackErr) {
		t.Fatalf("expected rollbackErr, got %v", err)
	}
	progress, err := s.Progress(ctx)
	if err != nil || progress.RunFailure != nil {
		t.Fatalf("rolled-back recovery facts: %+v, %v", progress, err)
	}
	progress.Tools = []ToolProgress{
		{RequestID: "req", TaskID: 1, Status: ToolInterrupted},
		{RequestID: "req", TaskID: 2, Index: 1, Status: ToolInterrupted},
	}
	s.overlayProgress(&progress, "")
	if !progress.Deferred || progress.Tools[0].Status != ToolRunning || progress.Tools[0].Output != "committed" ||
		progress.Tools[1].Status != ToolInterrupted {
		t.Fatalf("rolled-back transition leaked into progress: %+v", progress.Tools)
	}
}

func TestLiveProgressParallelSiblingMergePreservesInFlightStreamingOutput(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := openProgressFixture(t, ctx)

	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		s.startToolProgressTx(tx, 10, "req", 0)
		s.startToolProgressTx(tx, 11, "req", 1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.appendToolProgress(ctx, "req", 1, "B-before-"); err != nil {
		t.Fatal(err)
	}

	// Tool A settles while tool B publishes another delta before the commit.
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		s.clearToolProgress(tx, "req", 0)
		return s.appendToolProgress(ctx, "req", 1, "B-during-commit")
	}); err != nil {
		t.Fatal(err)
	}
	progress := Progress{Tools: []ToolProgress{
		{RequestID: "req", TaskID: 10, Status: ToolInterrupted},
		{RequestID: "req", TaskID: 11, Index: 1, Status: ToolInterrupted},
		{RequestID: "other-request", TaskID: 11, Index: 1, Status: ToolInterrupted},
	}}
	s.overlayProgress(&progress, "")
	if progress.Tools[0].Status != ToolInterrupted || progress.Tools[1].Status != ToolRunning ||
		progress.Tools[2].Status != ToolInterrupted || progress.Tools[1].Output != "B-before-B-during-commit" || !progress.Deferred {
		t.Fatalf("unexpected merged progress: %+v", progress)
	}
}

func TestLiveProgressReadsUnloadedChildRecoveryFacts(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	openCtx, finishOpen := context.WithCancel(ctx)
	cfg := sdk.Config{Model: "fixture", Provider: whiteboxProvider(
		func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
			return agent.Reply{}, errors.New("unexpected model request")
		},
	)}
	root, err := OpenMemoryWithOptions(openCtx, cfg, Options{
		ChildResolver: func(context.Context, *Session, string) (ChildSpec, error) {
			return ChildSpec{Config: cfg}, nil
		},
	})
	finishOpen()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	})

	const childID = "child-progress"
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		if err := tx.EnsureConversation(durable.Conversation{
			ID: childID, ParentID: root.conversationID(), Kind: "subagent", Status: "active",
		}); err != nil {
			return err
		}
		if err := setRunFailureTx(tx, childID, RunFailure{Code: "restart_limit"}); err != nil {
			return err
		}
		return root.clearConversationProgress(tx, childID, false)
	}); err != nil {
		t.Fatal(err)
	}
	child, err := root.resolveSession(ctx, childID)
	if err != nil {
		t.Fatal(err)
	}
	status, err := child.SessionStatus(ctx)
	if err != nil || status.HasPending || status.Progress == nil || status.Progress.RunFailure == nil ||
		status.Progress.RunFailure.Code != "restart_limit" {
		t.Fatalf("child status: %+v, %v", status, err)
	}
	childProgress, err := child.Progress(ctx)
	if err != nil || childProgress.RunFailure == nil || childProgress.RunFailure.Code != "restart_limit" {
		t.Fatalf("child progress: %+v, %v", childProgress, err)
	}
	if err := root.CloseChild(childID); err != nil {
		t.Fatal(err)
	}
	if child.lifeCtx.Err() == nil || root.lifeCtx.Err() != nil {
		t.Fatalf("lifecycle after child close: child=%v root=%v", child.lifeCtx.Err(), root.lifeCtx.Err())
	}
	rootProgress, err := root.Progress(ctx)
	if err != nil || rootProgress.RunFailure != nil {
		t.Fatalf("root progress: %+v, %v", rootProgress, err)
	}
}

func openProgressFixture(t *testing.T, ctx context.Context) *Session {
	t.Helper()
	s, err := OpenMemory(ctx, sdk.Config{Model: "fixture",
		Provider: whiteboxProvider(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func TestInjectPromptContextRequiresMatchingUserAnchor(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	msgs := []agent.Message{
		textMessage("user", "first question"),
		textMessage("assistant", "ack"),
		textMessage("user", "current question"),
	}
	entryIDs := []string{"user-1", "asst-1", "user-2"}

	for _, anchor := range []string{"removed-user-entry", "", "asst-1"} {
		got := injectPromptContext(msgs, entryIDs, "DYNAMIC", anchor)
		if !reflect.DeepEqual(got, msgs) {
			t.Fatalf("invalid anchor %q changed the request: %+v", anchor, got)
		}
	}
	if got := injectPromptContext(msgs, entryIDs[:1], "DYNAMIC", "user-1"); !reflect.DeepEqual(got, msgs) {
		t.Fatalf("misaligned entry IDs changed the request: %+v", got)
	}
	got := injectPromptContext(msgs, entryIDs, "DYNAMIC", "user-1")
	if len(got[0].Content) != 2 || !strings.Contains(got[0].Content[1].Text, "DYNAMIC") ||
		!reflect.DeepEqual(got[1:], msgs[1:]) || len(msgs[0].Content) != 1 {
		t.Fatalf("context was not isolated to the anchored request message: %+v", got)
	}
}

func TestAbortIfCanceledReReadsStatePreservingKeepAndClear(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	t.Run("preserves_concurrent_keep_enqueue", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		entered := make(chan struct{})
		var (
			s      *Session
			fired  atomic.Bool
			enqErr error
		)
		var err error
		s, err = OpenWithOptions(ctx, filepath.Join(t.TempDir(), "abort-keep-window.sqlite"), sdk.Config{
			Model: "fixture",
			Provider: whiteboxProvider(func(callCtx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				close(entered)
				<-callCtx.Done()
				return agent.Reply{}, callCtx.Err()
			}),
		}, Options{
			TestHook: func(event string) error {
				if event == "abort_if_canceled_before_commit" && fired.CompareAndSwap(false, true) {
					enqErr = s.FollowUpKeep(agent.Message{
						Role:    "user",
						Content: []agent.Block{{Type: "text", Text: "concurrent-keep"}},
					})
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()

		done := make(chan error, 1)
		go func() { done <- s.Prompt(ctx, "abort me") }()
		<-entered
		s.Abort()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Prompt after Abort = %v, want context.Canceled", err)
		}
		if !fired.Load() {
			t.Fatal("expected abort_if_canceled_before_commit hook to fire")
		}
		if enqErr != nil {
			t.Fatalf("concurrent FollowUpKeep failed: %v", enqErr)
		}
		q, err := s.Queue(ctx, false)
		if err != nil || len(q.FollowUp) != 1 || q.FollowUp[0] != "concurrent-keep" {
			t.Fatalf("concurrent FollowUpKeep was overwritten during abort settlement: queue=%+v err=%v", q, err)
		}
	})

	t.Run("does_not_resurrect_cleared_keep", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		entered := make(chan struct{})
		var (
			s        *Session
			fired    atomic.Bool
			clearErr error
		)
		var err error
		s, err = OpenWithOptions(ctx, filepath.Join(t.TempDir(), "abort-clear-window.sqlite"), sdk.Config{
			Model: "fixture",
			Provider: whiteboxProvider(func(callCtx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				close(entered)
				<-callCtx.Done()
				return agent.Reply{}, callCtx.Err()
			}),
		}, Options{
			TestHook: func(event string) error {
				if event == "abort_if_canceled_before_commit" && fired.CompareAndSwap(false, true) {
					_, clearErr = s.Queue(ctx, true)
				}
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = s.Close() }()

		done := make(chan error, 1)
		go func() { done <- s.Prompt(ctx, "abort me") }()
		<-entered
		if err := s.FollowUpKeep(agent.Message{
			Role:    "user",
			Content: []agent.Block{{Type: "text", Text: "to-be-cleared"}},
		}); err != nil {
			t.Fatal(err)
		}
		s.Abort()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Prompt after Abort = %v, want context.Canceled", err)
		}
		if !fired.Load() || clearErr != nil {
			t.Fatalf("hook fired=%t clearErr=%v", fired.Load(), clearErr)
		}
		q, err := s.Queue(ctx, false)
		if err != nil || len(q.FollowUp) != 0 || len(q.Steering) != 0 {
			t.Fatalf("cleared keep entry resurrected after abort settlement: queue=%+v err=%v", q, err)
		}
	})
}

func TestAbortIfCanceledPropagatesPreSettlementError(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	entered := make(chan struct{})
	var providerCalls atomic.Int32
	sentinelErr := errors.New("pre-settlement abort commit failed")
	s, err := OpenWithOptions(ctx, filepath.Join(t.TempDir(), "abort-err.sqlite"), sdk.Config{
		Model: "fixture",
		Provider: whiteboxProvider(func(callCtx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
			if providerCalls.Add(1) == 1 {
				close(entered)
				<-callCtx.Done()
				return agent.Reply{}, callCtx.Err()
			}
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "must-not-run"}}, StopReason: "stop"}, nil
		}),
	}, Options{
		TestHook: func(event string) error {
			if event == "abort_if_canceled_before_commit" {
				return sentinelErr
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "abort me") }()
	<-entered
	s.Abort()
	err = <-done
	if err == nil || !strings.Contains(err.Error(), sentinelErr.Error()) {
		t.Fatalf("expected pre-settlement error %q to propagate, got %v", sentinelErr, err)
	}
	if calls := providerCalls.Load(); calls != 1 {
		t.Fatalf("provider called %d times after abortIfCanceled error, want 1", calls)
	}
}

func TestUnsettledExternalCancelReasonNotSwallowedAfterParkedAbort(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, mode := range []string{"prompt", "resume_with_keep", "prompt_with_key"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			var providerCalls atomic.Int32
			model := whiteboxProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				if providerCalls.Add(1) == 1 {
					return agent.Reply{
						Content: []agent.Block{{
							Type:      "tool_call",
							ID:        "c1",
							Name:      "park",
							Arguments: []byte(`{}`),
						}},
						StopReason: "tool_use",
					}, nil
				}
				return agent.Reply{Content: []agent.Block{{Type: "text", Text: "must-not-run"}}, StopReason: "stop"}, nil
			})
			tool := durabletool.ToolRegistration{
				Definition: agent.ToolSpec{Name: "park"},
				Run: func(_ context.Context, _ durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
					return durabletool.ToolExecution{Park: &durabletool.ToolPark{Signals: []string{"go"}}}, nil
				},
			}
			s, err := Open(ctx, filepath.Join(t.TempDir(), "unsettled-cancel.sqlite"), sdk.Config{
				Provider: model,
				Model:    "fixture",
				Tools:    []agent.Tool{tool},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()

			if err := s.Prompt(ctx, "park me"); !errors.Is(err, durabletool.ErrSessionParked) {
				t.Fatalf("expected ErrSessionParked, got %v", err)
			}
			genID := s.pending
			if genID == 0 {
				t.Fatal("expected non-zero parked generation ID")
			}

			// External Cancel writes CancelReason="stop requested" while Error is still "".
			if err := s.rt.Cancel(ctx, genID, "stop requested"); err != nil {
				t.Fatal(err)
			}
			if mode == "resume_with_keep" {
				if err := s.FollowUpKeep(agent.Message{
					Role:    "user",
					Content: []agent.Block{{Type: "text", Text: "keep-after-custom-cancel"}},
				}); err != nil {
					t.Fatal(err)
				}
			}
			// Subsequent parked Abort sets state.Aborted=true while durable retains the first CancelReason.
			s.Abort()

			var callErr error
			switch mode {
			case "prompt":
				callErr = s.Prompt(ctx, "should not run")
			case "resume_with_keep":
				callErr = s.Resume(ctx)
			case "prompt_with_key":
				_, callErr = s.PromptWithKey(ctx, "new-turn-key", "should not run")
				if !errors.Is(callErr, sdk.ErrBusy) {
					t.Fatalf("prompt_with_key error = %v, want sdk.ErrBusy (must not swallow custom cancel)", callErr)
				}
				callErr = s.Resume(ctx)
			}
			if callErr == nil || !strings.Contains(callErr.Error(), "stop requested") {
				t.Fatalf("%s error = %v, want custom cancel reason %q", mode, callErr, "stop requested")
			}
			if calls := providerCalls.Load(); calls != 1 {
				t.Fatalf("%s invoked provider %d times after custom cancel, want 1", mode, calls)
			}
		})
	}
}
