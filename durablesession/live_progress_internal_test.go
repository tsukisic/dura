package durablesession

import (
	"context"
	"errors"
	"path/filepath"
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

	s, err := OpenMemory(ctx, sdk.Config{
		Model: "fixture",
		Provider: whiteboxProvider(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	// Seed committed running tool progress.
	turn := turnState{
		Request: requestState{ID: "req-1"},
		Calls: []agent.ModelToolCall{
			{Block: agent.Block{Type: "tool_use", ID: "c0", Name: "t0"}},
		},
	}
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		return s.startToolRoundProgress(tx, turn)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.startToolProgress(ctx, 1, "req-1", 0); err != nil {
		t.Fatal(err)
	}

	// Simulate a transaction that edits progress to ToolDone and then rolls back.
	rollbackErr := errors.New("simulated commit rollback")
	err = s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		if err := s.setToolProgressStatus(tx, "req-1", 0, ToolDone); err != nil {
			return err
		}
		return rollbackErr
	})
	if !errors.Is(err, rollbackErr) {
		t.Fatalf("expected rollbackErr, got %v", err)
	}

	prog, err := s.Progress(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(prog.Tools) != 1 || prog.Tools[0].Status != ToolRunning {
		t.Fatalf("rolled-back transition leaked into Progress(): %+v", prog.Tools)
	}
}

func TestLiveProgressParallelSiblingMergePreservesInFlightStreamingOutput(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	dbPath := filepath.Join(t.TempDir(), "parallel-sibling.sqlite")
	s, err := OpenWithOptions(ctx, dbPath, sdk.Config{
		Model: "fixture",
		Provider: whiteboxProvider(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
		}),
	}, Options{ProgressFlushInterval: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	turn := turnState{
		Request: requestState{ID: "req-par"},
		Calls: []agent.ModelToolCall{
			{Block: agent.Block{Type: "tool_use", ID: "c0", Name: "toolA"}},
			{Block: agent.Block{Type: "tool_use", ID: "c1", Name: "toolB"}},
		},
	}
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		return s.startToolRoundProgress(tx, turn)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.startToolProgress(ctx, 10, "req-par", 0); err != nil {
		t.Fatal(err)
	}
	if err := s.startToolProgress(ctx, 11, "req-par", 1); err != nil {
		t.Fatal(err)
	}
	if err := s.appendToolProgress(ctx, "req-par", 1, "B-before-"); err != nil {
		t.Fatal(err)
	}

	// Tool A commits ToolDone; while A's transaction is open (after editToolProgressTx
	// copied "B-before-" and before SQLite commits), Tool B streams "B-during-commit".
	if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		if err := s.setToolProgressStatus(tx, "req-par", 0, ToolDone); err != nil {
			return err
		}
		return s.appendToolProgress(ctx, "req-par", 1, "B-during-commit")
	}); err != nil {
		t.Fatal(err)
	}

	// Immediately after A commits, in-memory Progress() MUST preserve B's new chunk and remain dirty.
	prog, err := s.Progress(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(prog.Tools) != 2 || prog.Tools[0].Status != ToolDone || prog.Tools[1].Status != ToolRunning {
		t.Fatalf("unexpected tool statuses: %+v", prog.Tools)
	}
	if prog.Tools[1].Output != "B-before-B-during-commit" || !prog.Deferred {
		t.Fatalf("sibling output lost or dirty flag cleared: toolB=%+v deferred=%t", prog.Tools[1], prog.Deferred)
	}

	// Close() flushes the preserved dirty output to SQLite cleanly.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	snap, err := InspectSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Progress.Tools) != 2 || snap.Progress.Tools[1].Output != "B-before-B-during-commit" {
		t.Fatalf("persisted sibling output = %+v, want B-before-B-during-commit", snap.Progress.Tools)
	}
}

func TestLiveProgressCloseFlushesDirtyBufferAndFailedFlushRetries(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// 1. Clean Close() within long flush interval must flush dirty buffer to SQLite.
	dbPath := filepath.Join(t.TempDir(), "close-flush.sqlite")
	streamReady := make(chan struct{})
	s, err := OpenWithOptions(ctx, dbPath, sdk.Config{
		Model: "fixture",
		Provider: whiteboxProvider(func(callCtx context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
			if err := emit(agent.Block{Type: "text", Text: "unflushed-before-close"}); err != nil {
				return agent.Reply{}, err
			}
			close(streamReady)
			<-callCtx.Done()
			return agent.Reply{}, callCtx.Err()
		}),
	}, Options{ProgressFlushInterval: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	promptDone := make(chan error, 1)
	go func() { promptDone <- s.Prompt(ctx, "hello") }()
	<-streamReady

	if err := s.Close(); err != nil {
		t.Fatalf("Close(): %v", err)
	}
	<-promptDone

	snap, err := InspectSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Progress.Assistant == nil || len(snap.Progress.Assistant.Message.Content) == 0 ||
		snap.Progress.Assistant.Message.Content[0].Text != "unflushed-before-close" {
		t.Fatalf("clean Close() dropped dirty live progress: %+v", snap.Progress.Assistant)
	}

	// 2. Transient background flush error retries automatically without new chunks.
	retryPath := filepath.Join(t.TempDir(), "flush-retry.sqlite")
	var attempts atomic.Int32
	retried := make(chan struct{})
	s2, err := OpenWithOptions(ctx, retryPath, sdk.Config{
		Model: "fixture",
		Provider: whiteboxProvider(func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "ok"}}, StopReason: "stop"}, nil
		}),
	}, Options{
		ProgressFlushInterval: 15 * time.Millisecond,
		TestHook: func(event string) error {
			if event == "live_progress_before_flush_tx" {
				n := attempts.Add(1)
				if n == 1 {
					return errors.New("transient flush failure")
				}
				if n == 2 {
					close(retried)
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s2.Close() }()

	if err := s2.rt.Transaction(ctx, func(tx *durable.Tx) error {
		return s2.editProgressTx(tx, func(p *Progress) bool {
			p.Assistant = &AssistantProgress{
				RequestID: "req-retry",
				Attempt:   1,
				Message:   agent.Message{Role: "assistant"},
			}
			return true
		})
	}); err != nil {
		t.Fatal(err)
	}
	if err := s2.appendAssistantProgress(ctx, nil, "req-retry", agent.Block{Type: "text", Text: "retry-payload"}); err != nil {
		t.Fatal(err)
	}

	select {
	case <-retried:
	case <-ctx.Done():
		t.Fatalf("failed background flush did not retry (attempts=%d)", attempts.Load())
	}
	// Wait briefly for the second flush commit to finish.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap2, err := InspectSnapshot(ctx, retryPath)
		if err == nil && snap2.Progress.Assistant != nil && len(snap2.Progress.Assistant.Message.Content) > 0 &&
			snap2.Progress.Assistant.Message.Content[0].Text == "retry-payload" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("retried flush did not persist retry-payload to SQLite")
}

func TestInjectPromptContextOmitsCompactedAnchorAndKeepsLegacyFallback(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	msgs := []agent.Message{
		{Role: "user", Content: []agent.Block{{Type: "text", Text: "compaction summary"}}},
		{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "ack"}}},
	}
	entryIDs := []string{"compaction-1", "asst-1"}

	// Explicit anchor missing (compacted away) MUST omit injection rather than
	// attaching to the compaction summary or an earlier user message.
	omitted := injectPromptContext(msgs, entryIDs, "DYNAMIC", "removed-user-entry")
	for i, m := range omitted {
		for _, b := range m.Content {
			if strings.Contains(b.Text, "<prompt_context>") {
				t.Fatalf("missing explicit anchor unexpectedly injected into msg[%d]: %+v", i, m)
			}
		}
	}

	// Legacy checkpoint (empty anchorEntryID) still falls back to last user message.
	legacy := injectPromptContext(msgs, entryIDs, "LEGACY_CTX", "")
	if len(legacy[0].Content) != 2 || !strings.Contains(legacy[0].Content[1].Text, "LEGACY_CTX") {
		t.Fatalf("legacy empty anchor fallback failed: %+v", legacy[0])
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
