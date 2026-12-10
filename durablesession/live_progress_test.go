package durablesession_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type progressProvider func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error)

func (p progressProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return p(ctx, req, emit)
}

func progressText(text string) agent.Block { return agent.Block{Type: "text", Text: text} }

func TestPublicProgressWatchAndAtomicCleanup(t *testing.T) {
	for _, resumable := range []bool{false, true} {
		t.Run(fmt.Sprintf("resumable=%t", resumable), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			assistantRelease := make(chan struct{})
			toolRelease := make(chan struct{})
			provider := progressProvider(func(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
				if len(req.Messages) > 1 {
					reply, _ := textReply("final answer")
					return reply, nil
				}
				if err := emit(progressText("working")); err != nil {
					return agent.Reply{}, err
				}
				select {
				case <-assistantRelease:
				case <-ctx.Done():
					return agent.Reply{}, ctx.Err()
				}
				reply, _ := toolReply("call", "progress-tool", "{}")
				return reply, nil
			})
			run := func(ctx context.Context, progress func(string)) ([]agent.Block, error) {
				progress("tool output")
				select {
				case <-toolRelease:
					return []agent.Block{progressText("tool result")}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			tool := toolForProgressTest(run)
			if resumable {
				tool = durabletool.ToolRegistration{
					Definition: tool.Spec(),
					Run: func(ctx context.Context, in durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
						output, err := run(ctx, in.Progress)
						return durabletool.ToolExecution{Result: &durabletool.ToolResult{Output: output}}, err
					},
				}
			}
			s, err := durablesession.OpenMemory(ctx, sdk.Config{Provider: provider, Model: "progress", Tools: []agent.Tool{tool}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			if initial, err := s.Progress(ctx); err != nil || initial.Assistant != nil || len(initial.Tools) != 0 {
				t.Fatalf("initial progress %+v, %v", initial, err)
			}

			toolEnd := make(chan durablesession.Progress, 1)
			unsubscribe := s.Subscribe(func(event agent.Event) {
				if event.Type == agent.EventToolExecutionEnd {
					progress, err := s.Progress(ctx)
					if err == nil {
						toolEnd <- progress
					}
				}
			})
			defer unsubscribe()
			done := make(chan error, 1)
			go func() { done <- s.Prompt(ctx, "question") }()

			assistant := awaitSessionProgress(t, ctx, s, func(p durablesession.Progress) bool {
				return p.Assistant != nil && len(p.Assistant.Message.Content) > 0
			})
			if got := assistant.Assistant.Message.Content[0].Text; got != "working" || !assistant.Deferred {
				t.Fatalf("assistant progress %+v", assistant)
			}
			assistant.Assistant.Message.Content[0].Text = "mutated by consumer"
			current, err := s.Progress(ctx)
			if err != nil || current.Assistant.Message.Content[0].Text != "working" {
				t.Fatalf("progress is detached: %+v, %v", current, err)
			}
			status, err := s.SessionStatus(ctx)
			if err != nil || !status.HasPending || status.Parked || status.Progress == nil ||
				status.Progress.Assistant == nil || status.Progress.Assistant.Message.Content[0].Text != "working" {
				t.Fatalf("streaming status: %+v, progress=%+v, err=%v", status, status.Progress, err)
			}
			status.Progress.Assistant.Message.Content[0].Text = "mutated SDK snapshot"
			status, err = s.SessionStatus(ctx)
			if err != nil || status.Progress == nil || status.Progress.Assistant == nil ||
				status.Progress.Assistant.Message.Content[0].Text != "working" {
				t.Fatalf("SDK progress is detached: %+v, %v", status, err)
			}
			if got := s.Messages(); len(got) != 1 || got[0].Role != "user" {
				t.Fatalf("transcript during stream %+v", got)
			}
			close(assistantRelease)
			running := awaitSessionProgress(t, ctx, s, func(p durablesession.Progress) bool {
				return len(p.Tools) == 1 && p.Tools[0].Output != ""
			})
			if running.Assistant != nil || !running.Deferred || running.Tools[0].Status != durablesession.ToolRunning || running.Tools[0].Output != "tool output" {
				t.Fatalf("tool progress %+v", running)
			}
			close(toolRelease)
			select {
			case receipt := <-toolEnd:
				if len(receipt.Tools) != 1 || receipt.Tools[0].Status != durablesession.ToolDone || receipt.Tools[0].Output != "" || receipt.Deferred {
					t.Fatalf("progress when tool receipt published %+v", receipt)
				}
				if resumable {
					stored, err := s.ToolReceipt(ctx, receipt.Tools[0].TaskID)
					if err != nil || stored.Status != durable.Completed {
						t.Fatalf("receipt at tool progress cleanup %+v, %v", stored, err)
					}
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if final, err := s.Progress(ctx); err != nil || final.Assistant != nil || len(final.Tools) != 0 || final.Deferred {
				t.Fatalf("completed progress %+v, %v", final, err)
			}
		})
	}
}

func awaitSessionProgress(t *testing.T, ctx context.Context, s *durablesession.Session, accept func(durablesession.Progress) bool) durablesession.Progress {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		p, err := s.Progress(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if accept(p) {
			return p
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

type progressTestTool struct {
	run func(context.Context, func(string)) ([]agent.Block, error)
}

func toolForProgressTest(run func(context.Context, func(string)) ([]agent.Block, error)) agent.Tool {
	return progressTestTool{run: run}
}

func (progressTestTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: "progress-tool", Parameters: json.RawMessage(`{"type":"object"}`)}
}

func (progressTestTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplaySafe }

func (t progressTestTool) Execute(ctx context.Context, _ json.RawMessage, progress func(string)) ([]agent.Block, error) {
	return t.run(ctx, progress)
}

const liveProgressCrashExit = 89

func TestLiveProgressProcessRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow subprocess/e2e test in -short mode")
	}
	for _, mode := range []string{"assistant", "tool"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			file := filepath.Join(t.TempDir(), "progress.sqlite")
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLiveProgressCrashProcess$")
			cmd.Env = append(os.Environ(), "DURA_LIVE_PROGRESS_FILE="+file, "DURA_LIVE_PROGRESS_CRASH="+mode)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != liveProgressCrashExit {
				t.Fatalf("crash subprocess: %v\n%s", err, output)
			}

			cfg := sdk.Config{Model: "progress", Provider: progressProvider(func(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				if slices.ContainsFunc(req.Messages, func(m agent.Message) bool {
					return slices.ContainsFunc(m.Content, func(b agent.Block) bool { return strings.Contains(b.Text, "stored progress") })
				}) {
					return agent.Reply{}, errors.New("model received an interrupted partial as context")
				}
				reply, _ := textReply("recovered answer")
				return reply, nil
			}), Tools: []agent.Tool{toolForProgressTest(func(_ context.Context, progress func(string)) ([]agent.Block, error) {
				progress("new output")
				return []agent.Block{progressText("recovered tool")}, nil
			})}}
			s, err := durablesession.Open(ctx, file, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			first, err := s.Progress(ctx)
			if err != nil || first.Deferred {
				t.Fatalf("reopened progress %+v, %v", first, err)
			}
			if mode == "assistant" {
				if first.Assistant == nil || !first.Assistant.Interrupted || first.Assistant.Message.Content[0].Text != "stored progress" {
					t.Fatalf("reopened assistant %+v", first.Assistant)
				}
				if got := s.Messages(); len(got) != 1 || got[0].Role != "user" {
					t.Fatalf("transcript after assistant crash %+v", got)
				}
			} else if len(first.Tools) != 1 || first.Tools[0].Status != durablesession.ToolInterrupted || first.Tools[0].Output != "stored progress" {
				t.Fatalf("reopened tools %+v", first.Tools)
			}
			if err := s.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			final, err := s.Progress(ctx)
			if err != nil || final.Assistant != nil || len(final.Tools) != 0 {
				t.Fatalf("progress after resume %+v, %v", final, err)
			}
			messages := s.Messages()
			if last := messages[len(messages)-1]; last.Role != "assistant" || last.Content[0].Text != "recovered answer" {
				t.Fatalf("resumed answer %+v", last)
			}
		})
	}
}

func TestLiveProgressCrashProcess(t *testing.T) {
	file := os.Getenv("DURA_LIVE_PROGRESS_FILE")
	if file == "" {
		t.Skip("crash subprocess helper")
	}
	mode := os.Getenv("DURA_LIVE_PROGRESS_CRASH")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var s *durablesession.Session
	crashAfterPartial := func(isStored func(durablesession.Progress) bool, emit func(string) error) error {
		if err := emit("stored progress"); err != nil {
			return err
		}
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			progress, err := s.Progress(ctx)
			if err != nil {
				return err
			}
			if !progress.Deferred && isStored(progress) {
				break
			}
			select {
			case <-tick.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err := emit(" volatile suffix"); err != nil {
			return err
		}
		progress, err := s.Progress(ctx)
		if err != nil || !progress.Deferred {
			return fmt.Errorf("volatile suffix should be visible ahead of storage: %+v, %w", progress, err)
		}
		os.Exit(liveProgressCrashExit)
		return nil
	}
	cfg := sdk.Config{Model: "progress", Provider: progressProvider(func(_ context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
		if mode == "tool" {
			reply, _ := toolReply("call", "progress-tool", "{}")
			return reply, nil
		}
		return agent.Reply{}, crashAfterPartial(func(p durablesession.Progress) bool {
			return p.Assistant != nil && len(p.Assistant.Message.Content) > 0 && p.Assistant.Message.Content[0].Text == "stored progress"
		}, func(text string) error { return emit(progressText(text)) })
	}), Tools: []agent.Tool{toolForProgressTest(func(_ context.Context, progress func(string)) ([]agent.Block, error) {
		return nil, crashAfterPartial(func(p durablesession.Progress) bool {
			return len(p.Tools) == 1 && p.Tools[0].Output == "stored progress"
		}, func(text string) error { progress(text); return nil })
	})}}
	var err error
	s, err = durablesession.Open(ctx, file, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	t.Fatalf("generation returned before process interruption: %v", s.Prompt(ctx, "question"))
}

func TestAbortedAssistantClearsProgress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	provider := progressProvider(func(ctx context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
		if err := emit(progressText("incomplete")); err != nil {
			return agent.Reply{}, err
		}
		<-ctx.Done()
		return agent.Reply{}, ctx.Err()
	})
	s, err := durablesession.OpenMemory(ctx, sdk.Config{Provider: provider, Model: "progress"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "question") }()
	awaitSessionProgress(t, ctx, s, func(p durablesession.Progress) bool {
		return p.Assistant != nil && len(p.Assistant.Message.Content) != 0
	})
	s.Abort()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	progress, err := s.Progress(ctx)
	if err != nil || progress.Assistant != nil || progress.Deferred || s.HasPending() {
		t.Fatalf("aborted progress %+v, %v", progress, err)
	}
	if messages := s.Messages(); len(messages) != 1 || messages[0].Role != "user" {
		t.Fatalf("aborted transcript %+v", messages)
	}
}

func TestConversationStateDocumentSnapshotRetention50Turns(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dbPath := filepath.Join(t.TempDir(), "retention-50.sqlite")
	provider := progressProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		reply, _ := textReply("ok")
		return reply, nil
	})
	s, err := durablesession.Open(ctx, dbPath, sdk.Config{Provider: provider, Model: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 50 {
		if err := s.Prompt(ctx, fmt.Sprintf("turn-%d", i)); err != nil {
			t.Fatalf("turn %d: %v", i, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(dbPath), RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	var convRows int
	if err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM documents d
		JOIN document_records r ON r.id = d.document_id
		WHERE r.key = 'dura.conversation'
	`).Scan(&convRows); err != nil {
		t.Fatal(err)
	}
	if convRows != 1 {
		t.Fatalf("dura.conversation retained %d rows after 50 turns, want 1", convRows)
	}

	var maxChangesLen int
	if err := db.QueryRowContext(ctx, `SELECT COALESCE(MAX(length(changes)), 0) FROM commits`).Scan(&maxChangesLen); err != nil {
		t.Fatal(err)
	}
	if maxChangesLen > 2 {
		t.Fatalf("commits.changes max len = %d, want <= 2 ('{}')", maxChangesLen)
	}
}

func TestLiveProgressZeroSQLiteWritesDuringStreamingAndTimerFlush(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dbPath := filepath.Join(t.TempDir(), "streaming-zero-tx.sqlite")

	streamReady := make(chan struct{})
	releaseStream := make(chan struct{})
	provider := progressProvider(func(ctx context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
		for i := range 50 {
			if err := emit(progressText(fmt.Sprintf("tok-%d ", i))); err != nil {
				return agent.Reply{}, err
			}
		}
		close(streamReady)
		select {
		case <-releaseStream:
		case <-ctx.Done():
			return agent.Reply{}, ctx.Err()
		}
		reply, _ := textReply("done")
		return reply, nil
	})

	// Long flush interval ensures timer does not fire while streaming.
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: provider, Model: "fixture",
	}, durablesession.Options{ProgressFlushInterval: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(dbPath), RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "stream please") }()
	<-streamReady

	// Check in-memory live progress has all 50 tokens with Deferred=true.
	prog, err := s.Progress(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if prog.Assistant == nil || !prog.Deferred || !strings.Contains(prog.Assistant.Message.Content[0].Text, "tok-49") {
		t.Fatalf("expected in-memory deferred progress with tok-49, got %+v", prog)
	}

	var seqBefore int64
	if err := db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM commits`).Scan(&seqBefore); err != nil {
		t.Fatal(err)
	}
	// Verify SQLite live document does NOT contain streamed deltas yet (0 SQLite writes during streaming).
	snapBefore, err := durablesession.InspectSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if snapBefore.Progress.Assistant != nil && len(snapBefore.Progress.Assistant.Message.Content) > 0 {
		t.Fatalf("expected 0 streamed deltas persisted before flush timer, got %+v", snapBefore.Progress.Assistant)
	}

	close(releaseStream)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var seqAfter int64
	if err := db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM commits`).Scan(&seqAfter); err != nil {
		t.Fatal(err)
	}
	if seqAfter <= seqBefore {
		t.Fatalf("expected authoritative completion commit after streaming: before=%d after=%d", seqBefore, seqAfter)
	}
}

func TestLiveProgressEpochGuardBlocksStaleFlushOverwrite(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dbPath := filepath.Join(t.TempDir(), "epoch-guard.sqlite")

	flushEntered := make(chan struct{})
	releaseFlush := make(chan struct{})
	var hookOnce sync.Once

	streamDone := make(chan struct{})
	provider := progressProvider(func(_ context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
		if err := emit(progressText("stale-partial-text")); err != nil {
			return agent.Reply{}, err
		}
		// Wait until background flush goroutine has captured (epoch, "stale-partial-text")
		// and paused right before entering SQLite transaction.
		select {
		case <-flushEntered:
		case <-ctx.Done():
			return agent.Reply{}, ctx.Err()
		}
		reply, _ := textReply("final-answer")
		return reply, nil
	})

	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: provider, Model: "fixture",
	}, durablesession.Options{
		ProgressFlushInterval: 15 * time.Millisecond,
		TestHook: func(event string) error {
			if event == "live_progress_before_flush_tx" {
				hookOnce.Do(func() {
					close(flushEntered)
					<-releaseFlush
				})
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	go func() {
		defer close(streamDone)
		if err := s.Prompt(ctx, "hello"); err != nil {
			t.Errorf("Prompt: %v", err)
		}
	}()

	// Wait for the prompt to finish completely (authoritative clearProgress has bumped epoch & cleared SQLite).
	select {
	case <-streamDone:
	case <-ctx.Done():
		close(releaseFlush)
		t.Fatal(ctx.Err())
	}

	// Now allow the stale background flush goroutine to run its SQLite transaction!
	close(releaseFlush)

	// Close drains the in-flight flush goroutine cleanly before closing SQLite.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Independent read-only snapshot MUST show cleared progress, NOT "stale-partial-text".
	snap, err := durablesession.InspectSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Progress.Assistant != nil || len(snap.Progress.Tools) != 0 {
		t.Fatalf("stale flush overwrote cleared live progress in SQLite: %+v", snap.Progress)
	}
}
