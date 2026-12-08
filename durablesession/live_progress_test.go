package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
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
			defer s.Close()
			watch, err := s.WatchProgress(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if initial, err := watch.Next(ctx); err != nil || initial.Assistant != nil || len(initial.Tools) != 0 {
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

			assistant := awaitSessionProgress(t, ctx, watch, func(p durablesession.Progress) bool {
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
			running := awaitSessionProgress(t, ctx, watch, func(p durablesession.Progress) bool {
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

func awaitSessionProgress(t *testing.T, ctx context.Context, watch *durablesession.ProgressSubscription, accept func(durablesession.Progress) bool) durablesession.Progress {
	t.Helper()
	for {
		p, err := watch.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if accept(p) {
			return p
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
			defer s.Close()
			watch, err := s.WatchProgress(ctx)
			if err != nil {
				t.Fatal(err)
			}
			first, err := watch.Next(ctx)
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
	defer s.Close()
	watch, err := s.WatchProgress(ctx)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Prompt(ctx, "question") }()
	awaitSessionProgress(t, ctx, watch, func(p durablesession.Progress) bool {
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
