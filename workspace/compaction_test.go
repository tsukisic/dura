package workspace_test

import (
	"context"
	"encoding/json"
	"errors"

	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/transcript"
	"github.com/tsukisic/gopi/workspace"
)

type countingTool struct{ calls atomic.Int32 }

func (*countingTool) Spec() agent.ToolSpec { return agent.ToolSpec{Name: "effect"} }

func (t *countingTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	t.calls.Add(1)
	return []agent.Block{{Type: "text", Text: "receipt"}}, nil
}

func messageText(m agent.Message) string {
	if len(m.Content) == 0 {
		return ""
	}
	return m.Content[0].Text
}

func TestOverflowRetriesOnceAndRetainsLiveToolBatch(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		for _, retrySucceeds := range []bool{true, false} {
			name := engine + "/success"
			if !retrySucceeds {
				name = engine + "/overflow-again"
			}
			t.Run(name, func(t *testing.T) {
				tool := &countingTool{}
				var modelAttempts int
				var recoveryInputs [][]agent.Message
				provider := providerFunc(func(ctx context.Context, request agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
					if len(request.Tools) == 0 {
						return reply(ctx, request, emit)
					}
					modelAttempts++
					switch modelAttempts {
					case 1:
						return reply(ctx, request, emit)
					case 2:
						return agent.Reply{Content: []agent.Block{
							{Type: "tool_call", ID: "first", Name: "effect"},
							{Type: "tool_call", ID: "second", Name: "effect"},
						}, StopReason: "tool_use"}, nil
					default:
						recoveryInputs = append(recoveryInputs, request.Messages)
						if modelAttempts == 3 || !retrySucceeds {
							return agent.Reply{}, transcript.ErrContextOverflow
						}
						return reply(ctx, request, emit)
					}
				})
				w, err := workspace.Open(t.Context(), filepath.Join(t.TempDir(), "test"), engine, sdk.Config{
					Model: "test", Provider: provider, Tools: []agent.Tool{tool},
				})
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				if err := w.Prompt(t.Context(), "earlier prompt"); err != nil {
					t.Fatal(err)
				}
				err = w.Prompt(t.Context(), "latest prompt")
				if (err == nil) != retrySucceeds {
					t.Fatalf("prompt returned %v, success expected: %t", err, retrySucceeds)
				}
				if calls := tool.calls.Load(); modelAttempts != 4 || calls != 2 {
					t.Fatalf("model called %d times and tool %d times", modelAttempts, calls)
				}
				retained := recoveryInputs[1]
				if len(retained) != 4 || !strings.HasPrefix(messageText(retained[0]), "Summary of earlier conversation:") ||
					retained[1].Role != "assistant" || len(retained[1].Content) != 2 ||
					retained[2].ToolCallID != "first" || retained[3].ToolCallID != "second" {
					t.Fatalf("recovery model input = %+v", retained)
				}
				entries := w.Entries()
				got := slices.IndexFunc(entries, func(entry transcript.Entry) bool { return entry.Type == transcript.EntryCompaction })
				if got < 0 || entries[got].Compaction.FirstKeptID != entries[3].ID {
					t.Fatalf("compaction entry = %+v", entries)
				}
			})
		}
	}
}

func TestProactiveCompactionUsesConfiguredThreshold(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			var contexts [][]agent.Message
			cfg := sdk.Config{
				Model: "test", AutoCompaction: sdk.AutoCompactionConfig{ThresholdTokens: 1, KeepLast: 1},
				Provider: providerFunc(func(ctx context.Context, request agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
					if request.System == "" {
						contexts = append(contexts, request.Messages)
					}
					return reply(ctx, request, emit)
				}),
			}
			w, err := workspace.Open(t.Context(), filepath.Join(t.TempDir(), "test"), engine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			for _, text := range []string{"first", "second"} {
				if err := w.Prompt(t.Context(), text); err != nil {
					t.Fatal(err)
				}
			}
			if len(contexts) != 2 || len(contexts[1]) != 2 || messageText(contexts[1][1]) != "second" ||
				!strings.HasPrefix(messageText(contexts[1][0]), "Summary of earlier conversation:") {
				t.Fatalf("proactive model inputs = %+v", contexts)
			}
		})
	}
}

func TestDurableOverflowRetryLimitSurvivesReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	attempts, summaries := 0, 0
	cfg := sdk.Config{Model: "test", Provider: providerFunc(
		func(ctx context.Context, request agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
			if request.System != "" {
				summaries++
				return reply(ctx, request, emit)
			}
			attempts++
			if attempts > 1 {
				return agent.Reply{}, transcript.ErrContextOverflow
			}
			return reply(ctx, request, emit)
		},
	)}
	w, err := workspace.Open(ctx, path, "durable", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.Prompt(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	w.Subscribe(func(event agent.Event) {
		if event.Type == agent.EventCompactionEnd && event.Error == "" {
			cancel()
		}
	})
	if err := w.Prompt(runCtx, "second"); err == nil {
		t.Fatal("expected interrupted model retry")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = workspace.Open(ctx, path, "durable", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if !w.HasPending() {
		t.Fatal("model retry was not restored")
	}
	if err := w.Resume(ctx); err == nil {
		t.Fatal("expected the retry to exhaust the context again")
	}
	if attempts != 3 || summaries != 1 {
		t.Fatalf("attempts=%d summaries=%d", attempts, summaries)
	}
}

func TestSetExecutionWaitsForBackgroundProviderAfterFailedSwitch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	summarizing, releaseSummary := make(chan struct{}), make(chan struct{})
	p := providerFunc(func(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
		if req.System == "You summarize conversation history for continuity." {
			close(summarizing)
			select {
			case <-releaseSummary:
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
		}
		return reply(ctx, req, emit)
	})
	dir := t.TempDir()
	w, err := workspace.Open(ctx, filepath.Join(dir, "active.sqlite"), "durable", sdk.Config{
		Model: "test", Provider: p,
		AutoCompaction: sdk.AutoCompactionConfig{BackgroundThresholdTokens: 1, KeepLast: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for _, prompt := range []string{"first", "second"} {
		if err := w.Prompt(ctx, prompt); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-summarizing:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	configuring, failConfigure := make(chan struct{}), make(chan struct{})
	switchDone := make(chan error, 1)
	configureErr := errors.New("project configuration failed")
	go func() {
		switchDone <- w.SwitchConfigured(ctx, filepath.Join(dir, "next.sqlite"), dir, func(ctx context.Context, _ workspace.SwitchExecution) error {
			close(configuring)
			select {
			case <-failConfigure:
				return configureErr
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-configuring:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	drained, err := w.SetExecution(providerFunc(reply), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	close(failConfigure)
	select {
	case err := <-switchDone:
		if !errors.Is(err, configureErr) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-drained:
		t.Fatal("old provider was reported drained while summarizing")
	default:
	}
	close(releaseSummary)
	select {
	case <-drained:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
