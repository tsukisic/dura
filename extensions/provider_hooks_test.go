package extensions

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

type lifecycleProviderFixture struct {
	events *[]string
}

func (p lifecycleProviderFixture) Stream(ctx context.Context, request agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	if request.System != "from outer hook" || request.Messages[len(request.Messages)-1].Content[0].Text != "from input hook" {
		return agent.Reply{}, errors.New("model request missed submission hooks")
	}
	*p.events = append(*p.events, "stream")
	agent.NotifyProviderResponse(ctx, agent.ProviderResponse{Model: request.Model, Status: 202})
	return agent.Reply{StopReason: "deferred", Deferred: &agent.DeferredResponse{Token: "job", PollAfter: time.Nanosecond}}, nil
}

func (p lifecycleProviderFixture) PollDeferred(ctx context.Context, model, token string, _ func(agent.Block) error) (agent.Reply, error) {
	*p.events = append(*p.events, "poll")
	agent.NotifyProviderResponse(ctx, agent.ProviderResponse{Model: model, Status: 200})
	return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done"}}}, nil
}

func (lifecycleProviderFixture) CancelDeferred(context.Context, string, string) error { return nil }

func (p lifecycleProviderFixture) BeforeAgentStart(context.Context, agent.AgentStart) (agent.AgentStartPatch, error) {
	*p.events = append(*p.events, "base start")
	system := "from base start"
	return agent.AgentStartPatch{SystemPrompt: &system}, nil
}

func (p lifecycleProviderFixture) BeforeSessionChange(context.Context, agent.SessionTransition) error {
	*p.events = append(*p.events, "base before switch")
	return nil
}

func (p lifecycleProviderFixture) AfterSessionChange(agent.SessionTransition) {
	*p.events = append(*p.events, "base after switch")
}

func (p lifecycleProviderFixture) BeforeCompaction(context.Context, agent.CompactionEvent) (*agent.CompactionPatch, error) {
	*p.events = append(*p.events, "base before compact")
	return &agent.CompactionPatch{Summary: "base summary"}, nil
}

func (p lifecycleProviderFixture) AfterCompaction(agent.CompactionEvent) {
	*p.events = append(*p.events, "base after compact")
}

func TestProviderLifecycleHooksThroughSDK(t *testing.T) {
	var events []string
	base := lifecycleProviderFixture{events: &events}
	hooks := Hooks{
		Input: func(_ context.Context, message agent.Message) (agent.Message, error) {
			message.Content[0].Text = "from input hook"
			return message, nil
		},
		lifecycleHooks: lifecycleHooks{
			beforeAgentStart: func(_ context.Context, event agent.AgentStart) (agent.AgentStartPatch, error) {
				if event.SystemPrompt != "from base start" {
					return agent.AgentStartPatch{}, errors.New("base start patch was lost")
				}
				events = append(events, "start")
				system := "from outer hook"
				return agent.AgentStartPatch{SystemPrompt: &system}, nil
			},
			beforeSessionChange: func(context.Context, agent.SessionTransition) error {
				events = append(events, "before switch")
				return nil
			},
			afterSessionChange: func(agent.SessionTransition) {
				events = append(events, "after switch")
			},
			beforeCompaction: func(context.Context, agent.CompactionEvent) (*agent.CompactionPatch, error) {
				events = append(events, "before compact")
				return nil, nil
			},
			afterCompaction: func(event agent.CompactionEvent) {
				events = append(events, "after compact "+event.Summary)
			},
			providerResponse: func(agent.ProviderResponse) { events = append(events, "HTTP") },
			modelResponse:    func(r modelResponse) { events = append(events, "model "+r.StopReason) },
		},
	}
	config := provider.RetryConfig{MaxAttempts: 1}
	wrapped := provider.Retry(hooks.WrapProvider(provider.Retry(base, config)), config)
	if _, ok := wrapped.(agent.DeferredProvider); !ok {
		t.Fatal("retry and hooks lost the deferred interface")
	}
	w, err := workspace.Open(t.Context(), "", "session", session.Config{Provider: wrapped, Model: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for range 2 {
		if err := w.Prompt(t.Context(), "original"); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Compact(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if err := w.Switch(t.Context(), ""); err != nil {
		t.Fatal(err)
	}
	prompt := []string{"base start", "start", "stream", "HTTP", "model deferred", "poll", "HTTP", "model stop"}
	want := slices.Concat(prompt, prompt, []string{
		"base before compact", "before compact", "base after compact", "after compact base summary",
		"base before switch", "before switch", "base after switch", "after switch",
	})
	if !slices.Equal(events, want) {
		t.Fatalf("hooks = %v, want %v", events, want)
	}
}
