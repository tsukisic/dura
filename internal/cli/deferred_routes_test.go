package cli

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/internal/providercap"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/session"
)

type deferredRouteFixture struct {
	streams int
	polls   int
	cancels int
}

func (p *deferredRouteFixture) Stream(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	if req.Model != "native-model" || req.System != "fixture" {
		return agent.Reply{}, errors.New("route did not forward the native model and system prompt")
	}
	p.streams++
	return agent.Reply{StopReason: "deferred", Deferred: &agent.DeferredResponse{Token: "route-job", PollAfter: time.Nanosecond}}, nil
}

func (p *deferredRouteFixture) PollDeferred(_ context.Context, model, token string, _ func(agent.Block) error) (agent.Reply, error) {
	if model != "native-model" || token != "route-job" {
		return agent.Reply{}, errors.New("poll reached the wrong route")
	}
	p.polls++
	return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done"}}}, nil
}

func (p *deferredRouteFixture) CancelDeferred(_ context.Context, model, token string) error {
	if model != "native-model" || token != "route-job" {
		return errors.New("cancel reached the wrong route")
	}
	p.cancels++
	return nil
}

func TestSDKDeferredModelRoutes(t *testing.T) {
	for _, pinned := range []bool{false, true} {
		name := "live"
		if pinned {
			name = "pinned"
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "models.json")
			models := `{"providers":{
				"fixture":{"api":"openai-completions","baseUrl":"https://fixture.example/v1","apiKeyEnv":"GOPI_DEFERRED_ROUTE_KEY","models":[{"id":"native-model"}]},
				"plain":{"api":"openai-completions","baseUrl":"https://plain.example/v1","models":[{"id":"stream-model"}]}
			}}`
			t.Setenv("GOPI_DEFERRED_ROUTE_KEY", "fixture")
			if err := os.WriteFile(path, []byte(models), 0600); err != nil {
				t.Fatal(err)
			}
			registry, err := provider.LoadRegistry(path)
			if err != nil {
				t.Fatal(err)
			}
			base := &deferredRouteFixture{}
			routes := newModelRoutes(registry)
			routes.newProvider = func(config provider.Config) (agent.Provider, error) {
				switch config.BaseURL {
				case "https://fixture.example/v1":
					return provider.Retry(base, provider.RetryConfig{MaxAttempts: 1}), nil
				case "https://plain.example/v1":
					return provider.New(config)
				default:
					return nil, errors.New("unexpected model route")
				}
			}
			var selected agent.Provider = routes
			selector := "fixture/native-model"
			if pinned {
				live, err := provider.LoadRegistry()
				if err != nil {
					t.Fatal(err)
				}
				selected = routes.execution()
				routes.registry.Store(live)
			}
			wrapped := provider.Retry(selected, provider.RetryConfig{MaxAttempts: 1})
			plainSelector := "plain/stream-model"
			for _, route := range []string{selector, plainSelector} {
				want := registry.ModelRouteVersion(route)
				if got := providercap.ModelRouteVersion(wrapped, route); want == "" || got != want {
					t.Fatalf("wrapped route version for %s = %q, want nonempty %q", route, got, want)
				}
			}
			if deferred := providercap.Deferred[agent.DeferredProvider](wrapped, plainSelector); deferred != nil {
				t.Fatalf("plain route resolved deferred capability: %T", deferred)
			}
			sessionConfig := sdk.Config{Provider: wrapped, Model: selector, System: "fixture"}
			if pinned {
				s, err := durablesession.OpenMemory(t.Context(), sessionConfig)
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				if err := s.Prompt(t.Context(), "route this"); err != nil {
					t.Fatal(err)
				}
			} else {
				s, err := session.New(sessionConfig)
				if err != nil {
					t.Fatal(err)
				}
				if err := s.Prompt(t.Context(), "route this"); err != nil {
					t.Fatal(err)
				}
			}
			deferred := providercap.Deferred[agent.DeferredProvider](wrapped, selector)
			if deferred == nil {
				t.Fatal("wrapped route lost the deferred capability")
			}
			if err := deferred.CancelDeferred(t.Context(), selector, "route-job"); err != nil {
				t.Fatal(err)
			}
			if base.streams != 1 || base.polls != 1 || base.cancels != 1 {
				t.Fatalf("streams=%d polls=%d cancels=%d", base.streams, base.polls, base.cancels)
			}
		})
	}

	registry, err := provider.LoadRegistry()
	if err != nil {
		t.Fatal(err)
	}
	plainRoute := newModelRoutes(registry)
	plain := provider.Retry(plainRoute, provider.RetryConfig{MaxAttempts: 1})
	if _, ok := plain.(agent.DeferredProvider); ok {
		t.Fatal("plain provider advertised deferred execution")
	}
	if deferred := providercap.Deferred[agent.DeferredProvider](plain, "openai/gpt-6.2-sol:off"); deferred != nil {
		t.Fatalf("plain route resolved deferred capability: %T", deferred)
	}
}
