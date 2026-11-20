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
	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/internal/providercap"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/session"
)

type deferredRouteFixture struct {
	streams int
	polls   int
	cancels int
}

func (p *deferredRouteFixture) Stream(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	if req.Model != "native-model" || req.System != "patched" {
		return agent.Reply{}, errors.New("route did not forward the native model and patched request")
	}
	p.streams++
	return agent.Reply{StopReason: "deferred", Deferred: &agent.DeferredResponse{Token: "route-job", PollAfter: time.Nanosecond}}, nil
}

func (p *deferredRouteFixture) PollDeferred(_ context.Context, model, token string, _ func(agent.Block) error) (agent.Reply, error) {
	if model != "native-model" || token != "route-job" {
		return agent.Reply{}, errors.New("poll reached the wrong route")
	}
	p.polls++
	return hookTextReply(), nil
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
			cfg := provider.Config{API: provider.OpenAIChatCompletions, APIKey: "fixture"}
			base := &deferredRouteFixture{}
			routes := &modelRoutes{
				direct: &cfg, registry: &modelCatalog{},
				newProvider: func(provider.Config) (agent.Provider, error) { return base, nil },
			}
			var selected agent.Provider = routes
			selector := "native-model:off"
			if pinned {
				path := filepath.Join(t.TempDir(), "models.json")
				models := `{"providers":{"fixture":{"api":"openai-completions","baseUrl":"https://fixture.example/v1","apiKeyEnv":"GOPI_DEFERRED_ROUTE_KEY","models":[{"id":"native-model"}]}}}`
				t.Setenv("GOPI_DEFERRED_ROUTE_KEY", "fixture")
				if err := os.WriteFile(path, []byte(models), 0600); err != nil {
					t.Fatal(err)
				}
				registry, err := provider.LoadRegistry(path)
				if err != nil {
					t.Fatal(err)
				}
				live, err := provider.LoadRegistry()
				if err != nil {
					t.Fatal(err)
				}
				routes.direct = nil
				routes.registry.live.Store(live)
				selected = modelExecution{routes: routes, registry: registry}
				selector = "fixture/native-model"
			}
			var requests int
			hooks := extensions.Hooks{
				Version: "route-fixture",
				BeforeRequest: func(context.Context, agent.Request) (extensions.RequestPatch, error) {
					requests++
					system := "patched"
					return extensions.RequestPatch{System: &system}, nil
				},
			}
			wrapped := hooks.WrapProvider(provider.Retry(selected, provider.RetryConfig{MaxAttempts: 1}))
			sessionConfig := session.Config{Provider: wrapped, Model: selector}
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
			if requests != 1 || base.streams != 1 || base.polls != 1 || base.cancels != 1 {
				t.Fatalf("request hooks=%d streams=%d polls=%d cancels=%d", requests, base.streams, base.polls, base.cancels)
			}
		})
	}

	cfg := provider.Config{API: provider.OpenAIChatCompletions, APIKey: "fixture"}
	plainRoute := &modelRoutes{direct: &cfg, registry: &modelCatalog{}}
	hooks := extensions.Hooks{Version: "plain"}
	plain := hooks.WrapProvider(provider.Retry(plainRoute, provider.RetryConfig{MaxAttempts: 1}))
	if _, ok := plain.(agent.DeferredProvider); ok {
		t.Fatal("plain provider advertised deferred execution")
	}
	if deferred := providercap.Deferred[agent.DeferredProvider](plain, "native-model:off"); deferred != nil {
		t.Fatalf("plain route resolved deferred capability: %T", deferred)
	}
}
