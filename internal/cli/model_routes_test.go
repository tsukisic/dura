package cli

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/providercap"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/sdk"
)

type streamRouteFixture struct {
	streams int
}

func (p *streamRouteFixture) Stream(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	if req.Model != "native-model" || req.System != "fixture" {
		return agent.Reply{}, errors.New("route did not forward the native model and system prompt")
	}
	p.streams++
	return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done"}}}, nil
}

func TestSDKModelRoutesThroughRetryWrapper(t *testing.T) {
	for _, pinned := range []bool{false, true} {
		name := "live"
		if pinned {
			name = "pinned"
		}
		t.Run(name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			path := filepath.Join(t.TempDir(), "models.json")
			models := `{"providers":{
				"fixture":{"api":"openai-completions","baseUrl":"https://fixture.example/v1","apiKeyEnv":"DURA_TEST_ROUTE_KEY","models":[{"id":"native-model"}]},
				"plain":{"api":"openai-completions","baseUrl":"https://plain.example/v1","models":[{"id":"stream-model"}]}
			}}`
			t.Setenv("DURA_TEST_ROUTE_KEY", "fixture")
			if err := os.WriteFile(path, []byte(models), 0600); err != nil {
				t.Fatal(err)
			}
			registry, err := provider.LoadRegistry(path)
			if err != nil {
				t.Fatal(err)
			}
			base := &streamRouteFixture{}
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
			sessionConfig := sdk.Config{Provider: wrapped, Model: selector, System: "fixture"}
			s, err := durablesession.OpenMemory(t.Context(), sessionConfig)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			}()
			if err := s.Prompt(t.Context(), "route this"); err != nil {
				t.Fatal(err)
			}
			if base.streams != 1 {
				t.Fatalf("streams=%d, want 1", base.streams)
			}
		})
	}
}
