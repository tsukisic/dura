package provider_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/provider"
)

func TestRegistryRoutingAndThinking(t *testing.T) {
	t.Setenv("DURA_REGISTRY_TEST_KEY", "model-key")
	requests := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer model-key" {
			t.Errorf("wrong route or credential: %s", r.URL.Path)
		}
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		requests <- string(raw)
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "models.json")
	content := fmt.Sprintf(`{"aliases":{"local":"test/org/model:latest:high"},"providers":{"test":{"api":"openai-completions","baseUrl":%q,"apiKeyEnv":"DURA_REGISTRY_TEST_KEY","models":[{"id":"org/model:latest","reasoning":true,"thinkingLevelMap":{"high":"custom-high"}}]}}}`, server.URL+"/v1")
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	registry, err := provider.LoadRegistry(path)
	if err != nil {
		t.Fatal(err)
	}
	models, err := registry.ResolveAll([]string{"gpt", "local"})
	if err != nil || len(models) != 2 || models[0].API != provider.OpenAIResponses || models[1].Thinking != provider.ThinkingHigh {
		t.Fatalf("ResolveAll = %+v, %v", models, err)
	}
	if _, err := registry.Resolve("local:max"); err == nil {
		t.Fatal("expected an unsupported thinking level error")
	}
	reply, err := registry.Stream(context.Background(), agent.Request{Model: models[1].Selector()}, nil)
	if err != nil || len(reply.Content) != 1 || reply.Content[0].Text != "ok" {
		t.Fatalf("Stream = %+v, %v", reply, err)
	}
	body := <-requests
	for _, field := range []string{`"model":"org/model:latest"`, `"reasoning_effort":"custom-high"`} {
		if !strings.Contains(body, field) {
			t.Errorf("missing %s in %s", field, body)
		}
	}
}

func TestRetryStopsAtFirstBlock(t *testing.T) {
	for _, emitFirst := range []bool{false, true} {
		t.Run(fmt.Sprint(emitFirst), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					if emitFirst {
						fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
					} else {
						w.WriteHeader(http.StatusTooManyRequests)
					}
					return
				}
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			}))
			defer server.Close()
			client, err := provider.New(provider.Config{API: provider.OpenAIChatCompletions, BaseURL: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			retry := provider.Retry(client, provider.RetryConfig{InitialBackoff: time.Millisecond})
			_, err = retry.Stream(context.Background(), agent.Request{Model: "example"}, nil)
			if emitFirst {
				if !errors.Is(err, io.ErrUnexpectedEOF) || calls.Load() != 1 {
					t.Fatalf("partial output returned error %v after %d calls", err, calls.Load())
				}
			} else if err != nil || calls.Load() != 2 {
				t.Fatalf("retry returned error %v after %d calls", err, calls.Load())
			}
		})
	}
}

func TestModelRouteVersionIgnoresCredentialsAndHTTPClient(t *testing.T) {
	path := filepath.Join(t.TempDir(), "models.json")
	load := func(config string) *provider.Registry {
		t.Helper()
		if err := os.WriteFile(path, []byte(config), 0600); err != nil {
			t.Fatal(err)
		}
		registry, err := provider.LoadRegistry(path)
		if err != nil {
			t.Fatal(err)
		}
		return registry
	}
	t.Setenv("DURA_VERSION_KEY", "key-from-env")
	endpoint := load(`{"endpoints":{"local":{"baseUrl":"https://example.net/v1","apiKeyEnv":"DURA_VERSION_KEY"}}}`)
	explicit := load(`{"providers":{"local":{"baseUrl":"https://example.net/v1","api":"openai-responses","apiKey":"literal-key"}}}`)
	selector := "local/same:off"
	left, err := endpoint.Resolve(selector)
	if err != nil {
		t.Fatal(err)
	}
	right, err := explicit.Resolve(selector)
	if err != nil {
		t.Fatal(err)
	}
	if left.Config().HTTPClient == nil || right.Config().HTTPClient != nil || left.Config().APIKey == right.Config().APIKey {
		t.Fatal("fixture must resolve different credentials and clients")
	}
	a, b := endpoint.ModelRouteVersion(selector), explicit.ModelRouteVersion(selector)
	if a == "" || a != b {
		t.Fatalf("versions differ for identical route: %q, %q", a, b)
	}
}

func modelSelectors(models []provider.Model) []string {
	out := make([]string, 0, len(models))
	for _, m := range models {
		out = append(out, m.Selector())
	}
	return out
}

func TestEndpointCatalogFiltersNonChatModels(t *testing.T) {
	t.Setenv("OPENAI_API_KEY", "")
	t.Setenv("DEEPSEEK_API_KEY", "")

	mixedServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"data":[
			{"id":"chat-responses","kind":"chat","native_endpoints":["/v1/responses"]},
			{"id":"chat-completions","kind":"CHAT","native_endpoints":["/v1/chat/completions"]},
			{"id":"legacy-openai"},
			{"id":"router-group","reasoning_levels":["low","high"]},
			{"id":"text-embedding-3","kind":"embedding","native_endpoints":["/v1/embeddings"]},
			{"id":"bge-rerank","kind":"rerank","native_endpoints":["/v1/rerank"]},
			{"id":"image-gen","kind":"image"},
			{"id":"audio-tts","kind":"audio"},
			{"id":"embed-endpoint-only","native_endpoints":["/v1/embeddings"]},
			{"id":"rerank-endpoint-only","native_endpoints":["/v1/rerank"]},
			{"id":"mismatched-chat","kind":"chat","native_endpoints":["/v1/embeddings"]}
		]}`)
	}))
	defer mixedServer.Close()

	home := t.TempDir()
	count, err := provider.ConnectEndpoint(t.Context(), home, "capgate", provider.EndpointProfile{
		BaseURL: mixedServer.URL + "/v1",
	}, nil)
	if err != nil {
		t.Fatalf("ConnectEndpoint failed: %v", err)
	}
	if count != 4 {
		t.Fatalf("ConnectEndpoint count = %d, want 4", count)
	}

	reg, discErr, err := provider.LoadDiscoveredRegistry(t.Context(), provider.ModelConfigPath(home))
	if err := errors.Join(discErr, err); err != nil {
		t.Fatalf("LoadDiscoveredRegistry failed: %v", err)
	}
	want := []string{
		"capgate/chat-completions",
		"capgate/chat-responses",
		"capgate/legacy-openai",
		"capgate/router-group",
	}
	if got := modelSelectors(reg.Available()); !slices.Equal(got, want) {
		t.Fatalf("Available() = %q, want %q", got, want)
	}

	nonChatOnlyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":[
			{"id":"text-embedding-3","kind":"embedding","native_endpoints":["/v1/embeddings"]},
			{"id":"bge-rerank","native_endpoints":["/v1/rerank"]}
		]}`)
	}))
	defer nonChatOnlyServer.Close()

	if _, err := provider.ConnectEndpoint(t.Context(), t.TempDir(), "embedonly", provider.EndpointProfile{
		BaseURL: nonChatOnlyServer.URL + "/v1",
	}, nil); err == nil || !strings.Contains(err.Error(), "model catalog contains no chat models") {
		t.Fatalf("ConnectEndpoint non-chat-only err = %v, want no chat models error", err)
	}

	emptyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":[]}`)
	}))
	defer emptyServer.Close()

	if _, err := provider.ConnectEndpoint(t.Context(), t.TempDir(), "empty", provider.EndpointProfile{
		BaseURL: emptyServer.URL + "/v1",
	}, nil); err == nil || !strings.Contains(err.Error(), "model catalog contains no model IDs") {
		t.Fatalf("ConnectEndpoint empty err = %v, want no model IDs error", err)
	}
}

func TestBuiltinModelVisibility(t *testing.T) {
	t.Run("hidden when env unset and not configured, resolve still works", func(t *testing.T) {
		t.Setenv("OPENAI_API_KEY", "")
		t.Setenv("DEEPSEEK_API_KEY", "")

		reg, err := provider.LoadRegistry()
		if err != nil {
			t.Fatal(err)
		}
		if got := modelSelectors(reg.Available()); len(got) != 0 {
			t.Fatalf("Available() = %q, want empty", got)
		}
		if len(reg.List()) != 4 {
			t.Fatalf("List() len = %d, want 4", len(reg.List()))
		}
		for _, sel := range []string{"gpt", "openai/gpt-5.4", "deepseek/deepseek-flash"} {
			if _, err := reg.Resolve(sel); err != nil {
				t.Fatalf("Resolve(%q) failed: %v", sel, err)
			}
		}
		if models, err := reg.ResolveAll([]string{"gpt", "flash"}); err != nil || len(models) != 2 {
			t.Fatalf("ResolveAll = %+v, %v", models, err)
		}
	})

	t.Run("visible when env var is set", func(t *testing.T) {
		t.Setenv("OPENAI_API_KEY", "sk-openai-test")
		t.Setenv("DEEPSEEK_API_KEY", "")

		reg, err := provider.LoadRegistry()
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"openai/gpt-5.4", "openai/gpt-6.2-sol"}
		if got := modelSelectors(reg.Available()); !slices.Equal(got, want) {
			t.Fatalf("Available() = %q, want %q", got, want)
		}

		t.Setenv("OPENAI_API_KEY", "")
		t.Setenv("DEEPSEEK_API_KEY", "sk-deepseek-test")
		wantDS := []string{"deepseek/deepseek-flash", "deepseek/deepseek-reasoner"}
		if got := modelSelectors(reg.Available()); !slices.Equal(got, wantDS) {
			t.Fatalf("Available() after deepseek env = %q, want %q", got, wantDS)
		}
	})

	t.Run("visible when provider explicitly configured or overridden in models.json", func(t *testing.T) {
		t.Setenv("OPENAI_API_KEY", "")
		t.Setenv("DEEPSEEK_API_KEY", "")

		path := filepath.Join(t.TempDir(), "models.json")
		cfg := `{"providers":{"openai":{"modelOverrides":{"gpt-5.4":{"maxTokens":4096}}}}}`
		if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
			t.Fatal(err)
		}
		reg, err := provider.LoadRegistry(path)
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"openai/gpt-5.4", "openai/gpt-6.2-sol"}
		if got := modelSelectors(reg.Available()); !slices.Equal(got, want) {
			t.Fatalf("Available() = %q, want %q", got, want)
		}
	})
}
