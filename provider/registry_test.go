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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
)

func TestRegistryRoutingAndThinking(t *testing.T) {
	t.Setenv("GOPI_REGISTRY_TEST_KEY", "model-key")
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
	content := fmt.Sprintf(`{"aliases":{"local":"test/org/model:latest:high"},"providers":{"test":{"api":"openai-completions","baseUrl":%q,"apiKeyEnv":"GOPI_REGISTRY_TEST_KEY","models":[{"id":"org/model:latest","reasoning":true,"thinkingLevelMap":{"high":"custom-high"}}]}}}`, server.URL+"/v1")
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
	t.Setenv("GOPI_VERSION_KEY", "key-from-env")
	endpoint := load(`{"endpoints":{"local":{"baseUrl":"https://example.net/v1","apiKeyEnv":"GOPI_VERSION_KEY"}}}`)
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
