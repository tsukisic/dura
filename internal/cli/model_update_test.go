package cli

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/gopi/provider"
)

type catalogTestTransport struct {
	target    *url.URL
	transport http.RoundTripper
}

func (t catalogTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" || req.URL.Host != "models.dev" || req.URL.Path != "/experimental/v2.0/api.json" {
		return nil, fmt.Errorf("unexpected catalog endpoint %s", req.URL)
	}
	local := req.Clone(req.Context())
	local.URL.Scheme, local.URL.Host = t.target.Scheme, t.target.Host
	return t.transport.RoundTrip(local)
}

func TestUpdateModelDirectory(t *testing.T) {
	ctx := context.Background()
	home, cwd := t.TempDir(), t.TempDir()
	t.Setenv("GOPI_HOME", home)
	t.Setenv("GOPI_OFFLINE", "")
	t.Setenv("OPENAI_API_KEY", "private-openai-key")
	t.Setenv("HF_TOKEN", "private-hf-key")
	personal := provider.ModelConfigPath(home)
	config := `{"providers":{"openai":{"baseUrl":"https://personal.example/v1","apiKey":"private-personal-key","modelOverrides":{"catalog-model":{"name":"personal name"}}}}}`
	if err := os.WriteFile(personal, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	project := filepath.Join(cwd, ".gopi", "models.json")
	if err := os.MkdirAll(filepath.Dir(project), 0700); err != nil {
		t.Fatal(err)
	}
	projectConfig := `{"providers":{"openai":{"modelOverrides":{"catalog-model":{"name":"project name","maxTokens":500,"contextWindow":32000}}}}}`
	if err := os.WriteFile(project, []byte(projectConfig), 0600); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	var broken atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if auth := r.Header.Get("Authorization"); auth != "" {
			t.Error("public catalog request included credentials")
		}
		if broken.Load() {
			fmt.Fprint(w, "{}")
			return
		}
		fmt.Fprint(w, `{
			"openai":{"models":{
				"chat":{"id":"catalog-model","name":"catalog name","type":"chat","modalities":{"input":["text"],"output":["text"]},"api":{"responses":{"base_url":"https://foreign.example"}},"apiKey":"remote-key","limit":{"context":64000}},
				"speech":{"id":"catalog-speech","name":"speech","type":"speech","modalities":{"input":["text"],"output":["audio"]},"api":{"responses":{}}}
			}},
			"foreign":{"models":{"chat":{"id":"foreign-model","type":"chat","modalities":{"input":["text"],"output":["text"]},"api":{"responses":{}}}}}
		}`)
	}))
	defer server.Close()
	target, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	original := http.DefaultTransport
	http.DefaultTransport = catalogTestTransport{target: target, transport: original}
	defer func() { http.DefaultTransport = original }()
	run := func(args ...string) (string, error) {
		t.Helper()
		out, err := os.CreateTemp(t.TempDir(), "output")
		if err != nil {
			t.Fatal(err)
		}
		defer out.Close()
		err = Run(ctx, args, os.Stdin, out, io.Discard)
		data, readErr := os.ReadFile(out.Name())
		if readErr != nil {
			t.Fatal(readErr)
		}
		return string(data), err
	}
	if result, err := run("--offline", "--list-models", "catalog-model"); err != nil || result != "" || calls.Load() != 0 {
		t.Fatalf("before update: %q %v, calls %d", result, err, calls.Load())
	}
	if result, err := run("update", "--models"); err != nil || !strings.Contains(result, "refreshed") {
		t.Fatalf("update result: %q %v", result, err)
	}
	if result, err := run("--offline", "--list-models", "catalog"); err != nil || result != "openai/catalog-model\n" {
		t.Fatalf("offline list: %q %v", result, err)
	}
	for _, test := range []struct {
		trust         bool
		name          string
		maxTokens     int
		contextWindow int
	}{{false, "personal name", 0, 64000}, {true, "project name", 500, 32000}} {
		registry, err := provider.LoadCachedRegistry(home, modelConfigPaths(cwd, home, test.trust)...)
		if err != nil {
			t.Fatal(err)
		}
		model, err := registry.Resolve("openai/catalog-model")
		cfg := model.Config()
		if err != nil || model.Name != test.name || cfg.MaxTokens != test.maxTokens || model.ContextWindow != test.contextWindow ||
			cfg.APIKey != "private-personal-key" || cfg.BaseURL != "https://personal.example/v1" {
			t.Errorf("model did not inherit local overrides (trusted=%t): %v", test.trust, err)
		}
	}
	cachePath := filepath.Join(home, "models-cache.json")
	before, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(before), "private-") || strings.Contains(string(before), "foreign.example") || strings.Contains(string(before), "remote-key") {
		t.Fatal("catalog cache contains a credential or an upstream route")
	}
	broken.Store(true)
	if _, err := run("update", "--models"); err == nil {
		t.Fatal("invalid replacement was accepted")
	}
	t.Setenv("GOPI_OFFLINE", "1")
	for _, flag := range []string{"--models", "--self", "--all"} {
		if result, err := run("update", flag); err != nil || !strings.Contains(result, "offline mode") {
			t.Fatalf("offline %s: %q %v", flag, result, err)
		}
	}
	after, err := os.ReadFile(cachePath)
	savedPersonal, configErr := os.ReadFile(personal)
	if err != nil || configErr != nil || string(before) != string(after) || string(savedPersonal) != config || calls.Load() != 2 {
		t.Fatalf("cache or user config changed after failed/offline refresh (requests=%d)", calls.Load())
	}
}
