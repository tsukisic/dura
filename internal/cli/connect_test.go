package cli

import (
	"bytes"
	"context"
	"encoding/json"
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

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/workspace"
)

func connectTestHome(t *testing.T) string {
	t.Helper()
	t.Chdir(t.TempDir())
	t.Setenv("HOME", t.TempDir())
	home := t.TempDir()
	t.Setenv("DURA_HOME", home)
	for _, key := range []string{"DURA_MODEL", "DURA_API", "DURA_BASE_URL", "DURA_API_KEY", "DURA_OFFLINE", "OPENAI_API_KEY", "DEEPSEEK_API_KEY"} {
		t.Setenv(key, "")
	}
	return home
}

func runConnectTestCLI(t *testing.T, ctx context.Context, args ...string) (string, string, error) {
	t.Helper()
	in, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	var stderr bytes.Buffer
	runErr := Run(ctx, args, in, out, &stderr)
	data, err := os.ReadFile(out.Name())
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(data)), stderr.String(), runErr
}

func endpointTestReply(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprintf(w, "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":%q}]}]}}\n\n", text)
}

func TestConnectRoutesAndOfflineCatalog(t *testing.T) {
	home := connectTestHome(t)
	t.Setenv("DURA_TEST_ENDPOINT_KEY", "scoped-key")
	var discoveryCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer scoped-key" {
			t.Errorf("%s got an unexpected credential", r.URL.Path)
		}
		if r.URL.Path == "/v1/models" {
			discoveryCalls.Add(1)
			fmt.Fprint(w, `{"data":[
				{"id":"group/ds-flash","max_output_tokens":192,"reasoning_levels":["low","high","max","ultra"]},
				{"id":"deepseek/org/model","context_window":1000000,"max_output_tokens":128,"native_endpoints":["/v1/chat/completions"],"thinking_levels":["low","max"]}
			]}`)
			return
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		switch r.URL.Path {
		case "/v1/responses":
			if body["model"] != "group/ds-flash" || body["max_output_tokens"] != float64(192) {
				t.Errorf("Responses request: %v", body)
			}
			endpointTestReply(w, "responses")
		case "/v1/chat/completions":
			if body["model"] != "deepseek/org/model" || body["max_completion_tokens"] != float64(128) || body["reasoning_effort"] != "max" {
				t.Errorf("Chat Completions request: %v", body)
			}
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"chat\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
		default:
			t.Errorf("unexpected route %q", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	ctx := t.Context()
	modelsPath := provider.ModelConfigPath(home)
	writeResourceJSON(t, modelsPath, map[string]any{
		"providers": map[string]any{
			"gateway": map[string]any{"modelOverrides": map[string]any{"deepseek/org/model": map[string]any{"contextWindow": 240000}}},
		},
	})
	if out, stderr, err := runConnectTestCLI(t, ctx, "connect", server.URL+"/v1/models", "--api-key-env", "DURA_TEST_ENDPOINT_KEY"); err != nil || !strings.Contains(out, "discovered 2 models") {
		t.Fatalf("connect stdout=%q stderr=%q err=%v", out, stderr, err)
	}
	registry, discoveryErr, err := provider.LoadDiscoveredRegistry(ctx, modelsPath)
	if err := errors.Join(discoveryErr, err); err != nil {
		t.Fatal(err)
	}
	group, err := registry.Resolve("gateway/group/ds-flash:ultra")
	if err != nil || group.ContextWindow != 0 || group.Config().ReasoningEffort != "ultra" {
		t.Fatalf("unknown context and thinking metadata: %+v, %v", group, err)
	}
	chat, err := registry.Resolve("gateway/deepseek/org/model")
	if err != nil || chat.ContextWindow != 240000 || chat.API != provider.OpenAIChatCompletions {
		t.Fatalf("explicit context override: %+v, %v", chat, err)
	}
	for _, tc := range []struct{ selector, reply string }{
		{"", "responses"},
		{"gateway/deepseek/org/model:max", "chat"},
	} {
		args := []string{"--no-session", "--no-tools", "-p"}
		if tc.selector != "" {
			args = append(args, "--model", tc.selector)
		}
		out, stderr, err := runConnectTestCLI(t, ctx, append(args, "hello")...)
		if err != nil || out != tc.reply {
			t.Fatalf("%s stdout=%q stderr=%q err=%v", tc.selector, out, stderr, err)
		}
	}
	before := discoveryCalls.Load()
	all, _, err := runConnectTestCLI(t, ctx, "--offline", "--list-models")
	if err != nil || !strings.Contains(all, "gateway/deepseek/org/model") || strings.Contains(all, "gateway/group/ds-flash") || strings.Contains(all, "openai/gpt-6.2-sol") {
		t.Fatalf("offline list stdout=%q err=%v", all, err)
	}
	if discoveryCalls.Load() != before {
		t.Fatalf("offline startup called discovery, count=%d", discoveryCalls.Load())
	}
	if _, err := os.Stat(filepath.Join(home, "endpoint-models")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected endpoint catalog on disk: %v", err)
	}
	routes := newModelRoutes(registry)
	s, err := workspace.Open(ctx, "", "durable", sdk.Config{Model: "gateway/group/ds-flash", Provider: routes})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	commands := &commandSet{routes: routes, session: s}
	var visible []string
	for _, model := range commands.AvailableModels() {
		visible = append(visible, model.Selector())
	}
	if want := []string{"gateway/deepseek/org/model", "gateway/group/ds-flash"}; !slices.Equal(visible, want) {
		t.Fatalf("picker got %q, want %q", visible, want)
	}
}

func TestExplicitModelRoutesWithoutDiscovery(t *testing.T) {
	home := connectTestHome(t)
	var discovery atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/custom/v2/models":
			discovery.Add(1)
			http.Error(w, "discovery unavailable", http.StatusServiceUnavailable)
		case "/custom/v2/chat/completions":
			var request struct{ Model string }
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Model != "org/model:latest" {
				t.Errorf("native request = %+v, %v", request, err)
			}
			fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"direct"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	root := server.URL + "/custom/v2"
	writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{
		"defaultEndpoint": "gateway",
		"endpoints": map[string]provider.EndpointProfile{
			"gateway": {BaseURL: root, API: provider.OpenAIChatCompletions},
		},
	})
	for _, route := range [][]string{
		{"--model", "gateway/org/model:latest"},
		{"--provider", "gateway", "--model", "org/model:latest"},
		{"--model", "org/model:latest"},
		{"--base-url", root, "--api", string(provider.OpenAIChatCompletions), "--model", "org/model:latest"},
	} {
		for _, offline := range []bool{false, true} {
			before := discovery.Load()
			args := append([]string{"--no-session", "--no-tools", "-p"}, route...)
			if offline {
				args = append(args, "--offline")
			}
			out, stderr, err := runConnectTestCLI(t, t.Context(), append(args, "hello")...)
			if err != nil || out != "direct" || offline != (discovery.Load() == before) {
				t.Fatalf("%v stdout=%q stderr=%q err=%v discovery=%d before=%d", args, out, stderr, err, discovery.Load(), before)
			}
		}
	}
}

func TestEndpointCredentialsStayWithConnectedURL(t *testing.T) {
	home := connectTestHome(t)
	t.Setenv("DURA_TEST_ENDPOINT_KEY", "original-key")
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" || r.Header.Get("Authorization") != "Bearer original-key" {
			t.Error("discovery request did not use the profile credential")
		}
		fmt.Fprint(w, `{"data":[{"id":"only-model"}]}`)
	}))
	defer endpoint.Close()
	overlay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("x-api-key") != "" {
			t.Error("an endpoint credential reached the overlay URL")
		}
		endpointTestReply(w, "overlay")
	}))
	defer overlay.Close()
	ctx := t.Context()
	if _, _, err := runConnectTestCLI(t, ctx, "connect", endpoint.URL, "--api-key-env", "DURA_TEST_ENDPOINT_KEY"); err != nil {
		t.Fatal(err)
	}
	path := provider.ModelConfigPath(home)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var personal map[string]any
	if err := json.Unmarshal(data, &personal); err != nil {
		t.Fatal(err)
	}
	personal["providers"] = map[string]any{"gateway": map[string]any{"apiKey": "personal-override-key"}}
	writeResourceJSON(t, path, personal)
	project, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := resources.SetTrust(project, home, true); err != nil {
		t.Fatal(err)
	}
	projectConfig := filepath.Join(project, resources.ProjectDir)
	if err := os.MkdirAll(projectConfig, 0700); err != nil {
		t.Fatal(err)
	}
	writeResourceJSON(t, provider.ModelConfigPath(projectConfig), map[string]any{
		"providers": map[string]any{"gateway": map[string]any{"baseUrl": overlay.URL + "/v1"}},
	})
	out, stderr, err := runConnectTestCLI(t, ctx, "--offline", "--model", "gateway/only-model", "--no-session", "--no-tools", "-p", "hello")
	if err != nil || out != "overlay" {
		t.Fatalf("overlay stdout=%q stderr=%q err=%v", out, stderr, err)
	}
}

func TestConnectDoesNotFollowDiscoveryRedirect(t *testing.T) {
	connectTestHome(t)
	t.Setenv("DURA_TEST_ENDPOINT_KEY", "discovery-key")
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("discovery followed a redirect")
		fmt.Fprint(w, `{"data":[{"id":"redirected"}]}`)
	}))
	defer target.Close()
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" || r.Header.Get("Authorization") != "Bearer discovery-key" {
			t.Error("discovery did not use the configured endpoint and key")
		}
		http.Redirect(w, r, target.URL+"/v1/models", http.StatusTemporaryRedirect)
	}))
	defer endpoint.Close()
	_, _, err := runConnectTestCLI(t, t.Context(), "connect", endpoint.URL, "--api-key-env", "DURA_TEST_ENDPOINT_KEY")
	if err == nil || !strings.Contains(err.Error(), "HTTP 307") {
		t.Fatalf("discovery redirect returned %v", err)
	}
}

func TestModelRoutesReadAPIKeysAndRedactErrors(t *testing.T) {
	t.Setenv("DURA_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "fixture-default")
	ctx := context.Background()
	home, cwd := t.TempDir(), t.TempDir()
	const gatewayKey = "fixture-gateway"
	t.Setenv("DURA_TEST_ENDPOINT_KEY", gatewayKey)
	requests := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.Header.Get("Authorization")
		var request struct{ Model string }
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		if request.Model == "reflect" {
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprintf(w, `{"error":{"message":%q}}`, "upstream reflected "+gatewayKey)
			return
		}
		fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()

	config := fmt.Sprintf(`{"providers":{"gateway":{"api":"openai-completions","baseUrl":%q,"apiKeyEnv":"DURA_TEST_ENDPOINT_KEY","models":[{"id":"registered"}]}}}`, server.URL+"/v1")
	if err := os.WriteFile(provider.ModelConfigPath(home), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	stream := func(opts options, want string) {
		t.Helper()
		routes, model, err := modelSetup(ctx, opts, cwd, home, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		_, err = routes.Stream(ctx, agent.Request{Model: model}, nil)
		if opts.model == "reflect" {
			var apiErr *provider.APIError
			if !errors.As(err, &apiErr) || strings.Contains(err.Error(), gatewayKey) || !strings.Contains(err.Error(), "[redacted]") {
				t.Fatal("upstream API error lost its status or exposed a key")
			}
		} else if err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-requests:
			if got != want {
				t.Fatal("route used the wrong credential scope")
			}
		default:
			t.Fatal("route did not send a request")
		}
	}
	stream(options{model: "gateway/registered"}, "Bearer "+gatewayKey)
	local := options{offline: true, model: "plain", endpoint: server.URL + "/v1", api: string(provider.OpenAIChatCompletions)}
	stream(local, "")
	t.Setenv("DURA_API_KEY", gatewayKey)
	parsed, err := parseOptions(nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	local.apiKey = parsed.apiKey
	stream(local, "Bearer "+gatewayKey)
	local.model = "reflect"
	stream(local, "Bearer "+gatewayKey)
	local.model, local.apiKey = "plain", "fixture-override"
	stream(local, "Bearer fixture-override")
}

func TestOfflineDefaultEndpointWinsOverBuiltinModelID(t *testing.T) {
	home := connectTestHome(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Model string
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Model != "gpt-6.2-sol" {
			t.Errorf("native model = %+v, %v", request, err)
		}
		endpointTestReply(w, "gateway")
	}))
	defer server.Close()
	writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{
		"defaultEndpoint": "gateway",
		"endpoints":       map[string]provider.EndpointProfile{"gateway": {BaseURL: server.URL}},
	})
	out, stderr, err := runConnectTestCLI(t, t.Context(), "--offline", "--no-session", "--no-tools", "-p", "--model", "gpt-6.2-sol", "hello")
	if err != nil || out != "gateway" {
		t.Fatalf("stdout=%q stderr=%q err=%v", out, stderr, err)
	}
}

func TestCLIThinkingFlagsUseResolvedChatRoute(t *testing.T) {
	connectTestHome(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Model  string
			Effort string                `json:"reasoning_effort"`
			Mode   struct{ Type string } `json:"thinking"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Model != "fixture" ||
			request.Effort != "max" || request.Mode.Type != "enabled" || r.URL.Path != "/v1/chat/completions" {
			t.Errorf("request at %s = %+v, %v", r.URL.Path, request, err)
		}
		fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"thought"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	defer server.Close()
	out, stderr, err := runConnectTestCLI(t, t.Context(), "--offline", "--no-session", "--no-tools", "-p",
		"--base-url", server.URL+"/v1", "--model", "fixture", "--thinking", "max", "--deepseek-thinking", "hello")
	if err != nil || out != "thought" {
		t.Fatalf("stdout=%q stderr=%q err=%v", out, stderr, err)
	}
}

func TestConnectAndListModelsFilterNonChatAndUnconfiguredBuiltins(t *testing.T) {
	connectTestHome(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"data":[
			{"id":"chat-primary","kind":"chat","native_endpoints":["/v1/responses"]},
			{"id":"group/fast"},
			{"id":"embed-v1","kind":"embedding","native_endpoints":["/v1/embeddings"]},
			{"id":"rerank-v1","native_endpoints":["/v1/rerank"]}
		]}`)
	}))
	defer server.Close()

	ctx := t.Context()
	if out, stderr, err := runConnectTestCLI(t, ctx, "connect", server.URL+"/v1", "--provider", "capgate"); err != nil || !strings.Contains(out, "discovered 2 models") {
		t.Fatalf("connect stdout=%q stderr=%q err=%v", out, stderr, err)
	}

	listed, stderr, err := runConnectTestCLI(t, ctx, "--list-models")
	if err != nil {
		t.Fatalf("--list-models stderr=%q err=%v", stderr, err)
	}
	got := strings.Split(listed, "\n")
	want := []string{"capgate/chat-primary", "capgate/group/fast"}
	if !slices.Equal(got, want) {
		t.Fatalf("--list-models = %q, want %q", got, want)
	}

	t.Setenv("OPENAI_API_KEY", "sk-test-visible")
	listedWithEnv, stderr, err := runConnectTestCLI(t, ctx, "--list-models")
	if err != nil {
		t.Fatalf("--list-models with OPENAI_API_KEY stderr=%q err=%v", stderr, err)
	}
	gotWithEnv := strings.Split(listedWithEnv, "\n")
	wantWithEnv := []string{"capgate/chat-primary", "capgate/group/fast", "openai/gpt-5.4", "openai/gpt-6.2-sol"}
	if !slices.Equal(gotWithEnv, wantWithEnv) {
		t.Fatalf("--list-models with OPENAI_API_KEY = %q, want %q", gotWithEnv, wantWithEnv)
	}
}
