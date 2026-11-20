package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

func connectTestHome(t *testing.T) string {
	t.Helper()
	t.Chdir(t.TempDir())
	home := t.TempDir()
	t.Setenv("GOPI_HOME", home)
	for _, key := range []string{"GOPI_MODEL", "GOPI_API", "GOPI_BASE_URL", "GOPI_API_KEY", "GOPI_OFFLINE", "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "DEEPSEEK_API_KEY"} {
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
	var discoveryCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer scoped-key" && r.URL.Path != "/v1/messages" {
			t.Errorf("%s got an unexpected credential", r.URL.Path)
		}
		if r.URL.Path == "/v1/models" {
			discoveryCalls.Add(1)
			fmt.Fprint(w, `{"data":[
				{"id":"group/ds-flash","max_output_tokens":192,"reasoning_levels":["low","high","max","ultra"]},
				{"id":"deepseek/org/model","context_window":1000000,"max_output_tokens":128,"native_endpoints":["/v1/chat/completions"],"thinking_levels":["low","max"]},
				{"id":"anthropic/model","context_window":80000,"max_output_tokens":90,"native_endpoints":["/v1/messages"]}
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
		case "/v1/messages":
			if body["model"] != "anthropic/model" || body["max_tokens"] != float64(90) || r.Header.Get("x-api-key") != "scoped-key" {
				t.Errorf("Messages request: %v", body)
			}
			fmt.Fprint(w, "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"messages\"}}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\ndata: {\"type\":\"message_stop\"}\n\n")
		default:
			t.Errorf("unexpected route %q", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	ctx := t.Context()
	scope, err := newAPIKeyScope("gateway", server.URL+"/v1")
	if err != nil {
		t.Fatal(err)
	}
	if err := scope.save(home, "scoped-key"); err != nil {
		t.Fatal(err)
	}
	modelsPath := provider.ModelConfigPath(home)
	writeResourceJSON(t, modelsPath, map[string]any{
		"providers": map[string]any{
			"gateway": map[string]any{"modelOverrides": map[string]any{"deepseek/org/model": map[string]any{"contextWindow": 240000}}},
		},
	})
	if out, stderr, err := runConnectTestCLI(t, ctx, "connect", server.URL+"/v1/models"); err != nil || !strings.Contains(out, "discovered 3 models") {
		t.Fatalf("connect stdout=%q stderr=%q err=%v", out, stderr, err)
	}
	registry, err := provider.LoadCachedRegistry(home, modelsPath)
	if err != nil {
		t.Fatal(err)
	}
	group, err := registry.Resolve("gateway/group/ds-flash:ultra")
	if err != nil || group.ContextWindow != 0 || group.Config().ReasoningEffort != "ultra" {
		t.Fatalf("unknown context and thinking metadata: %+v, %v", group, err)
	}
	chat, err := registry.Resolve("deepseek/org/model")
	if err != nil || chat.ContextWindow != 240000 || chat.API != provider.OpenAIChatCompletions {
		t.Fatalf("explicit context override: %+v, %v", chat, err)
	}
	for _, tc := range []struct{ selector, reply string }{
		{"", "responses"},
		{"gateway/deepseek/org/model:max", "chat"},
		{"gateway/anthropic/model", "messages"},
	} {
		args := []string{"--offline", "--no-session", "--no-tools", "-p"}
		if tc.selector != "" {
			args = append(args, "--model", tc.selector)
		}
		out, stderr, err := runConnectTestCLI(t, ctx, append(args, "hello")...)
		if err != nil || out != tc.reply {
			t.Fatalf("%s stdout=%q stderr=%q err=%v", tc.selector, out, stderr, err)
		}
	}
	if discoveryCalls.Load() != 1 {
		t.Fatalf("offline startup called discovery, count=%d", discoveryCalls.Load())
	}
	all, _, err := runConnectTestCLI(t, ctx, "--offline", "--list-models")
	if err != nil || !strings.Contains(all, "openai/gpt-6.2-sol") || !strings.Contains(all, "gateway/group/ds-flash") {
		t.Fatalf("full registry stdout=%q err=%v", all, err)
	}
	routes := &modelRoutes{home: home, registry: &modelCatalog{base: registry}}
	s, err := workspace.Open(ctx, "", "session", session.Config{Model: "gateway/group/ds-flash", Provider: routes})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	commands := &commandSet{routes: routes, session: s}
	var visible []string
	for _, model := range commands.AvailableModels() {
		visible = append(visible, model.Selector())
	}
	if want := []string{"gateway/anthropic/model", "gateway/deepseek/org/model", "gateway/group/ds-flash"}; !slices.Equal(visible, want) {
		t.Fatalf("picker got %q, want %q", visible, want)
	}
	if next, scoped, err := commands.CycleModel(); err != nil || scoped || next == nil || next.Selector() != "gateway/anthropic/model" {
		t.Fatalf("cycle got %+v scoped=%t err=%v", next, scoped, err)
	}
}

func TestEndpointStartupSkipsStalePersonalModelPreferences(t *testing.T) {
	home := connectTestHome(t)
	var catalogStage atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			switch catalogStage.Load() {
			case 0:
				fmt.Fprint(w, `{"data":[{"id":"gone-default"},{"id":"gone-rotation"},{"id":"available-first"},{"id":"available-rotation"}]}`)
			case 1:
				fmt.Fprint(w, `{"data":[{"id":"available-first"},{"id":"available-rotation"}]}`)
			case 2:
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
			}
			return
		}
		var body struct{ Model string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		endpointTestReply(w, body.Model)
	}))
	defer server.Close()
	ctx := t.Context()
	if out, stderr, err := runConnectTestCLI(t, ctx, "connect", server.URL); err != nil {
		t.Fatalf("connect stdout=%q stderr=%q err=%v", out, stderr, err)
	}
	settings := filepath.Join(home, "settings.json")
	writePrefs := func(rotation ...string) []byte {
		t.Helper()
		writeResourceJSON(t, settings, map[string]any{"defaultModel": "gateway/gone-default", "scopedModels": rotation})
		data, err := os.ReadFile(settings)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	original := writePrefs("gateway/gone-rotation", "gateway/available-rotation")
	catalogStage.Store(1)
	base := []string{"--no-session", "--no-tools", "-p", "hello"}
	out, stderr, err := runConnectTestCLI(t, ctx, base...)
	if err != nil || out != "available-rotation" || !strings.Contains(stderr, "Saved default model \"gateway/gone-default\" is unavailable") ||
		!strings.Contains(stderr, "Saved rotation model \"gateway/gone-rotation\" is unavailable") {
		t.Fatalf("startup with stale settings stdout=%q stderr=%q err=%v", out, stderr, err)
	}
	if after, err := os.ReadFile(settings); err != nil || !bytes.Equal(original, after) {
		t.Fatal("startup modified saved preferences")
	}
	original = writePrefs("gateway/gone-rotation")
	catalogStage.Store(2)
	out, stderr, err = runConnectTestCLI(t, ctx, base...)
	if err != nil || out != "available-first" || !strings.Contains(stderr, "HTTP 503") || !strings.Contains(stderr, "gateway/gone-default") ||
		!strings.Contains(stderr, "gateway/gone-rotation") {
		t.Fatalf("startup from last good catalog stdout=%q stderr=%q err=%v", out, stderr, err)
	}
	if after, err := os.ReadFile(settings); err != nil || !bytes.Equal(original, after) {
		t.Fatal("startup from cache modified saved preferences")
	}
	for _, flags := range [][]string{
		{"--model", "gateway/gone-default"},
		{"--models", "gateway/available-first,gateway/gone-rotation"},
	} {
		if _, _, err := runConnectTestCLI(t, ctx, append(flags, base...)...); err == nil || !strings.Contains(err.Error(), "unknown model") {
			t.Fatalf("explicit command %v: %v", flags, err)
		}
	}
}

func TestEndpointResumeUsesSavedRequestAfterPreferenceChange(t *testing.T) {
	home := connectTestHome(t)
	firstAttempt := make(chan struct{})
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			fmt.Fprint(w, `{"data":[{"id":"saved"},{"id":"new-default"}]}`)
			return
		}
		var body struct{ Model string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if attempts.Add(1) == 1 {
			close(firstAttempt)
			<-r.Context().Done()
			return
		}
		endpointTestReply(w, body.Model)
	}))
	defer server.Close()
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	if _, _, err := runConnectTestCLI(t, ctx, "connect", server.URL); err != nil {
		t.Fatal(err)
	}
	firstRun, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-firstAttempt:
			cancel()
		case <-firstRun.Done():
		}
	}()
	if _, _, err := runConnectTestCLI(t, firstRun, "--offline", "--engine", "durable", "--session-id", "paused", "--no-tools", "-p", "hello"); !errors.Is(err, context.Canceled) {
		t.Fatalf("first run returned %v", err)
	}
	writeResourceJSON(t, filepath.Join(home, "settings.json"), map[string]string{"defaultModel": "gateway/new-default"})
	out, stderr, err := runConnectTestCLI(t, ctx, "--offline", "--continue", "--no-tools", "-p")
	if err != nil || out != "saved" {
		t.Fatalf("resume stdout=%q stderr=%q err=%v", out, stderr, err)
	}
}

func TestEndpointCredentialsStayWithConnectedURL(t *testing.T) {
	home := connectTestHome(t)
	t.Setenv("GOPI_TEST_ENDPOINT_KEY", "original-key")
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
	if _, _, err := runConnectTestCLI(t, ctx, "connect", endpoint.URL, "--api-key-env", "GOPI_TEST_ENDPOINT_KEY"); err != nil {
		t.Fatal(err)
	}
	for _, baseURL := range []string{"", endpoint.URL + "/v1"} {
		scope, err := newAPIKeyScope("gateway", baseURL)
		if err != nil {
			t.Fatal(err)
		}
		if err := scope.save(home, "stored-key"); err != nil {
			t.Fatal(err)
		}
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
	out, stderr, err := runConnectTestCLI(t, ctx, "--offline", "--no-session", "--no-tools", "-p", "hello")
	if err != nil || out != "overlay" {
		t.Fatalf("overlay stdout=%q stderr=%q err=%v", out, stderr, err)
	}
}
