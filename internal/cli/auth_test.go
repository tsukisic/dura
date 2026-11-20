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
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
)

func TestAuthCommandsStoreResolveAndRemove(t *testing.T) {
	t.Setenv("GOPI_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "")
	ctx := context.Background()
	home := t.TempDir()
	cwd := t.TempDir()
	const fixture = "fixture-api-key"
	var out, stderr bytes.Buffer
	run := func(input string, args ...string) error {
		t.Helper()
		out.Reset()
		stderr.Reset()
		handled, err := authCommand(ctx, append([]string{"auth"}, args...), cwd, home, strings.NewReader(input), &out, &stderr)
		if !handled {
			t.Fatal("auth command was not handled")
		}
		if (len(args) == 0 || args[0] != "print-api-key") &&
			(strings.Contains(out.String(), fixture) || strings.Contains(stderr.String(), fixture) ||
				(err != nil && strings.Contains(err.Error(), fixture))) {
			t.Fatal("credential appeared in command diagnostics")
		}
		return err
	}
	if err := run(fixture+"\r\n", "login", "openai", "--api-key"); err != nil {
		t.Fatal(err)
	}
	scope, _ := newAPIKeyScope("openai", "")
	info, err := os.Stat(scope.path(home))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("saved key mode is %o", info.Mode().Perm())
	}
	if err := run("", "check", "--provider", "openai", "--json"); err != nil ||
		!strings.Contains(out.String(), `"status":"ready"`) {
		t.Fatalf("unexpected check state: %v", err)
	}
	if err := run("", "print-api-key", "--model", "openai/gpt-5.4"); err != nil || out.String() != fixture+"\n" {
		t.Fatalf("print-api-key did not return the saved value: %v", err)
	}
	if err := run("", "login", "openai", "--api-key", "fixture-replacement"); err != nil {
		t.Fatal(err)
	}
	if err := run("", "print-api-key"); err != nil || out.String() != "fixture-replacement\n" {
		t.Fatalf("print-api-key did not return the replaced value: %v", err)
	}
	for range 2 {
		if err := run("", "logout", "openai"); err != nil {
			t.Fatal(err)
		}
	}
	if err := run("", "check", "openai"); !errors.Is(err, errAPIKeyMissing) || out.String() != "not_ready\n" {
		t.Fatalf("check after logout returned %q and %v", out.String(), err)
	}
	if err := run(fixture+"\nsecond-line", "login", "openai"); err == nil {
		t.Fatal("accepted more than one API key line")
	}
}

func TestAuthSlashUsesMaskedInput(t *testing.T) {
	t.Setenv("GOPI_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "")
	ctx := context.Background()
	home := t.TempDir()
	registry, err := provider.LoadRegistry()
	if err != nil {
		t.Fatal(err)
	}
	const fixture = "fixture-slash-key"
	reads := 0
	prompt := func(context.Context) (string, error) {
		reads++
		return fixture, nil
	}
	if output, err := authSlash(ctx, "login openai", home, registry, prompt); err != nil || strings.Contains(output, fixture) {
		t.Fatalf("masked login failed: %v", err)
	}
	for _, cmd := range []string{"login openai --api-key " + fixture, "print-api-key openai", "check openai --credentials --json"} {
		if output, err := authSlash(ctx, cmd, home, registry, prompt); err == nil || strings.Contains(output, fixture) || strings.Contains(err.Error(), fixture) {
			t.Fatal("slash command accepted or exposed an inline credential")
		}
	}
	if output, err := authSlash(ctx, "check", home, registry, nil); output != "ready" || err != nil || reads != 1 {
		t.Fatalf("slash check = %q, %v, prompts = %d", output, err, reads)
	}
	if _, err := authSlash(ctx, "login typo", home, registry, prompt); err == nil || !strings.Contains(err.Error(), "unknown provider") || reads != 1 {
		t.Fatalf("unknown provider: %v, prompts = %d", err, reads)
	}
}

func TestShellAuthValidatesRegisteredProviders(t *testing.T) {
	home, cwd := t.TempDir(), t.TempDir()
	t.Chdir(cwd)
	t.Setenv("GOPI_HOME", home)
	t.Setenv("GOPI_BASE_URL", "")
	t.Setenv("GOPI_API_KEY", "fixture-override")
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	run := func(args ...string) (string, error) {
		t.Helper()
		out, err := os.CreateTemp(home, "auth-output-*")
		if err != nil {
			t.Fatal(err)
		}
		defer out.Close()
		runErr := Run(t.Context(), append([]string{"auth"}, args...), nil, out, &bytes.Buffer{})
		data, err := os.ReadFile(out.Name())
		if err != nil {
			t.Fatal(err)
		}
		return string(data), runErr
	}
	unknown := func(args ...string) {
		t.Helper()
		if out, err := run(args...); err == nil || !strings.Contains(err.Error(), "unknown provider") || out != "" {
			t.Fatalf("%v returned %q, %v", args, out, err)
		}
	}
	unknown("login", "typo", "--api-key", "fixture-key")
	out, err := run("check", "--provider", "typo", "--base-url", "http://127.0.0.1:1", "--json")
	var status *AuthCheckExit
	if !errors.As(err, &status) || status.Code != 1 || !strings.Contains(out, `"reason":"provider_not_found"`) {
		t.Fatalf("unknown provider check: %s, %v", out, err)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"check", "--credentials"}, "fixture-override\n"},
		{[]string{"check", "--json", "--no-refresh"}, "{\"provider\":\"openai\",\"status\":\"ready\",\"authType\":\"api_key\"}\n"},
		{[]string{"check", "--json", "--credentials"}, "{\"provider\":\"openai\",\"status\":\"ready\",\"authType\":\"api_key\",\"credentials\":\"fixture-override\"}\n"},
	} {
		if out, err := run(tc.args...); err != nil || out != tc.want {
			t.Errorf("%v returned unexpected output, err = %v", tc.args, err)
		}
	}
	if out, err := run("check", "--model", "typo/absent", "--json"); !errors.As(err, &status) || status.Code != 2 || !strings.Contains(out, `"reason":"invalid_state"`) {
		t.Fatalf("invalid model status: %s, %v", out, err)
	}
	if _, err := os.Stat(filepath.Join(home, "api-keys")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unknown login created credential storage: %v", err)
	}
	t.Setenv("GOPI_API_KEY", "")
	projectConfig := filepath.Join(cwd, resources.ProjectDir)
	if err := os.Mkdir(projectConfig, 0700); err != nil {
		t.Fatal(err)
	}
	writeResourceJSON(t, provider.ModelConfigPath(projectConfig), map[string]any{"providers": map[string]any{
		"project": map[string]any{"api": "openai-completions", "baseUrl": "http://127.0.0.1:1", "models": []map[string]string{{"id": "demo"}}},
	}})
	unknown("login", "project", "--api-key", "fixture-key")
	if err := resources.SetTrust(cwd, home, true); err != nil {
		t.Fatal(err)
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	initFile := filepath.Join(home, "init.json")
	writeResourceJSON(t, initFile, map[string]any{"protocolVersion": 1, "providers": map[string]any{
		"extension-fixture": map[string]any{"api": "openai-completions", "baseUrl": "http://127.0.0.1:2", "models": []map[string]string{{"id": "demo"}}},
	}})
	extDir := filepath.Join(home, "extensions")
	if err := os.Mkdir(extDir, 0700); err != nil {
		t.Fatal(err)
	}
	writeResourceJSON(t, filepath.Join(extDir, "auth.json"), map[string]any{
		"command": exe, "args": []string{"-test.run=^TestExtensionResourceFixture$", "--", initFile},
	})
	for _, name := range []string{"project", "extension-fixture"} {
		args := []string{"login", name, "--api-key", "fixture-key"}
		if name == "extension-fixture" {
			args = append(args, "--base-url", "http://127.0.0.1:2")
		}
		if out, err := run(args...); err != nil || out != "Saved API key for "+name+"\n" {
			t.Fatalf("login %s = %q, %v", name, out, err)
		}
		if out, err := run("check", "--model", name+"/demo"); err != nil || out != "ready\n" {
			t.Fatalf("check %s = %q, %v", name, out, err)
		}
	}
}

func TestModelRoutesUseSavedAPIKeys(t *testing.T) {
	t.Setenv("GOPI_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "")
	ctx := context.Background()
	home, cwd := t.TempDir(), t.TempDir()
	const defaultKey = "fixture-default"
	const gatewayKey = "fixture-gateway"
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

	config := fmt.Sprintf(`{"providers":{"gateway":{"api":"openai-completions","baseUrl":%q,"models":[{"id":"registered"}]}}}`, server.URL+"/v1")
	if err := os.WriteFile(provider.ModelConfigPath(home), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	login := func(name, endpoint, key string) {
		t.Helper()
		args := []string{"auth", "login", name, "--api-key", key}
		if endpoint != "" {
			args = append(args, "--base-url", endpoint)
		}
		if _, err := authCommand(ctx, args, cwd, home, nil, &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
			t.Fatal(err)
		}
	}
	login("openai", "", defaultKey)
	login("gateway", "", gatewayKey)

	stream := func(opts options, want string) {
		t.Helper()
		routes, model, err := modelSetup(opts, cwd, home)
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
		if got := <-requests; got != want {
			t.Fatal("route used the wrong credential scope")
		}
	}
	stream(options{model: "gateway/registered"}, "Bearer "+gatewayKey)
	local := options{model: "plain", endpoint: server.URL + "/v1", api: string(provider.OpenAIChatCompletions)}
	stream(local, "")
	login("openai", server.URL+"/v1/chat/completions", gatewayKey)
	stream(local, "Bearer "+gatewayKey)
	local.model = "reflect"
	stream(local, "Bearer "+gatewayKey)
	local.model, local.apiKey = "plain", "fixture-override"
	stream(local, "Bearer fixture-override")
}
