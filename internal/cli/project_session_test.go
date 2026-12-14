package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
	"github.com/tsukisic/dura/workspace"
)

func TestCrossProjectResume(t *testing.T) {
	for _, customDir := range []bool{false, true} {
		name := "default-dir"
		if customDir {
			name = "session-dir"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			t.Setenv("HOME", t.TempDir())
			home := t.TempDir()
			a := projectTestDir(t, "A", "read")
			b := projectTestDir(t, "B", "bash")
			if err := resources.SetTrust(a, home, false); err != nil {
				t.Fatal(err)
			}
			if err := resources.SetTrust(b, home, true); err != nil {
				t.Fatal(err)
			}
			requests := make(chan projectTestRequest, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request projectTestRequest
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				requests <- request
				w.Header().Set("Content-Type", "text/event-stream")
				if len(request.Tools) == 2 && request.Tools[0].Function.Name == "bash" && len(request.Messages) > 0 && request.Messages[len(request.Messages)-1].Role == "user" {
					fmt.Fprint(w, `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"list","function":{"name":"bash","arguments":"{\"command\":\"ls only-*.txt\"}"}}]},"finish_reason":"tool_calls"}]}`+"\n\ndata: [DONE]\n\n")
					return
				}
				fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"answer"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
			}))
			t.Cleanup(server.Close)
			opts, err := parseOptions([]string{"--offline", "--sandbox", "danger-full-access", "--subagents=false", "--api", "openai-completions", "--base-url", server.URL, "--model", "fixture"}, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			aDir := sessionDirectory(home, a)
			bDir := sessionDirectory(home, b)
			if customDir {
				opts.sessionDir = t.TempDir()
				aDir, bDir = opts.sessionDir, opts.sessionDir
			}
			for _, dir := range []string{aDir, bDir} {
				if err := os.MkdirAll(dir, 0700); err != nil {
					t.Fatal(err)
				}
			}
			engine := "durable"
			aPath, bPath := filepath.Join(aDir, "a.sqlite"), filepath.Join(bDir, "b.sqlite")
			aEngine, bEngine := "durable", "durable"
			routes, model, err := modelSetup(ctx, opts, a, home, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			cfg := sdk.Config{CWD: b, Model: model, Provider: routes}
			other, err := workspace.Open(ctx, bPath, bEngine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := other.Close(); err != nil {
				t.Fatal(err)
			}
			cfg.CWD = a
			w, err := workspace.Open(ctx, aPath, aEngine, cfg)
			if err != nil {
				t.Fatal(err)
			}
			base, err := opts.loadResources(a, home)
			if err != nil {
				t.Fatal(err)
			}
			c := &commandSet{session: w, routes: routes, dir: aDir, sessionDir: opts.sessionDir, launchCWD: a}
			h := &toolHost{cwd: a, home: home, options: opts, target: w, commands: c, stderr: io.Discard}
			t.Cleanup(func() {
				if err := w.Close(); err != nil {
					t.Error(err)
				}
			})
			c.openProjectSession = h.openProjectSession
			if err := h.installExecution(ctx, base, routes, trustDenied, "", nil); err != nil {
				t.Fatal(err)
			}
			local, err := c.SavedSessions(ctx, false)
			if err != nil || len(local) != 1 || local[0].Path != aPath {
				t.Fatalf("current project sessions = %+v, %v", local, err)
			}
			all, err := c.SavedSessions(ctx, true)
			if err != nil || len(all) != 2 {
				t.Fatalf("all project sessions = %+v, %v", all, err)
			}
			bSettings := filepath.Join(b, resources.ProjectDir, "settings.json")
			writeResourceJSON(t, bSettings, map[string]any{"defaultTools": []string{"unavailable"}})
			if err := c.OpenSession(ctx, bPath); err == nil || !strings.Contains(err.Error(), `unknown tool "unavailable"`) {
				t.Fatalf("invalid destination settings: %v", err)
			}
			if w.Path() != aPath || c.WorkingDirectory() != a || c.dir != aDir {
				t.Fatalf("failed switch changed path=%s cwd=%s storage=%s", w.Path(), c.WorkingDirectory(), c.dir)
			}
			writeResourceJSON(t, bSettings, map[string]any{"defaultTools": []string{"bash"}})
			if err := c.OpenSession(ctx, bPath); err != nil {
				t.Fatal(err)
			}
			if w.Path() != bPath || w.Engine() != bEngine || c.WorkingDirectory() != b || c.dir != bDir {
				t.Fatalf("selected path=%s engine=%s cwd=%s storage=%s", w.Path(), w.Engine(), c.WorkingDirectory(), c.dir)
			}
			if cwd, _, trusted, err := c.ProjectTrust(); err != nil || !trusted || cwd != b {
				t.Fatalf("destination trust = %s %t %v", cwd, trusted, err)
			}
			if err := w.Prompt(ctx, "list workspace"); err != nil {
				t.Fatal(err)
			}
			if req := receiveProjectRequest(t, requests); len(req.Tools) != 2 || req.Tools[0].Function.Name != "bash" || req.Tools[1].Function.Name != "bash_io" {
				t.Fatalf("destination tool selection = %+v", req.Tools)
			}
			req := receiveProjectRequest(t, requests)
			output := req.Messages[len(req.Messages)-1]
			if output.Role != "tool" || !strings.Contains(fmt.Sprint(output.Content), "only-B.txt") || strings.Contains(fmt.Sprint(output.Content), "only-A.txt") {
				t.Fatalf("destination tool cwd = %+v", output)
			}

			if _, err := c.Run(ctx, "import", "source.jsonl"); err == nil || !strings.Contains(err.Error(), "unknown command") {
				t.Fatalf("/import should be removed, got err=%v", err)
			}
			if err := c.OpenSession(ctx, aPath); err != nil {
				t.Fatal(err)
			}
			if c.WorkingDirectory() != a || w.Engine() != engine {
				t.Fatalf("reopened A: cwd=%s engine=%s", c.WorkingDirectory(), w.Engine())
			}
			if _, _, trusted, err := c.ProjectTrust(); err != nil || trusted {
				t.Fatalf("source trust = %t, %v", trusted, err)
			}
			if err := w.Prompt(ctx, "list tools"); err != nil {
				t.Fatal(err)
			}
			if req := receiveProjectRequest(t, requests); len(req.Tools) != 4 {
				t.Fatalf("untrusted project loaded its defaultTools: %+v", req.Tools)
			}
			path, err := c.NewSession(ctx, "")
			if err != nil {
				t.Fatal(err)
			}
			meta, storedEngine, err := workspace.ReadTranscriptMetadata(ctx, path)
			if err != nil || filepath.Dir(path) != aDir || meta.CWD != a || storedEngine != engine {
				t.Fatalf("new session %s: %+v %s %v", path, meta, storedEngine, err)
			}
			t.Chdir(b)
			t.Setenv("DURA_HOME", home)
			front, _ := startTestFrontend(t, ctx, "--session", aPath, "--offline",
				"--api", "openai-completions", "--base-url", "http://127.0.0.1:1", "--model", "fixture", "--no-tools")
			if status := front.command(t, "trust", ""); !strings.HasPrefix(status, a+" trusted=false") {
				t.Fatalf("startup workspace: %s", status)
			}
			if err := front.commands.OpenSession(ctx, bPath); err != nil {
				t.Fatal(err)
			}
			if status := front.command(t, "trust", ""); !strings.HasPrefix(status, b+" trusted=true") {
				t.Fatalf("switched workspace: %s", status)
			}
		})
	}
}

func receiveProjectRequest(t *testing.T, requests <-chan projectTestRequest) projectTestRequest {
	t.Helper()
	select {
	case request := <-requests:
		return request
	default:
		t.Fatal("provider did not receive the expected request")
		return projectTestRequest{}
	}
}

type projectTestRequest struct {
	Tools []struct {
		Function struct{ Name string }
	}
	Messages []struct {
		Role    string
		Content any
	}
}

func projectTestDir(t *testing.T, name, tool string) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "only-"+name+".txt"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, resources.ProjectDir), 0700); err != nil {
		t.Fatal(err)
	}
	writeResourceJSON(t, filepath.Join(dir, resources.ProjectDir, "settings.json"), map[string]any{"defaultTools": []string{tool}})
	return dir
}

func TestCrossProjectModelRoutesFollowTrust(t *testing.T) {
	home := connectTestHome(t)
	a, b := projectTestDir(t, "denied", "read"), projectTestDir(t, "trusted", "read")
	t.Chdir(a)
	t.Setenv("DURA_PROJECT_ROUTE_KEY", "trusted-key")
	for dir, trusted := range map[string]bool{a: false, b: true} {
		if err := resources.SetTrust(dir, home, trusted); err != nil {
			t.Fatal(err)
		}
	}

	requests := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r.URL.Path + " " + r.Header.Get("Authorization")
		endpointTestReply(w, "ok")
	}))
	defer server.Close()
	writeModels := func(dir, root, keyEnv string) {
		t.Helper()
		writeResourceJSON(t, provider.ModelConfigPath(dir), map[string]any{
			"endpoints": map[string]provider.EndpointProfile{
				"gateway": {BaseURL: server.URL + root, APIKeyEnv: keyEnv},
			},
		})
	}
	writeModels(home, "/personal", "")
	writeModels(filepath.Join(a, resources.ProjectDir), "/denied", "")
	writeModels(filepath.Join(b, resources.ProjectDir), "/trusted", "DURA_PROJECT_ROUTE_KEY")
	ctx := t.Context()
	frontend, _ := startTestFrontend(t, ctx, "--offline", "--no-tools", "--no-session",
		"--provider", "gateway", "--model", "same", "--api-key", "launch-key")

	prompt := func(want string) {
		t.Helper()
		if err := frontend.prompt(ctx, "hello"); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-requests:
			if got != want {
				t.Fatalf("route = %q, want %q", got, want)
			}
		default:
			t.Fatal("model did not send a request")
		}
	}
	prompt("/personal/responses Bearer launch-key")

	path := filepath.Join(b, "prior.sqlite")
	registry, err := provider.LoadRegistry()
	if err != nil {
		t.Fatal(err)
	}
	before, err := workspace.Open(ctx, path, "durable", sdk.Config{CWD: b, Model: defaultModel, Provider: registry})
	if err != nil {
		t.Fatal(err)
	}
	if err := before.SetModel("gateway/same"); err != nil {
		t.Fatal(err)
	}
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}
	if err := frontend.commands.OpenSession(ctx, path); err != nil {
		t.Fatal(err)
	}
	prompt("/trusted/responses Bearer trusted-key")
}

func TestCrossProjectSwitchRequiresSavedModelWhenGatewayHasNoDefault(t *testing.T) {
	home := connectTestHome(t)
	a, b := projectTestDir(t, "source", "read"), projectTestDir(t, "destination", "read")
	t.Chdir(a)
	for _, dir := range []string{a, b} {
		if err := resources.SetTrust(dir, home, true); err != nil {
			t.Fatal(err)
		}
	}
	requests := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Model string }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		requests <- r.URL.Path + " " + req.Model
		endpointTestReply(w, "ok")
	}))
	defer server.Close()
	writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{
		"endpoints": map[string]provider.EndpointProfile{"source": {BaseURL: server.URL + "/source"}},
	})
	writeResourceJSON(t, provider.ModelConfigPath(filepath.Join(b, resources.ProjectDir)), map[string]any{
		"defaultEndpoint": "destination",
		"endpoints": map[string]provider.EndpointProfile{
			"destination": {BaseURL: server.URL + "/destination"},
		},
		"providers": map[string]any{
			"openai": map[string]string{"baseUrl": server.URL + "/fallback", "apiKey": "fallback-fixture"},
		},
	})
	ctx := t.Context()
	frontend, _ := startTestFrontend(t, ctx, "--offline", "--no-tools", "--no-session", "--model", "source/launch")
	for _, ext := range []string{".sqlite"} {
		missingPath := filepath.Join(b, "missing"+ext)
		previousPath := frontend.commands.session.Path()
		entry := savedModelTestEntry()
		writeSavedModelTestTranscript(t, missingPath, b, []transcript.Entry{entry})

		// Non-interactive mode must fail fast without switching away from project A.
		frontend.commands.interactive = false
		if err := frontend.commands.OpenSession(ctx, missingPath); err == nil ||
			!strings.Contains(err.Error(), `no discovered or configured models for endpoint "destination"; specify --model`) {
			t.Fatalf("non-interactive missing model: %v", err)
		}
		if selected := frontend.commands.session.Path(); selected != previousPath || len(requests) != 0 {
			t.Fatalf("failed non-interactive switch selected %q and sent %d requests", selected, len(requests))
		}

		// Interactive TUI mode allows switching into project B with deferred model selection
		// and clears project A's model rather than retaining "source/launch".
		frontend.commands.interactive = true
		var stderr bytes.Buffer
		frontend.commands.host.stderr = &stderr
		if err := frontend.commands.OpenSession(ctx, missingPath); err != nil {
			t.Fatalf("interactive switch to missing-model project: %v", err)
		}
		if got := frontend.commands.session.Model(); got != "" {
			t.Fatalf("switched model = %q, want empty (must not retain project A model)", got)
		}
		if !strings.Contains(stderr.String(), "select one with /model") {
			t.Fatalf("stderr = %q, want /model hint", stderr.String())
		}
		if err := frontend.prompt(ctx, "hello"); err == nil || !strings.Contains(err.Error(), "no model selected; use /model to select one") {
			t.Fatalf("prompt with cleared model err = %v, want no model selected", err)
		}
		if len(requests) != 0 {
			t.Fatalf("unexpected requests sent with empty model: %d", len(requests))
		}

		// Interactive TUI mode also tolerates a saved session in project B whose model
		// cannot be resolved in project B's registry, emitting a warning to stderr.
		ghostPath := filepath.Join(b, "ghost"+ext)
		ghostEntry := savedModelTestEntry()
		ghostEntry.Model = "ghost/unreachable"
		writeSavedModelTestTranscript(t, ghostPath, b, []transcript.Entry{ghostEntry})
		// Switch back to a project A session first so the switch to B runs cross-project setup.
		sourcePath := filepath.Join(a, "source"+ext)
		sourceEntry := savedModelTestEntry()
		sourceEntry.Model = "source/launch"
		writeSavedModelTestTranscript(t, sourcePath, a, []transcript.Entry{sourceEntry})
		if err := frontend.commands.OpenSession(ctx, sourcePath); err != nil {
			t.Fatalf("switch back to project A: %v", err)
		}
		stderr.Reset()
		if err := frontend.commands.OpenSession(ctx, ghostPath); err != nil {
			t.Fatalf("interactive switch to unreachable saved model: %v", err)
		}
		if got := frontend.commands.session.Model(); got != "ghost/unreachable" {
			t.Fatalf("ghost saved model = %q, want ghost/unreachable", got)
		}
		if !strings.Contains(stderr.String(), "saved session model:") || !strings.Contains(stderr.String(), "select one with /model") {
			t.Fatalf("stderr = %q, want saved session model warning", stderr.String())
		}

		// Switch back to A then to recordedPath in B.
		if err := frontend.commands.OpenSession(ctx, sourcePath); err != nil {
			t.Fatalf("switch back to project A: %v", err)
		}
		recordedPath := filepath.Join(b, "recorded"+ext)
		entry.Model = "destination/saved"
		writeSavedModelTestTranscript(t, recordedPath, b, []transcript.Entry{entry})
		if err := frontend.commands.OpenSession(ctx, recordedPath); err != nil {
			t.Fatal(err)
		}
		if err := frontend.prompt(ctx, "continue"); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-requests:
			if got != "/destination/responses saved" {
				t.Fatalf("selected route: %q", got)
			}
		default:
			t.Fatal("saved model did not send a request")
		}
	}
}
