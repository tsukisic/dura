package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/transcript"
	"github.com/tsukisic/gopi/workspace"
)

func TestCrossProjectResumeAndImport(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			ctx := t.Context()
			home := t.TempDir()
			a := projectTestDir(t, "A", "read")
			b := projectTestDir(t, "B", "ls")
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
				if len(request.Tools) == 1 && request.Tools[0].Function.Name == "ls" && len(request.Messages) > 0 && request.Messages[len(request.Messages)-1].Role == "user" {
					fmt.Fprint(w, `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"list","function":{"name":"ls","arguments":"{\"path\":\".\"}"}}]},"finish_reason":"tool_calls"}]}`+"\n\ndata: [DONE]\n\n")
					return
				}
				fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"answer"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
			}))
			t.Cleanup(server.Close)
			opts, err := parseOptions([]string{"--offline", "--api", "openai-completions", "--base-url", server.URL, "--model", "fixture"}, io.Discard, "")
			if err != nil {
				t.Fatal(err)
			}
			aDir := sessionDirectory(home, a)
			bDir := sessionDirectory(home, b)
			if engine == "durable" {
				opts.sessionDir = t.TempDir()
				aDir, bDir = opts.sessionDir, opts.sessionDir
			}
			for _, dir := range []string{aDir, bDir} {
				if err := os.MkdirAll(dir, 0700); err != nil {
					t.Fatal(err)
				}
			}
			aPath, bPath := filepath.Join(aDir, "a.jsonl"), filepath.Join(bDir, "b.sqlite")
			aEngine, bEngine := "session", "durable"
			if engine == "session" {
				aPath, bPath = filepath.Join(aDir, "a.sqlite"), filepath.Join(bDir, "b.jsonl")
				aEngine, bEngine = "durable", "session"
			}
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
			writeResourceJSON(t, bSettings, map[string]any{"defaultTools": []string{"ls"}})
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
			if req := receiveProjectRequest(t, requests); len(req.Tools) != 1 || req.Tools[0].Function.Name != "ls" {
				t.Fatalf("destination tool selection = %+v", req.Tools)
			}
			req := receiveProjectRequest(t, requests)
			output := req.Messages[len(req.Messages)-1]
			if output.Role != "tool" || !strings.Contains(fmt.Sprint(output.Content), "only-B.txt") || strings.Contains(fmt.Sprint(output.Content), "only-A.txt") {
				t.Fatalf("destination tool cwd = %+v", output)
			}

			source := filepath.Join(b, "source.jsonl")
			writeBranchedNativeSession(t, source, a)
			first, err := c.Run(ctx, "import", "source.jsonl")
			if err != nil {
				t.Fatal(err)
			}
			second, err := c.Run(ctx, "import", source)
			if err != nil {
				t.Fatal(err)
			}
			if first == second || filepath.Dir(first) != aDir || filepath.Dir(second) != aDir || c.WorkingDirectory() != a || w.Engine() != engine {
				t.Fatalf("imports first=%s second=%s cwd=%s engine=%s", first, second, c.WorkingDirectory(), w.Engine())
			}
			if _, _, trusted, err := c.ProjectTrust(); err != nil || trusted {
				t.Fatalf("source trust = %t, %v", trusted, err)
			}
			for _, path := range []string{first, second} {
				archive, err := readSavedArchive(ctx, path)
				if err != nil {
					t.Fatal(err)
				}
				ids := make([]string, 0, len(archive.Entries))
				for _, entry := range archive.Entries {
					ids = append(ids, entry.ID)
				}
				if archive.ID != "upstream-id" || archive.CWD != a || !slices.Equal(ids, []string{"root", "left", "right"}) || archive.Entries[1].ParentID != "root" || archive.Entries[2].ParentID != "root" {
					t.Fatalf("imported archive at %s: %+v", path, archive)
				}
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
			t.Setenv("GOPI_HOME", home)
			front, _ := startTestFrontend(t, ctx, "--session", first, "--offline",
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

func writeBranchedNativeSession(t *testing.T, path, cwd string) {
	t.Helper()
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	archive := transcriptArchive{TranscriptMetadata: transcript.TranscriptMetadata{ID: "upstream-id", CWD: cwd, Timestamp: stamp}}
	for _, id := range []string{"root", "left", "right"} {
		msg := agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: id}}}
		entry := transcript.Entry{ID: id, Type: transcript.EntryMessage, Time: stamp, Message: &msg}
		if id != "root" {
			entry.ParentID = "root"
		}
		archive.Entries = append(archive.Entries, entry)
	}
	if err := exportArchive(file, path, archive, ""); err != nil {
		t.Error(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCrossProjectModelRoutesFollowTrust(t *testing.T) {
	home := connectTestHome(t)
	a, b := projectTestDir(t, "denied", "read"), projectTestDir(t, "trusted", "read")
	t.Chdir(a)
	t.Setenv("GOPI_PROJECT_ROUTE_KEY", "trusted-key")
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
	writeModels(filepath.Join(b, resources.ProjectDir), "/trusted", "GOPI_PROJECT_ROUTE_KEY")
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

	path := filepath.Join(b, "prior.jsonl")
	registry, err := provider.LoadRegistry()
	if err != nil {
		t.Fatal(err)
	}
	before, err := workspace.Open(ctx, path, "session", sdk.Config{CWD: b, Model: defaultModel, Provider: registry})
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
	for _, ext := range []string{".jsonl", ".sqlite"} {
		// Start each verification in the source project.
		if ext == ".sqlite" {
			sourcePath := filepath.Join(a, "return.jsonl")
			entry := savedModelTestEntry()

			entry.Model = "source/launch"
			writeSavedModelTestTranscript(t, sourcePath, a, []transcript.Entry{entry})
			if err := frontend.commands.OpenSession(ctx, sourcePath); err != nil {
				t.Fatal(err)
			}
		}
		missingPath := filepath.Join(b, "missing"+ext)
		previousPath := frontend.commands.session.Path()
		entry := savedModelTestEntry()
		writeSavedModelTestTranscript(t, missingPath, b, []transcript.Entry{entry})
		if err := frontend.commands.OpenSession(ctx, missingPath); err == nil ||
			!strings.Contains(err.Error(), `no discovered or configured models for endpoint "destination"; specify --model`) {
			t.Fatalf("missing model: %v", err)
		}
		if selected := frontend.commands.session.Path(); selected != previousPath || len(requests) != 0 {
			t.Fatalf("failed switch selected %q and sent %d requests", selected, len(requests))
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
