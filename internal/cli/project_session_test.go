package cli

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/pisession"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/session"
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
			opts, err := parseOptions([]string{"--offline", "--api", "openai-completions", "--base-url", "http://127.0.0.1:1", "--model", "fixture"}, io.Discard, nil, "")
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
			routes, model, err := modelSetup(opts, a, home)
			if err != nil {
				t.Fatal(err)
			}
			cfg := session.Config{CWD: b, Model: model, Provider: routes}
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
			updateCtx, stop := context.WithCancel(ctx)
			h := &toolHost{cwd: a, home: home, options: opts, provider: routes, target: w, commands: c, stderr: io.Discard, updateCtx: updateCtx, stopUpdates: stop}
			t.Cleanup(func() {
				if err := w.Close(); err != nil {
					t.Error(err)
				}
				if err := h.close(); err != nil {
					t.Error(err)
				}
			})
			c.openProjectSession = h.openProjectSession
			if err := h.install(ctx, base, nil, nil, routes.registry.base, nil, trustDenied); err != nil {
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
			tool := h.current.tools
			if len(tool) != 1 || tool[0].Spec().Name != "ls" {
				t.Fatalf("destination tool selection = %+v", tool)
			}
			blocks, err := tool[0].Execute(ctx, json.RawMessage(`{"path":"."}`), nil)
			if err != nil || len(blocks) == 0 || !strings.Contains(blocks[0].Text, "only-B.txt") || strings.Contains(blocks[0].Text, "only-A.txt") {
				t.Fatalf("destination tool cwd = %+v, %v", blocks, err)
			}

			source := filepath.Join(b, "source.jsonl")
			writeBranchedPiSession(t, source, a)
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
			if len(h.current.tools) != 4 {
				t.Fatalf("untrusted project loaded its defaultTools: %+v", h.current.tools)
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
			send, read := startModelRPC(t, "--no-session=false", "--session", first, "--api", "openai-completions", "--base-url", "http://127.0.0.1:1", "--model", "fixture")
			send("startup-trust", "trust", nil)
			result := read(func(record modelRPCRecord) bool { return record.ID == "startup-trust" })
			if !result.Success || !strings.HasPrefix(result.Data.Text, a+" trusted=false") {
				t.Fatalf("startup workspace: %+v", result)
			}
			send("switch", "switch_session", map[string]any{"sessionPath": bPath})
			result = read(func(record modelRPCRecord) bool { return record.ID == "switch" })
			if !result.Success || result.Data.Path != bPath {
				t.Fatalf("RPC switch: %+v", result)
			}
			send("switch-trust", "trust", nil)
			result = read(func(record modelRPCRecord) bool { return record.ID == "switch-trust" })
			if !result.Success || !strings.HasPrefix(result.Data.Text, b+" trusted=true") {
				t.Fatalf("RPC switched workspace: %+v", result)
			}
		})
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

func writeBranchedPiSession(t *testing.T, path, cwd string) {
	t.Helper()
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	archive := pisession.Archive{ID: "upstream-id", CWD: cwd, Timestamp: stamp}
	for _, id := range []string{"root", "left", "right"} {
		msg := agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: id}}}
		entry := session.Entry{ID: id, Type: session.EntryMessage, Time: stamp, Message: &msg}
		if id != "root" {
			entry.ParentID = "root"
		}
		archive.Entries = append(archive.Entries, entry)
	}
	if err := pisession.Encode(file, archive); err != nil {
		t.Error(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}
