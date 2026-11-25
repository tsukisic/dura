package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/workspace"
)

func TestShortEntrypoints(t *testing.T) {
	bin, home, project, sessions := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	for _, key := range []string{"GOPI_API", "GOPI_API_KEY", "GOPI_BASE_URL", "GOPI_MODEL", "GOPI_OFFLINE"} {
		t.Setenv(key, "")
	}
	t.Setenv("GOPI_HOME", home)
	t.Setenv("GOPI_TEST_ENDPOINT_KEY", "fixture-key")
	build := exec.CommandContext(t.Context(), "go", "build", "-buildvcs=false", "-o", filepath.Join(bin, "gopi"), ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build GoPi: %v\n%s", err, output)
	}
	for _, entry := range []string{"gop", "god"} {
		if err := os.Symlink("gopi", filepath.Join(bin, entry)); err != nil {
			t.Fatal(err)
		}
	}

	run := func(entry, input string, args ...string) (string, error) {
		cmd := exec.CommandContext(t.Context(), filepath.Join(bin, entry), args...)
		cmd.Dir = project
		cmd.Stdin = strings.NewReader(input)
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
	check := func(entry, input, want string, args ...string) {
		t.Helper()
		if out, err := run(entry, input, args...); err != nil || !strings.Contains(out, want) {
			t.Fatalf("%s %v = %q, %v, want %q", entry, args, out, err, want)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-key" {
			t.Errorf("%s did not receive the endpoint key", r.URL.Path)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v1/models":
			fmt.Fprint(w, `{"data":[{"id":"short-entry"}]}`)
		case "/v1/responses":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, `data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"fixture reply"}]}]}}`+"\n\n")
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	check("gop", "", "discovered 1 models", "connect", server.URL+"/v1", "--api-key-env", "GOPI_TEST_ENDPOINT_KEY")
	check("god", "", "gateway/short-entry", "--list-models")

	start := func(entry, want string, args ...string) {
		t.Helper()
		check(entry, "", want, append([]string{"--offline", "--model", "gateway/short-entry", "--no-approve", "--no-tools", "--session-dir", sessions, "-p"}, args...)...)
	}
	jsonl := filepath.Join(sessions, "plain.jsonl")
	sqlite := filepath.Join(sessions, "durable.sqlite")
	start("gop", "fixture reply", "--session-id", "plain", "hello JSONL")
	start("god", "fixture reply", "--session-id", "durable", "hello SQLite")
	for path, want := range map[string]string{jsonl: "session", sqlite: "durable"} {
		if got, err := workspace.DetectEngine(path); err != nil || got != want {
			t.Fatalf("%s engine = %q, %v, want %q", path, got, err, want)
		}
	}
	setOlder := func(path string) {
		t.Helper()
		old := time.Now().Add(-time.Hour)
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	checkSelection := func(entry, path string, args ...string) {
		t.Helper()
		label := strings.Join(append([]string{entry}, args...), " ")
		start(entry, "", append(args, "--name", label)...)
		if got, err := os.ReadFile(path + ".name"); err != nil || string(got) != label {
			t.Fatalf("%s selected the wrong file: %q, %v", label, got, err)
		}
	}
	setOlder(jsonl)
	checkSelection("gopi", sqlite, "-c")
	checkSelection("gop", jsonl, "-c")
	checkSelection("gop", sqlite, "-c", "--engine", "durable")
	setOlder(sqlite)
	checkSelection("god", sqlite, "-c")
	checkSelection("god", jsonl, "-c", "--engine=session")
	checkSelection("gopi", sqlite, "--session", sqlite)
	start("gopi", "fixture reply", "--session-id", "default", "hello GoPi")
	if engine, err := workspace.DetectEngine(filepath.Join(sessions, "default.jsonl")); err != nil || engine != "session" {
		t.Fatalf("gopi default engine = %q, %v", engine, err)
	}

	collision := filepath.Join(sessions, "collision.jsonl")
	start("god", "fixture reply", "--session", collision, "SQLite with a JSONL name")
	for _, tc := range []struct{ entry, path, engine, flag, selector string }{
		{"gop", sqlite, "durable", "--session", sqlite},
		{"god", jsonl, "session", "--session", jsonl},
		{"gop", collision, "durable", "--session-id", "collision"},
	} {
		before, err := os.ReadFile(tc.path)
		if err != nil {
			t.Fatal(err)
		}
		out, err := run(tc.entry, "", "--offline", "--no-approve", "--session-dir", sessions, "-p", tc.flag, tc.selector, "should not run")
		if err == nil || !strings.Contains(out, "uses the "+tc.engine+" engine") || !strings.Contains(out, "--engine "+tc.engine) {
			t.Fatalf("%s accepted incompatible file: %q, %v", tc.entry, out, err)
		}
		if after, err := os.ReadFile(tc.path); err != nil || !bytes.Equal(before, after) {
			t.Fatalf("%s changed incompatible session %s: %v", tc.entry, tc.path, err)
		}
	}
}
