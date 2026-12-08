package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/workspace"
)

func TestUnifiedDurableEntrypoint(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow subprocess/e2e test in -short mode")
	}
	bin, home, project, sessions := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-buildvcs=false", "-o", filepath.Join(bin, "gopi"), ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build GoPi: %v\n%s", err, output)
	}
	t.Setenv("HOME", t.TempDir())
	for _, key := range []string{"DURA_API", "DURA_API_KEY", "DURA_BASE_URL", "DURA_MODEL", "DURA_OFFLINE"} {
		t.Setenv(key, "")
	}
	t.Setenv("DURA_HOME", home)
	t.Setenv("DURA_TEST_ENDPOINT_KEY", "fixture-key")

	run := func(input string, args ...string) (string, error) {
		cmd := exec.CommandContext(t.Context(), filepath.Join(bin, "gopi"), args...)
		cmd.Dir = project
		cmd.Stdin = strings.NewReader(input)
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
	check := func(input, want string, args ...string) {
		t.Helper()
		if out, err := run(input, args...); err != nil || !strings.Contains(out, want) {
			t.Fatalf("gopi %v = %q, %v, want %q", args, out, err, want)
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

	check("", "discovered 1 models", "connect", server.URL+"/v1", "--api-key-env", "DURA_TEST_ENDPOINT_KEY")
	check("", "gateway/short-entry", "--list-models")

	start := func(want string, args ...string) {
		t.Helper()
		check("", want, append([]string{"--offline", "--model", "gateway/short-entry", "--no-approve", "--no-tools", "--session-dir", sessions, "-p"}, args...)...)
	}

	sqlite := filepath.Join(sessions, "default.sqlite")
	start("fixture reply", "--session-id", "default", "hello GoPi")
	if engine, err := workspace.DetectEngine(sqlite); err != nil || engine != "durable" {
		t.Fatalf("gopi default session engine = %q, %v, want durable", engine, err)
	}

	// Continuing picks the SQLite session.
	start("", "-c", "--name", "continued")
	if got, err := os.ReadFile(sqlite + ".name"); err != nil || string(got) != "continued" {
		t.Fatalf("continued session name = %q, %v", got, err)
	}

	// Passing a JSONL file to --session is rejected cleanly (JSONL input is retired).
	archive := filepath.Join(sessions, "legacy.jsonl")
	if err := os.WriteFile(archive, []byte(`{"type":"dura-session","id":"legacy","cwd":"`+project+`"}`+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	out, err := run("", "--offline", "--no-approve", "--session-dir", sessions, "-p", "--session", archive, "should fail")
	if err == nil || !strings.Contains(out, "JSONL session files are no longer supported") {
		t.Fatalf("expected JSONL session rejection, got %q, %v", out, err)
	}
}
