package cli

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/daemon"
)

func TestSessionDirectoryMatchesDaemonAndResolvesSymlinks(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	dirA := filepath.Join(root, "one", "proj")
	dirB := filepath.Join(root, "two", "proj")
	for _, d := range []string{dirA, dirB} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	linkA := filepath.Join(root, "proj-link")
	if err := os.Symlink(dirA, linkA); err != nil {
		t.Fatal(err)
	}
	gotA := sessionDirectory(home, dirA)
	gotB := sessionDirectory(home, dirB)
	gotLink := sessionDirectory(home, linkA)
	if gotA == gotB {
		t.Fatalf("distinct dirs with same basename collided: %s", gotA)
	}
	if gotA != gotLink {
		t.Fatalf("symlink alias bucket mismatch: %q vs %q", gotLink, gotA)
	}
	if gotA != daemon.SessionDirectory(home, dirA) {
		t.Fatalf("CLI/daemon bucket mismatch: %q vs %q", gotA, daemon.SessionDirectory(home, dirA))
	}
}

func TestSessionSelectorLookup(t *testing.T) {
	home, cwd, other := t.TempDir(), t.TempDir(), t.TempDir()
	write := func(project, name, data string) string {
		t.Helper()
		path := filepath.Join(sessionDirectory(home, project), name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	local := write(cwd, "audit.sqlite", "")
	write(cwd, "audit-draft.sqlite", "")
	remote := write(other, "remote.sqlite", "")
	foreign := write(other, "foreign-id.sqlite", "")

	for _, tc := range []struct {
		selector, path string
		crossProject   bool
	}{
		{"audit", local, false},
		{"rem", remote, true},
		{"foreign", foreign, true},
		{filepath.Join(cwd, "new.sqlite"), filepath.Join(cwd, "new.sqlite"), false},
	} {
		match, err := (options{}).findSession(t.Context(), home, cwd, tc.selector)
		if err != nil || match.path != tc.path || match.crossProject != tc.crossProject {
			t.Errorf("%s: got %+v, %v", tc.selector, match, err)
		}
	}
	for _, tc := range []struct{ selector, message string }{
		{"aud", "ambiguous"},
		{"absent", "no session found"},
	} {
		if _, err := (options{}).findSession(t.Context(), home, cwd, tc.selector); err == nil || !strings.Contains(err.Error(), tc.message) {
			t.Errorf("%s: got %v, want %q", tc.selector, err, tc.message)
		}
	}
}

func TestSessionRejectsJSONLPaths(t *testing.T) {
	home, cwd := t.TempDir(), t.TempDir()
	existing := filepath.Join(cwd, "existing.jsonl")
	if err := os.WriteFile(existing, []byte(`{"type":"dura-session","id":"old"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(cwd, "a.jsonl")

	for _, candidate := range []string{existing, missing} {
		if _, err := (options{}).findSession(t.Context(), home, cwd, candidate); err == nil || !strings.Contains(err.Error(), "JSONL") {
			t.Fatalf("findSession(%q): err=%v, want JSONL rejection", candidate, err)
		}
	}

	t.Setenv("HOME", t.TempDir())
	t.Setenv("DURA_HOME", home)
	t.Chdir(cwd)
	ioFile, err := os.CreateTemp(t.TempDir(), "io-*")
	if err != nil {
		t.Fatal(err)
	}
	defer ioFile.Close()
	for _, args := range [][]string{
		{"--session", existing, "--offline", "--no-tools", "--api", "openai-completions", "--base-url", "http://127.0.0.1:1", "--model", "fixture"},
		{"--session", missing, "--offline", "--no-tools", "--api", "openai-completions", "--base-url", "http://127.0.0.1:1", "--model", "fixture"},
		{"--fork", existing, "--offline", "--no-tools", "--api", "openai-completions", "--base-url", "http://127.0.0.1:1", "--model", "fixture"},
	} {
		stderr := new(bytes.Buffer)
		err := Run(t.Context(), args, ioFile, ioFile, stderr)
		if err == nil || !strings.Contains(err.Error(), "JSONL") {
			t.Fatalf("Run(%v): err=%v, want JSONL rejection", args, err)
		}
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected non-existent .jsonl was created on disk: %v", err)
	}
}
