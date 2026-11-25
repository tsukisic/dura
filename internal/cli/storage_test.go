package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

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
	local := write(cwd, "audit.jsonl", "")
	write(cwd, "audit-draft.jsonl", "")
	remote := write(other, "remote.sqlite", "")
	foreign := write(other, "20261119_source.jsonl", `{"type":"gopi-session","id":"foreign-id","cwd":"`+other+`"}`)

	for _, tc := range []struct {
		selector, path string
		crossProject   bool
	}{
		{"audit", local, false},
		{"rem", remote, true},
		{"foreign", foreign, true},
		{filepath.Join(cwd, "new.jsonl"), filepath.Join(cwd, "new.jsonl"), false},
	} {
		match, err := (options{}).findSession(home, cwd, tc.selector)
		if err != nil || match.path != tc.path || match.crossProject != tc.crossProject {
			t.Errorf("%s: got %+v, %v", tc.selector, match, err)
		}
	}
	for _, tc := range []struct{ selector, message string }{
		{"aud", "ambiguous"},
		{"absent", "no session found"},
	} {
		if _, err := (options{}).findSession(home, cwd, tc.selector); err == nil || !strings.Contains(err.Error(), tc.message) {
			t.Errorf("%s: got %v, want %q", tc.selector, err, tc.message)
		}
	}
}
