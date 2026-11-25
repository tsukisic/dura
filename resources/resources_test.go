package resources

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestTrustAndRefresh(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HOME", root)
	home, cwd := filepath.Join(root, "home"), filepath.Join(root, "project")
	project := filepath.Join(cwd, ProjectDir)
	write := func(path, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(home, "SYSTEM.md"), "personal system")
	write(filepath.Join(cwd, "AGENTS.md"), "project overview")
	write(filepath.Join(project, "SYSTEM.md"), "project system")
	write(filepath.Join(project, "skills", "inspect", "SKILL.md"), "---\nname: inspect\ndescription: Inspect project\n---\nRead source")
	hasResources, err := HasProjectResources(cwd, home)
	if err != nil || !hasResources {
		t.Fatalf("HasProjectResources = %v, %v", hasResources, err)
	}
	untrusted, err := Load(cwd, home, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(untrusted.Skills) != 0 ||
		!strings.Contains(untrusted.SystemPrompt(""), "project overview") || untrusted.System != "personal system" {
		t.Fatalf("untrusted snapshot has unexpected contents: %+v", untrusted)
	}
	if err := SetTrust(root, home, true); err != nil {
		t.Fatal(err)
	}
	trusted, found, err := LookupTrust(cwd, home)
	if err != nil || !found || !trusted {
		t.Fatalf("LookupTrust = %v, %v, %v", trusted, found, err)
	}
	current, err := Load(cwd, home, trusted)
	if err != nil || len(current.Diagnostics) != 0 {
		t.Fatalf("load = %+v, %v", current, err)
	}
	if current.System != "project system" {
		t.Fatalf("unexpected trusted snapshot: %+v", current)
	}
	if !slices.ContainsFunc(current.Skills, func(skill Skill) bool { return skill.Name == "inspect" }) {
		t.Fatal("trusted skill missing")
	}
	write(filepath.Join(project, "skills", "inspect", "SKILL.md"), "---\nname: inspect\ndescription: Inspect project\n---\nUpdated skill")
	refreshed, err := current.Refresh()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(refreshed.Skills, func(skill Skill) bool {
		return skill.Name == "inspect" && strings.Contains(skill.Render("new"), "Updated skill")
	}) {
		t.Fatal("refreshed skill missing or stale")
	}
	if err := SetTrust(cwd, home, false); err != nil {
		t.Fatal(err)
	}
	trusted, found, err = LookupTrust(cwd, home)
	if err != nil || !found || trusted {
		t.Fatalf("local denial did not override parent trust: %v, %v, %v", trusted, found, err)
	}
}
