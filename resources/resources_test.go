package resources

import (
	"context"
	"errors"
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
	write(filepath.Join(project, "mcp.json"), "{}")
	write(filepath.Join(project, "extensions", "run.json"), `{"command":"example"}`)
	write(filepath.Join(project, "prompts", "review.md"), "---\ndescription: Review\n---\nReview $1 (${2:-default})")
	write(filepath.Join(project, "themes", "dawn.json"), `{"name":"dawn","colors":{"text":"#113355"}}`)
	write(filepath.Join(project, "skills", "inspect", "SKILL.md"), "---\nname: inspect\ndescription: Inspect project\n---\nRead source")
	pkg := filepath.Join(cwd, "bundle")
	write(filepath.Join(pkg, "package.json"), `{"name":"local","gopi":{"prompts":["templates/**/*.md","!templates/skip.md"]}}`)
	write(filepath.Join(pkg, "templates", "show.md"), "Show")
	write(filepath.Join(pkg, "templates", "skip.md"), "Skip")

	hasResources, err := HasProjectResources(cwd, home)
	if err != nil || !hasResources {
		t.Fatalf("HasProjectResources = %v, %v", hasResources, err)
	}
	if _, err := Install(context.Background(), cwd, home, "./bundle", true, false); !errors.Is(err, ErrUntrusted) {
		t.Fatalf("untrusted install error = %v", err)
	}
	untrusted, err := Load(cwd, home, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(untrusted.Prompts)+len(untrusted.Extensions)+len(untrusted.MCPPaths)+len(untrusted.Skills)+len(untrusted.Themes) != 0 ||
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
	if _, err := Install(context.Background(), cwd, home, "./bundle", true, trusted); err != nil {
		t.Fatal(err)
	}
	current, err := Load(cwd, home, trusted)
	if err != nil || len(current.Diagnostics) != 0 {
		t.Fatalf("load = %+v, %v", current, err)
	}
	if current.System != "project system" || len(current.Extensions) != 1 || len(current.MCPPaths) != 1 || len(current.Packages) != 1 {
		t.Fatalf("unexpected trusted snapshot: %+v", current)
	}
	if result, ok := current.ExpandPrompt(`/review "foo bar"`); !ok || result != "Review foo bar (default)" {
		t.Fatalf("ExpandPrompt = %q, %v", result, ok)
	}
	if _, ok := current.ExpandPrompt("/show"); !ok {
		t.Fatal("manifest glob did not discover prompt")
	}
	if _, ok := current.ExpandPrompt("/skip"); ok {
		t.Fatal("manifest exclusion did not hide prompt")
	}
	if theme, ok := current.Theme("dawn"); !ok || string(theme.Colors["text"]) != `"#113355"` {
		t.Fatalf("Theme = %+v, %v", theme, ok)
	}
	if !slices.ContainsFunc(current.Skills, func(skill Skill) bool { return skill.Name == "inspect" }) {
		t.Fatal("trusted skill missing")
	}
	write(filepath.Join(project, "prompts", "review.md"), "Updated $@")
	refreshed, err := current.Refresh()
	if err != nil {
		t.Fatal(err)
	}
	if result, ok := refreshed.ExpandPrompt("/review new"); !ok || result != "Updated new" {
		t.Fatalf("refreshed prompt = %q, %v", result, ok)
	}
	if err := SetTrust(cwd, home, false); err != nil {
		t.Fatal(err)
	}
	trusted, found, err = LookupTrust(cwd, home)
	if err != nil || !found || trusted {
		t.Fatalf("local denial did not override parent trust: %v, %v, %v", trusted, found, err)
	}
}
