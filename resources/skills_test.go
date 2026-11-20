package resources

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestSkillDiscoveryScopesAndOverrides(t *testing.T) {
	root, err := canonicalDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	person, home := filepath.Join(root, "user"), filepath.Join(root, "custom-gopi")
	repo := filepath.Join(root, "repo")
	cwd := filepath.Join(repo, "nested")
	t.Setenv("HOME", person)
	t.Setenv("PI_CODING_AGENT_DIR", filepath.Join(root, "pi-override"))
	write := func(dir, relative, content string) {
		t.Helper()
		writeConfigFixture(t, filepath.Join(dir, relative), content)
	}
	body := func(name string) string {
		return "---\nname: " + name + "\ndescription: " + name + " description\n---\n" + name + " body"
	}
	write(repo, ".git", "gitdir: /fixture/worktree")
	write(root, ".agents/skills/above/SKILL.md", body("above"))
	write(cwd, ".agents/skills/near/SKILL.md", body("near"))
	write(cwd, ".agents/skills/direct.md", body("direct"))
	write(cwd, ".agents/skills/group/scoped.md", body("scoped"))
	write(cwd, ".agents/skills/.ignore", "skip/\n")
	write(cwd, ".agents/skills/skip/SKILL.md", body("skip"))
	write(repo, ".agents/skills/repo/SKILL.md", body("repo"))
	write(home, "skills/legacy.md", body("legacy"))
	write(home, "custom/SKILL.md", body("explicit"))
	write(home, "settings.json", `{"skills":["custom","!linked","+skills/linked"]}`)
	write(person, ".agents/skills/shared/SKILL.md", body("shared"))
	write(person, ".pi/agent/skills/pi/SKILL.md", body("pi"))
	write(filepath.Join(root, "pi-override"), "skills/pi-override/SKILL.md", body("pi-override"))
	external := filepath.Join(root, "linked")
	write(external, "SKILL.md", body("linked"))
	link := filepath.Join(home, "skills", "linked")
	if err := os.Symlink(external, link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(home, "skills"), filepath.Join(home, "skills", "loop")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(external, "SKILL.md"), filepath.Join(home, "skills", "z-alias.md")); err != nil {
		t.Fatal(err)
	}
	load := func(trusted bool, want ...string) *Resources {
		t.Helper()
		r, err := Load(cwd, home, trusted)
		if err != nil || len(r.Diagnostics) != 0 {
			t.Fatalf("Load trusted=%t: %v, diagnostics %v", trusted, err, r.Diagnostics)
		}
		var names []string
		for _, s := range r.Skills {
			names = append(names, s.Name)
		}
		slices.Sort(names)
		slices.Sort(want)
		if !slices.Equal(names, want) {
			t.Fatalf("trusted=%t skills %v, want %v", trusted, names, want)
		}
		return r
	}
	load(false, "explicit", "legacy", "linked", "shared")
	trusted := load(true, "explicit", "legacy", "linked", "near", "repo", "scoped", "shared")
	var near ConfigResource
	for _, item := range trusted.SkillConfig() {
		if item.Name == "near" {
			near = item
		}
	}
	if !near.Enabled || !near.Project || near.Path == "" {
		t.Fatalf("near config = %+v", near)
	}
	disabled := false
	if err := SetResourceOverride(cwd, home, near, true, true, &disabled); err != nil {
		t.Fatal(err)
	}
	fresh := load(true, "explicit", "legacy", "linked", "repo", "scoped", "shared")
	if !slices.ContainsFunc(fresh.SkillConfig(), func(item ConfigResource) bool {
		return item.Name == "near" && !item.Enabled && item.Path == near.Path
	}) {
		t.Fatal("disabled skill is missing from the configuration list")
	}
	if strings.Contains(fresh.SystemPrompt(""), "near description") {
		t.Fatal("disabled skill leaked into the system prompt")
	}
}

func TestNestedWorktreeUsesItsOwnContextAtTheRepositoryScope(t *testing.T) {
	root, err := canonicalDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", root)
	main := filepath.Join(root, "main")
	worktree := filepath.Join(main, "worktrees", "child")
	gitDir := filepath.Join(main, ".git", "worktrees", "child")
	home := filepath.Join(root, "gopi")
	writeConfigFixture(t, filepath.Join(home, "AGENTS.md"), "personal")
	writeConfigFixture(t, filepath.Join(main, "AGENTS.md"), "main")
	writeConfigFixture(t, filepath.Join(worktree, "AGENTS.md"), "worktree")
	writeConfigFixture(t, filepath.Join(worktree, ".git"), "gitdir: "+gitDir)
	writeConfigFixture(t, filepath.Join(gitDir, "commondir"), "../..")
	r, err := Load(worktree, home, false)
	if err != nil {
		t.Fatal(err)
	}
	var contents []string
	for _, file := range r.Context {
		contents = append(contents, file.Content)
	}
	if !slices.Equal(contents, []string{"personal", "worktree"}) {
		t.Fatalf("context = %v", contents)
	}
	if err := SetUserSetting(home, "noContextFiles", true); err != nil {
		t.Fatal(err)
	}
	refreshed, err := r.Refresh()
	if err != nil || len(refreshed.Context) != 0 {
		t.Fatalf("context after changing settings = %v, %v", refreshed, err)
	}
}
