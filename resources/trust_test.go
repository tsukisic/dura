package resources

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTrustParentReplacesChildDenial(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "gopi-home")
	parent := filepath.Join(root, "workspaces")
	child := filepath.Join(parent, "project")
	sibling := filepath.Join(parent, "sibling")
	for _, dir := range []string{child, sibling} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	alias := filepath.Join(root, "alias")
	if err := os.Symlink(child, alias); err != nil {
		t.Fatal(err)
	}
	if err := SetTrust(alias, home, false); err != nil {
		t.Fatal(err)
	}
	if err := TrustParent(alias, home); err != nil {
		t.Fatal(err)
	}
	canonicalParent, err := canonicalDir(parent)
	if err != nil {
		t.Fatal(err)
	}
	for _, project := range []string{alias, child, sibling} {
		got, err := FindTrust(project, home)
		if err != nil || got == nil || !got.Trusted || got.Path != canonicalParent {
			t.Fatalf("FindTrust(%q) = %+v, %v", project, got, err)
		}
	}
}

func TestHasProjectResourcesExcludesPersonalConfiguration(t *testing.T) {
	cwd := t.TempDir()
	t.Setenv("HOME", cwd)
	home := filepath.Join(cwd, ProjectDir)
	for _, dir := range []string{home, userAgentsSkillDir()} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(home, "settings.json"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := HasProjectResources(cwd, home); err != nil || got {
		t.Fatalf("personal configuration: HasProjectResources = %t, %v", got, err)
	}
	if got, err := HasProjectResources(cwd, filepath.Join(cwd, "other", ProjectDir)); err != nil || !got {
		t.Fatalf("project configuration: HasProjectResources = %t, %v", got, err)
	}
}
