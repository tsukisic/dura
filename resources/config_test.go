package resources

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestPackageResourceOverrideAcrossScopes(t *testing.T) {
	cwd, home := t.TempDir(), t.TempDir()
	pkg := filepath.Join(cwd, "package")
	writeConfigFixture(t, filepath.Join(pkg, "prompts", "review.md"), "Review this change.")
	writeConfigFixture(t, filepath.Join(pkg, "prompts", "hidden.md"), "Hidden by the manifest.")
	writeConfigFixture(t, filepath.Join(pkg, "package.json"), `{"gopi":{"prompts":["prompts/review.md"]}}`)
	if _, err := Install(context.Background(), cwd, home, pkg, false, false); err != nil {
		t.Fatal(err)
	}
	catalog, err := ListResourceConfig(cwd, home, false, false)
	if err != nil {
		t.Fatal(err)
	}
	var review ConfigResource
	for _, item := range catalog {
		if item.Kind == "prompts" {
			if item.Label != "prompts/review.md" || !item.Enabled {
				t.Fatalf("unexpected resource %+v", item)
			}
			review = item
		}
	}
	if review.Path == "" {
		t.Fatal("review prompt is missing from config")
	}
	disabled, enabled := false, true
	if err := SetResourceOverride(cwd, home, review, false, false, &disabled); err != nil {
		t.Fatal(err)
	}
	if err := SetResourceOverride(cwd, home, review, true, true, &enabled); err != nil {
		t.Fatal(err)
	}
	assertPrompts := func(trusted bool, count int) {
		t.Helper()
		res, err := Load(cwd, home, trusted)
		if err != nil || len(res.Diagnostics) != 0 || len(res.Prompts) != count {
			t.Fatalf("trusted=%v load=%+v err=%v", trusted, res, err)
		}
	}
	assertPrompts(false, 0)
	assertPrompts(true, 1)
	if err := SetResourceOverride(cwd, home, review, true, true, nil); err != nil {
		t.Fatal(err)
	}
	assertPrompts(true, 0)
}

func writeConfigFixture(t *testing.T, path, contents string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}
