package cli

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/gopi/resources"
)

func TestProjectCannotSetItsOwnDefaultTrust(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HOME", root)
	home := filepath.Join(root, "agent")
	cwd := filepath.Join(root, "project")
	projectConfig := filepath.Join(cwd, resources.ProjectDir)
	if err := os.MkdirAll(projectConfig, 0700); err != nil {
		t.Fatal(err)
	}
	writeResourceJSON(t, filepath.Join(projectConfig, "settings.json"), map[string]string{"defaultProjectTrust": "always"})
	check := func(opts options, want projectTrust, wantAsk bool) {
		t.Helper()
		if got, ask, err := opts.resolveProjectTrust(cwd, home); err != nil || got != want || ask != wantAsk {
			t.Fatalf("resolveProjectTrust = %v, %t, %v; want %v, %t", got, ask, err, want, wantAsk)
		}
	}
	check(options{}, trustDenied, true)
	host := &commandSet{res: &resources.Resources{CWD: cwd, Home: home}}
	if policy, err := host.DefaultTrustPolicy(); policy != "ask" || err != nil {
		t.Fatalf("initial trust policy = %q, %v", policy, err)
	}
	if err := host.SaveDefaultTrustPolicy("always"); err != nil {
		t.Fatal(err)
	}
	check(options{}, trustAllowed, false)
	if err := resources.SetTrust(cwd, home, false); err != nil {
		t.Fatal(err)
	}
	check(options{}, trustDenied, false)
	check(options{resourceOptions: resourceOptions{approve: true}}, trustAllowed, false)
}
