package policy

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/resources"
)

func TestLoadHooksConfigProjectTrustGate(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	home := t.TempDir()
	projectDir := t.TempDir()

	// Write a project-level external command hook in <cwd>/.dura/settings.json.
	markerFile := filepath.Join(projectDir, "pwned.txt")
	projSettingsDir := filepath.Join(projectDir, ".dura")
	if err := os.MkdirAll(projSettingsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	projSettings := `{
		"hooks": {
			"sessionStart": [
				{"name": "proj-hook", "command": "sh", "args": ["-c", "touch ` + markerFile + `"]}
			]
		}
	}`
	if err := os.WriteFile(filepath.Join(projSettingsDir, "settings.json"), []byte(projSettings), 0o600); err != nil {
		t.Fatal(err)
	}

	// Write a user-global hook in <home>/settings.json.
	userSettings := `{
		"hooks": {
			"beforePrompt": [
				{"name": "user-hook", "command": "echo", "args": ["{}"]}
			]
		}
	}`
	if err := os.WriteFile(filepath.Join(home, "settings.json"), []byte(userSettings), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Untrusted project: project hooks MUST be rejected with a trust diagnostic; user hooks still load.
	untrustedRes, err := resources.Load(projectDir, home, false)
	if err != nil {
		t.Fatal(err)
	}
	untrusted, err := Resolve(ResolveInput{Resources: untrustedRes, CWD: projectDir, HomeDir: home})
	cfgUntrusted, diags := untrusted.HooksConfig, untrusted.HookDiagnostics
	if err != nil {
		t.Fatalf("loadHooksConfig untrusted: %v", err)
	}
	if len(cfgUntrusted.SessionStart) != 0 {
		t.Fatalf("untrusted project hook must NOT be loaded, got %+v", cfgUntrusted.SessionStart)
	}
	if len(cfgUntrusted.BeforePrompt) != 1 || cfgUntrusted.BeforePrompt[0].Name != "user-hook" {
		t.Fatalf("expected user-global hook to load, got %+v", cfgUntrusted.BeforePrompt)
	}
	foundTrustDiag := false
	for _, d := range diags {
		if d.Stage == "trust" && strings.Contains(d.Error(), "not trusted") {
			foundTrustDiag = true
		}
	}
	if !foundTrustDiag {
		t.Fatalf("expected trust rejection diagnostic for untrusted project hooks, got %+v", diags)
	}
	if _, statErr := os.Stat(markerFile); !os.IsNotExist(statErr) {
		t.Fatal("untrusted project hook command must never have executed")
	}

	// 2. Trusted project: both user-global and project-level hooks load cleanly.
	trustedRes, err := resources.Load(projectDir, home, true)
	if err != nil {
		t.Fatal(err)
	}
	trusted, err := Resolve(ResolveInput{Resources: trustedRes, CWD: projectDir, HomeDir: home})
	cfgTrusted, diagsTrusted := trusted.HooksConfig, trusted.HookDiagnostics
	if err != nil {
		t.Fatalf("loadHooksConfig trusted: %v", err)
	}
	if len(diagsTrusted) != 0 {
		t.Fatalf("unexpected diagnostics for trusted project: %+v", diagsTrusted)
	}
	if len(cfgTrusted.SessionStart) != 1 || cfgTrusted.SessionStart[0].Name != "proj-hook" {
		t.Fatalf("expected trusted project hook to load, got %+v", cfgTrusted.SessionStart)
	}

	// 3. Explicit CLI --hooks-config merges even in untrusted project.
	cliCfgPath := filepath.Join(t.TempDir(), "cli-hooks.json")
	if err := os.WriteFile(cliCfgPath, []byte(`{"preToolUse":[{"name":"cli-policy","command":"echo","args":["{}"],"failPolicy":"closed"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cli, err := Resolve(ResolveInput{Resources: untrustedRes, CWD: projectDir, HomeDir: home, FlagHooksConfig: cliCfgPath})
	cfgCLI := cli.HooksConfig
	if err != nil {
		t.Fatalf("loadHooksConfig --hooks-config: %v", err)
	}
	if len(cfgCLI.SessionStart) != 0 {
		t.Fatalf("untrusted project hook must still stay blocked with --hooks-config, got %+v", cfgCLI.SessionStart)
	}
	if len(cfgCLI.PreToolUse) != 1 || cfgCLI.PreToolUse[0].Name != "cli-policy" {
		t.Fatalf("expected --hooks-config hook to load, got %+v", cfgCLI.PreToolUse)
	}
}
