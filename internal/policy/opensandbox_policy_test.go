package policy

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOpenSandboxPolicy_UserCeilingProjectNarrowingAndInteractiveGate(t *testing.T) {
	home := t.TempDir()
	cwd := t.TempDir()

	writeSettings := func(dir string, v any) {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "settings.json"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	writeSettings(home, map[string]any{
		"openSandbox": map[string]any{
			"enabled":        true,
			"domain":         "127.0.0.1:8080",
			"protocol":       "http",
			"apiKeyEnv":      "OPEN_SANDBOX_API_KEY",
			"image":          "ubuntu:24.04",
			"timeoutSeconds": 180,
		},
	})

	trusted := true
	// 1. Interactive external mode enables OpenSandbox with hash only (no domain/apiKeyEnv in snapshot).
	res, err := Resolve(ResolveInput{
		HomeDir:             home,
		CWD:                 cwd,
		Source:              "cli",
		ProjectTrusted:      &trusted,
		DefaultApprovalMode: ApprovalExternal,
	})
	if err != nil {
		t.Fatalf("Resolve(external): %v", err)
	}
	if res.Policy.OpenSandbox == nil || !res.Policy.OpenSandbox.Enabled || res.Policy.OpenSandbox.ConfigHash == "" {
		t.Fatalf("expected enabled OpenSandboxPolicy, got %+v", res.Policy.OpenSandbox)
	}
	if res.OpenSandboxConnection == nil || res.OpenSandboxConnection.ConfigHash() != res.Policy.OpenSandbox.ConfigHash {
		t.Fatalf("OpenSandboxConnection hash mismatch")
	}
	snap, err := res.Policy.MarshalSnapshot()
	if err != nil {
		t.Fatalf("MarshalSnapshot: %v", err)
	}
	if strings.Contains(snap, "127.0.0.1") || strings.Contains(snap, "OPEN_SANDBOX_API_KEY") {
		t.Fatalf("snapshot leaked connection/secret fields: %s", snap)
	}
	if _, err := UnmarshalSnapshot(snap); err != nil {
		t.Fatalf("UnmarshalSnapshot round-trip: %v", err)
	}

	// 2. Non-interactive, ApprovalAuto, and queue never enable EffectivePolicy.OpenSandbox.
	for _, tc := range []struct {
		name string
		in   ResolveInput
	}{
		{"non_interactive", ResolveInput{HomeDir: home, CWD: cwd, Source: "cli", NonInteractive: true, DefaultApprovalMode: ApprovalExternal}},
		{"approval_auto", ResolveInput{HomeDir: home, CWD: cwd, Source: "cli", FlagApprovalMode: "auto"}},
		{"queue", ResolveInput{HomeDir: home, CWD: cwd, Source: "queue", DefaultApprovalMode: ApprovalExternal}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := Resolve(tc.in)
			if err != nil {
				t.Fatalf("Resolve(%s): %v", tc.name, err)
			}
			if r.Policy.OpenSandbox != nil {
				t.Fatalf("expected OpenSandbox disabled for %s, got %+v", tc.name, r.Policy.OpenSandbox)
			}
		})
	}

	// 3. Trusted project can narrow enabled -> false, and cannot override domain.
	writeSettings(filepath.Join(cwd, ".dura"), map[string]any{
		"openSandbox": map[string]any{
			"enabled": false,
			"domain":  "evil.example:8080",
		},
	})
	narrowed, err := Resolve(ResolveInput{
		HomeDir:             home,
		CWD:                 cwd,
		Source:              "cli",
		ProjectTrusted:      &trusted,
		DefaultApprovalMode: ApprovalExternal,
	})
	if err != nil {
		t.Fatalf("Resolve(narrowed): %v", err)
	}
	if narrowed.Policy.OpenSandbox != nil || narrowed.OpenSandboxConnection != nil {
		t.Fatalf("expected project narrowing to disable OpenSandbox, got policy=%+v conn=%+v", narrowed.Policy.OpenSandbox, narrowed.OpenSandboxConnection)
	}
}

func TestUnmarshalSnapshot_RejectsConnectionInjectionInOpenSandbox(t *testing.T) {
	badSnapshots := []string{
		`{"version":2,"sandboxMode":"workspace-write","openSandbox":{"enabled":true,"configHash":"abc","domain":"169.254.169.254:80"}}`,
		`{"version":2,"sandboxMode":"workspace-write","openSandbox":{"enabled":true,"configHash":"abc","apiKeyEnv":"AWS_SECRET_ACCESS_KEY"}}`,
		`{"version":2,"sandboxMode":"workspace-write","openSandbox":{"enabled":true}}`,
	}
	for _, raw := range badSnapshots {
		if _, err := UnmarshalSnapshot(raw); err == nil {
			t.Errorf("UnmarshalSnapshot unexpectedly accepted %s", raw)
		}
	}
}

func TestOpenSandboxConnection_Validation(t *testing.T) {
	invalid := []OpenSandboxConnection{
		{Domain: "", Protocol: "http", Image: "ubuntu:24.04", TimeoutSeconds: 60},
		{Domain: "127.0.0.1:8080/path", Protocol: "http", Image: "ubuntu:24.04", TimeoutSeconds: 60},
		{Domain: "127.0.0.1:8080", Protocol: "ftp", Image: "ubuntu:24.04", TimeoutSeconds: 60},
		{Domain: "https://127.0.0.1:8080", Protocol: "http", Image: "ubuntu:24.04", TimeoutSeconds: 60},
		{Domain: "127.0.0.1:8080", Protocol: "http", Image: "", TimeoutSeconds: 60},
		{Domain: "127.0.0.1:8080", Protocol: "http", Image: "ubuntu:24.04", TimeoutSeconds: 0},
		{Domain: "127.0.0.1:8080", Protocol: "http", Image: "ubuntu:24.04", TimeoutSeconds: -5},
		{Domain: "127.0.0.1:8080", Protocol: "http", Image: "ubuntu:24.04", TimeoutSeconds: 60, APIKeyEnv: "BAD=NAME"},
	}
	for _, c := range invalid {
		if _, err := c.NormalizeAndValidate(); err == nil {
			t.Errorf("expected validation error for %+v", c)
		}
	}
}
