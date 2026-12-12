package policy

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/tsukisic/dura/resources"
)

func writeJSONFile(t *testing.T, p string, v any) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		t.Fatal(err)
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestResolveUserCeilingAndProjectNarrowingOnly(t *testing.T) {
	home := t.TempDir()
	work := t.TempDir()
	extraUser := t.TempDir()
	extraProj := t.TempDir()

	// User ceiling: workspace-write, networkAccess: false, agents.enabled: true, readableRoots: [extraUser]
	writeJSONFile(t, filepath.Join(home, "settings.json"), map[string]any{
		"sandboxMode":   "workspace-write",
		"networkAccess": false,
		"agents":        map[string]any{"enabled": true},
		"filesystem":    map[string]any{"readableRoots": []string{extraUser}},
	})
	// Trusted project attempts to ESCALATE sandboxMode -> danger-full-access, networkAccess -> true, readableRoots -> [extraProj]
	writeJSONFile(t, filepath.Join(work, ".dura", "settings.json"), map[string]any{
		"sandboxMode":   "danger-full-access",
		"networkAccess": true,
		"filesystem":    map[string]any{"readableRoots": []string{extraProj}},
	})
	if err := resources.SetTrust(work, home, true); err != nil {
		t.Fatal(err)
	}

	got, err := Resolve(ResolveInput{HomeDir: home, CWD: work, Source: "cli"})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if got.Policy.SandboxMode != SandboxWorkspaceWrite {
		t.Fatalf("project escalated sandboxMode to %q, want workspace-write", got.Policy.SandboxMode)
	}
	if got.Policy.NetworkAccess {
		t.Fatal("project escalated networkAccess to true, want false")
	}
	if !got.Policy.AgentsEnabled {
		t.Fatal("expected agents.enabled=true from user settings")
	}
	canonUser, _ := filepath.EvalSymlinks(extraUser)
	canonProj, _ := filepath.EvalSymlinks(extraProj)
	if !slices.Contains(got.Policy.ReadableRoots, canonUser) {
		t.Fatalf("missing user readableRoot %q in %v", canonUser, got.Policy.ReadableRoots)
	}
	if slices.Contains(got.Policy.ReadableRoots, canonProj) {
		t.Fatalf("project must NOT add arbitrary readableRoot %q: %v", canonProj, got.Policy.ReadableRoots)
	}

	// Project CAN narrow sandboxMode -> read-only and agents.enabled -> false!
	writeJSONFile(t, filepath.Join(work, ".dura", "settings.json"), map[string]any{
		"sandboxMode": "read-only",
		"agents":      map[string]any{"enabled": false},
	})
	narrowed, err := Resolve(ResolveInput{HomeDir: home, CWD: work, Source: "cli"})
	if err != nil {
		t.Fatalf("Resolve narrowed: %v", err)
	}
	if narrowed.Policy.SandboxMode != SandboxReadOnly {
		t.Fatalf("expected project narrowing to read-only, got %q", narrowed.Policy.SandboxMode)
	}
	if narrowed.Policy.AgentsEnabled {
		t.Fatal("expected project narrowing agents.enabled=false")
	}
}

func TestResolveDefaultsAndQueueIsolation(t *testing.T) {
	home := t.TempDir()
	work := t.TempDir()

	// Empty settings: new session defaults to workspace-write, os, networkAccess=false, agents.enabled=true.
	def, err := Resolve(ResolveInput{HomeDir: home, CWD: work, Source: "cli"})
	if err != nil {
		t.Fatalf("Resolve default: %v", err)
	}
	if def.Policy.SandboxMode != SandboxWorkspaceWrite || def.Policy.NetworkAccess || !def.Policy.AgentsEnabled {
		t.Fatalf("unexpected new defaults: %+v", def.Policy)
	}

	// Explicit danger-full-access preserves agents.enabled=true by default.
	dfa, err := Resolve(ResolveInput{HomeDir: home, CWD: work, Source: "cli", FlagSandboxMode: "danger-full-access"})
	if err != nil {
		t.Fatalf("Resolve danger-full-access: %v", err)
	}
	if dfa.Policy.SandboxMode != SandboxDangerFullAccess || !dfa.Policy.AgentsEnabled {
		t.Fatalf("unexpected danger-full-access policy: %+v", dfa.Policy)
	}

	// Queue source ignores user interactive networkAccess=true and disables trusted project hooks/MCP!
	writeJSONFile(t, filepath.Join(home, "settings.json"), map[string]any{
		"sandboxMode":   "danger-full-access",
		"networkAccess": true,
		"agents":        map[string]any{"enabled": true},
	})
	writeJSONFile(t, filepath.Join(work, ".dura", "settings.json"), map[string]any{
		"mcpServers": map[string]any{
			"proj_stdio": map[string]any{"command": "echo"},
		},
		"hooks": map[string]any{
			"preToolUse": []any{map[string]any{"name": "p1", "command": "echo hi"}},
		},
	})
	if err := resources.SetTrust(work, home, true); err != nil {
		t.Fatal(err)
	}

	q, err := Resolve(ResolveInput{HomeDir: home, CWD: work, Source: "queue"})
	if err != nil {
		t.Fatalf("Resolve queue: %v", err)
	}
	if q.Policy.SandboxMode != SandboxWorkspaceWrite {
		t.Fatalf("queue sandboxMode = %q, want workspace-write", q.Policy.SandboxMode)
	}
	if q.Policy.NetworkAccess {
		t.Fatal("queue must default networkAccess=false even when user settings has true")
	}
	if len(q.MCPServers) != 0 {
		t.Fatalf("queue must not load project mcpServers, got %v", q.MCPServers)
	}
	if !q.HooksConfig.IsEmpty() {
		t.Fatalf("queue must not load project hooks, got %+v", q.HooksConfig)
	}
}

func TestFilterBuiltinToolNamesAcrossAllModes(t *testing.T) {
	allExec := []string{"read", "bash", "edit", "write", "grep", "find", "ls"}
	allRO := []string{"read", "grep", "find", "ls"}

	// --tools read,write,bash intersected with read-only NEVER escalates to write/bash.
	got, err := FilterBuiltinToolNames(allRO, allRO, ToolFilter{
		ToolsExplicit: true,
		Tools:         []string{"read", "write", "bash"},
	})
	if err != nil {
		t.Fatalf("FilterBuiltinToolNames ro: %v", err)
	}
	if !slices.Equal(got, []string{"read"}) {
		t.Fatalf("ro intersection = %v, want [read]", got)
	}

	// --exclude-tools bash works in workspace-write.
	got, err = FilterBuiltinToolNames(allExec, allExec, ToolFilter{
		ExcludeTools: []string{"bash"},
	})
	if err != nil {
		t.Fatalf("FilterBuiltinToolNames exclude bash: %v", err)
	}
	if slices.Contains(got, "bash") || len(got) != 6 {
		t.Fatalf("exclude bash = %v, want 6 tools without bash", got)
	}

	// --no-builtin-tools removes all builtins.
	got, err = FilterBuiltinToolNames(allExec, allExec, ToolFilter{NoBuiltins: true})
	if err != nil || len(got) != 0 {
		t.Fatalf("no-builtin-tools = %v, %v; want empty", got, err)
	}
}

func TestDecodeStoredModeAndPolicySnapshot(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cases := []struct {
		raw      string
		wantMode SandboxMode
	}{
		{"host", SandboxDangerFullAccess},
		{"readonly", SandboxReadOnly},
		{"ro", SandboxReadOnly},
		{"sandbox", SandboxWorkspaceWrite},
		{"workspace-write", SandboxWorkspaceWrite},
		{"read-only", SandboxReadOnly},
		{"danger-full-access", SandboxDangerFullAccess},
	}
	for _, tc := range cases {
		sm, err := DecodeStoredMode(tc.raw)
		if err != nil {
			t.Fatalf("DecodeStoredMode(%q) unexpected error: %v", tc.raw, err)
		}
		if sm != tc.wantMode {
			t.Fatalf("DecodeStoredMode(%q) = %q, want %q", tc.raw, sm, tc.wantMode)
		}
	}
	for _, raw := range []string{"invalid-mode", "container", "docker"} {
		if _, err := DecodeStoredMode(raw); err == nil {
			t.Fatalf("DecodeStoredMode(%q) succeeded", raw)
		}
	}

	// WithModeSwitch only accepts canonical SandboxMode names (legacy names retired).
	base := EffectivePolicy{
		Version:       PolicySnapshotVersion,
		SandboxMode:   SandboxWorkspaceWrite,
		AgentsEnabled: true,
	}
	for _, retired := range []string{"host", "readonly", "ro", "sandbox", "container"} {
		if _, err := base.WithModeSwitch(retired); err == nil {
			t.Fatalf("WithModeSwitch(%q) should reject retired legacy alias", retired)
		}
	}
	switched, err := base.WithModeSwitch("read-only")
	if err != nil {
		t.Fatalf("WithModeSwitch(read-only): %v", err)
	}
	if switched.SandboxMode != SandboxReadOnly || !switched.AgentsEnabled {
		t.Fatalf("WithModeSwitch(read-only) = %+v, want read-only preserving agentsEnabled", switched)
	}

	raw, err := base.MarshalSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	snap, err := UnmarshalSnapshot(raw)
	if err != nil || snap.StoredModeString() != string(SandboxWorkspaceWrite) || !snap.AgentsEnabled {
		t.Fatalf("UnmarshalSnapshot(%s) = %+v, %v", raw, snap, err)
	}
}

func TestRejectsRetiredPolicyInputs(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, raw := range []string{
		`{"version":1,"legacyExecMode":"container","agentsEnabled":true}`,
		`{"version":2,"sandboxMode":"read-only","legacyExecMode":"container"}`,
		`{"version":2,"sandboxMode":"container"}`,
		`{"version":2,"sandboxMode":"docker"}`,
		`{"version":2,"sandboxMode":"danger-full-access","sandboxBackend":"os"}`,
		`{"version":2,"sandboxMode":"danger-full-access","sandboxBackend":"docker"}`,
		`{"version":2,"sandboxMode":"danger-full-access","sandboxImage":null}`,
	} {
		if _, err := UnmarshalSnapshot(raw); err == nil {
			t.Fatalf("UnmarshalSnapshot(%s) accepted a retired policy", raw)
		}
	}

	home := t.TempDir()
	cwd := t.TempDir()
	userSettings := filepath.Join(home, "settings.json")
	projectSettings := filepath.Join(cwd, ".dura", "settings.json")
	if err := resources.SetTrust(cwd, home, true); err != nil {
		t.Fatal(err)
	}
	input := ResolveInput{HomeDir: home, CWD: cwd, Source: "cli", FlagSandboxMode: "danger-full-access"}
	for key, value := range map[string]any{
		"execMode":       "readonly",
		"sandboxBackend": "docker",
		"sandboxImage":   "",
		"sandboxMode":    "container",
	} {
		writeJSONFile(t, userSettings, map[string]any{key: value})
		if _, err := Resolve(input); err == nil {
			t.Errorf("Resolve accepted retired user setting %s=%v", key, value)
		}
		writeJSONFile(t, userSettings, map[string]any{"sandboxMode": "danger-full-access"})
		writeJSONFile(t, projectSettings, map[string]any{key: value})
		if _, err := Resolve(input); err == nil {
			t.Errorf("Resolve accepted retired project setting %s=%v", key, value)
		}
		writeJSONFile(t, projectSettings, map[string]any{})
	}
}

func TestParseModePatchAndWithPolicyPatch(t *testing.T) {
	// Empty args -> empty patch.
	empty, err := ParseModePatch("   ")
	if err != nil {
		t.Fatalf("ParseModePatch empty: %v", err)
	}
	if !empty.IsEmpty() {
		t.Fatalf("expected empty patch, got %+v", empty)
	}

	base := EffectivePolicy{
		Version:       PolicySnapshotVersion,
		SandboxMode:   SandboxWorkspaceWrite,
		NetworkAccess: false,
		AgentsEnabled: true,
	}

	// Combine the interactive dimensions in various syntaxes.
	patch, err := ParseModePatch("read-only net=on agents=off")
	if err != nil {
		t.Fatalf("ParseModePatch: %v", err)
	}
	got, err := base.WithPolicyPatch(patch)
	if err != nil {
		t.Fatalf("WithPolicyPatch: %v", err)
	}
	if got.SandboxMode != SandboxReadOnly || !got.NetworkAccess || got.AgentsEnabled {
		t.Fatalf("got %+v, want read-only/net=true/agents=false", got)
	}
	if summary := got.FormatSummary(); summary != "mode=read-only net=on agents=off" {
		t.Fatalf("FormatSummary = %q", summary)
	}

	// Alternate key=value syntax.
	patch2, err := ParseModePatch("sandbox=danger-full-access network=false agents=true")
	if err != nil {
		t.Fatalf("ParseModePatch alt: %v", err)
	}
	got2, err := got.WithPolicyPatch(patch2)
	if err != nil {
		t.Fatalf("WithPolicyPatch alt: %v", err)
	}
	if got2.SandboxMode != SandboxDangerFullAccess || got2.NetworkAccess || !got2.AgentsEnabled {
		t.Fatalf("got2 %+v, want danger-full-access/net=false/agents=true", got2)
	}

	// Partial patch preserves untouched dimensions.
	patch3, err := ParseModePatch("mode=workspace-write net=true")
	if err != nil {
		t.Fatalf("ParseModePatch partial: %v", err)
	}
	got3, err := got2.WithPolicyPatch(patch3)
	if err != nil {
		t.Fatalf("WithPolicyPatch partial: %v", err)
	}
	if got3.SandboxMode != SandboxWorkspaceWrite || !got3.NetworkAccess || !got3.AgentsEnabled {
		t.Fatalf("got3 %+v, want workspace-write/net=true/agents=true", got3)
	}

	// Reject retired legacy names and invalid tokens.
	invalidCases := []string{
		"host",
		"readonly",
		"ro",
		"sandbox",
		"container",
		"mode=host",
		"sandbox=readonly",
		"sandbox=container",
		"backend=",
		"backend=os",
		"backend=docker",
		"docker",
		"net=maybe",
		"network=1",
		"agents=yes",
		"unknown=val",
		"bogus-token",
	}
	for _, raw := range invalidCases {
		if _, err := ParseModePatch(raw); err == nil {
			t.Fatalf("ParseModePatch(%q) expected error, got nil", raw)
		}
	}
}
