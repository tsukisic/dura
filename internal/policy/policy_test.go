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
	if def.Policy.SandboxMode != SandboxWorkspaceWrite || def.Policy.SandboxBackend != BackendOS || def.Policy.NetworkAccess || !def.Policy.AgentsEnabled {
		t.Fatalf("unexpected new defaults: %+v", def.Policy)
	}

	// Explicit danger-full-access preserves agents.enabled=true by default.
	dfa, err := Resolve(ResolveInput{HomeDir: home, CWD: work, Source: "cli", FlagSandboxMode: "danger-full-access"})
	if err != nil {
		t.Fatalf("Resolve danger-full-access: %v", err)
	}
	if dfa.Policy.SandboxMode != SandboxDangerFullAccess || dfa.Policy.SandboxBackend != BackendOS || !dfa.Policy.AgentsEnabled {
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

func TestDecodeStoredModeAndLegacySnapshotCompatibility(t *testing.T) {
	cases := []struct {
		raw         string
		wantMode    SandboxMode
		wantBackend SandboxBackend
	}{
		{"host", SandboxDangerFullAccess, BackendOS},
		{"readonly", SandboxReadOnly, BackendOS},
		{"ro", SandboxReadOnly, BackendOS},
		{"sandbox", SandboxWorkspaceWrite, BackendOS},
		{"container", SandboxWorkspaceWrite, BackendDocker},
		{"workspace-write", SandboxWorkspaceWrite, ""},
		{"read-only", SandboxReadOnly, ""},
		{"danger-full-access", SandboxDangerFullAccess, ""},
	}
	for _, tc := range cases {
		sm, sb, err := DecodeStoredMode(tc.raw)
		if err != nil {
			t.Fatalf("DecodeStoredMode(%q) unexpected error: %v", tc.raw, err)
		}
		if sm != tc.wantMode || sb != tc.wantBackend {
			t.Fatalf("DecodeStoredMode(%q) = (%q, %q), want (%q, %q)", tc.raw, sm, sb, tc.wantMode, tc.wantBackend)
		}
	}
	if _, _, err := DecodeStoredMode("invalid-mode"); err == nil {
		t.Fatal("expected invalid stored mode to fail")
	}

	// WithModeSwitch only accepts canonical SandboxMode names (legacy names retired).
	base := EffectivePolicy{
		Version:        PolicySnapshotVersion,
		SandboxMode:    SandboxWorkspaceWrite,
		SandboxBackend: BackendDocker,
		AgentsEnabled:  true,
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
	if switched.SandboxMode != SandboxReadOnly || switched.SandboxBackend != BackendDocker || !switched.AgentsEnabled {
		t.Fatalf("WithModeSwitch(read-only) = %+v, want read-only preserving docker & agentsEnabled", switched)
	}

	// UnmarshalSnapshot decodes old persisted snapshots containing legacyExecMode into orthogonal fields.
	snap, err := UnmarshalSnapshot(`{"version":1,"legacyExecMode":"container","agentsEnabled":true}`)
	if err != nil {
		t.Fatalf("UnmarshalSnapshot legacy container: %v", err)
	}
	if snap.SandboxMode != SandboxWorkspaceWrite || snap.SandboxBackend != BackendDocker || !snap.AgentsEnabled {
		t.Fatalf("UnmarshalSnapshot legacy container = %+v", snap)
	}
	if snap.StoredModeString() != string(SandboxWorkspaceWrite) {
		t.Fatalf("StoredModeString() = %q, want workspace-write", snap.StoredModeString())
	}
}

func TestResolveRejectsRetiredExecModeAndHonorsDockerBackendWithoutSandboxMode(t *testing.T) {
	home := t.TempDir()
	cwd := t.TempDir()

	// 1. User settings with sandboxBackend="docker" and omitted sandboxMode must honor docker.
	writeJSONFile(t, filepath.Join(home, "settings.json"), map[string]any{
		"sandboxBackend": "docker",
	})
	res, err := Resolve(ResolveInput{HomeDir: home, CWD: cwd, Source: "cli"})
	if err != nil {
		t.Fatalf("Resolve(docker backend without sandboxMode): %v", err)
	}
	if res.Policy.SandboxMode != SandboxWorkspaceWrite || res.Policy.SandboxBackend != BackendDocker {
		t.Fatalf("got %+v, want workspace-write + docker", res.Policy)
	}

	// 2. User settings with retired execMode="readonly" must fail closed instead of widening.
	writeJSONFile(t, filepath.Join(home, "settings.json"), map[string]any{
		"execMode": "readonly",
	})
	if _, err := Resolve(ResolveInput{HomeDir: home, CWD: cwd, Source: "cli"}); err == nil {
		t.Fatal("expected error for retired user settings execMode, got nil")
	}

	// 3. Trusted project settings with retired execMode="readonly" must also fail closed instead of silently widening.
	writeJSONFile(t, filepath.Join(home, "settings.json"), map[string]any{
		"sandboxMode": "danger-full-access",
	})
	writeJSONFile(t, filepath.Join(cwd, ".dura", "settings.json"), map[string]any{
		"execMode": "readonly",
	})
	if err := resources.SetTrust(cwd, home, true); err != nil {
		t.Fatal(err)
	}
	if _, err := Resolve(ResolveInput{HomeDir: home, CWD: cwd, Source: "cli"}); err == nil {
		t.Fatal("expected error for retired project settings execMode, got nil")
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
		Version:        PolicySnapshotVersion,
		SandboxMode:    SandboxWorkspaceWrite,
		SandboxBackend: BackendOS,
		NetworkAccess:  false,
		AgentsEnabled:  true,
	}

	// Combine all 4 dimensions in various syntaxes.
	patch, err := ParseModePatch("read-only backend=docker net=on agents=off")
	if err != nil {
		t.Fatalf("ParseModePatch 4D: %v", err)
	}
	got, err := base.WithPolicyPatch(patch)
	if err != nil {
		t.Fatalf("WithPolicyPatch 4D: %v", err)
	}
	if got.SandboxMode != SandboxReadOnly || got.SandboxBackend != BackendDocker || !got.NetworkAccess || got.AgentsEnabled {
		t.Fatalf("got %+v, want read-only/docker/net=true/agents=false", got)
	}
	if summary := got.FormatSummary(); summary != "mode=read-only backend=docker net=on agents=off" {
		t.Fatalf("FormatSummary = %q", summary)
	}

	// Alternate key=value and bare backend syntaxes.
	patch2, err := ParseModePatch("sandbox=danger-full-access os network=false agents=true")
	if err != nil {
		t.Fatalf("ParseModePatch alt: %v", err)
	}
	got2, err := got.WithPolicyPatch(patch2)
	if err != nil {
		t.Fatalf("WithPolicyPatch alt: %v", err)
	}
	if got2.SandboxMode != SandboxDangerFullAccess || got2.SandboxBackend != BackendOS || got2.NetworkAccess || !got2.AgentsEnabled {
		t.Fatalf("got2 %+v, want danger-full-access/os/net=false/agents=true", got2)
	}

	// Partial patch preserves untouched dimensions.
	patch3, err := ParseModePatch("mode=workspace-write docker net=true")
	if err != nil {
		t.Fatalf("ParseModePatch partial: %v", err)
	}
	got3, err := got2.WithPolicyPatch(patch3)
	if err != nil {
		t.Fatalf("WithPolicyPatch partial: %v", err)
	}
	if got3.SandboxMode != SandboxWorkspaceWrite || got3.SandboxBackend != BackendDocker || !got3.NetworkAccess || !got3.AgentsEnabled {
		t.Fatalf("got3 %+v, want workspace-write/docker/net=true/agents=true", got3)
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
		"backend=vm",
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
