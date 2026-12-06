package policy

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/tsukisic/gopi/resources"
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
	writeJSONFile(t, filepath.Join(work, ".gopi", "settings.json"), map[string]any{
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
	writeJSONFile(t, filepath.Join(work, ".gopi", "settings.json"), map[string]any{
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
	if def.Policy.SandboxMode != SandboxWorkspaceWrite || def.Policy.SandboxBackend != BackendOS || def.Policy.NetworkAccess || !def.Policy.AgentsEnabled || def.Policy.IsLegacy() {
		t.Fatalf("unexpected new defaults: %+v", def.Policy)
	}

	// Legacy --exec-mode host preserves legacy semantics (agents.enabled=false by default).
	leg, err := Resolve(ResolveInput{HomeDir: home, CWD: work, Source: "cli", FlagExecMode: "host"})
	if err != nil {
		t.Fatalf("Resolve legacy host: %v", err)
	}
	if !leg.Policy.IsLegacy() || leg.Policy.LegacyExecMode != "host" || leg.Policy.SandboxMode != SandboxDangerFullAccess || leg.Policy.AgentsEnabled {
		t.Fatalf("unexpected legacy host policy: %+v", leg.Policy)
	}

	// Queue source ignores user interactive networkAccess=true and disables trusted project hooks/MCP!
	writeJSONFile(t, filepath.Join(home, "settings.json"), map[string]any{
		"sandboxMode":   "danger-full-access",
		"networkAccess": true,
		"agents":        map[string]any{"enabled": true},
	})
	writeJSONFile(t, filepath.Join(work, ".gopi", "settings.json"), map[string]any{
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
