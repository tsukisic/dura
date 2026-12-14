package policy

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseApprovalMode(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want ApprovalMode
	}{
		{"auto", ApprovalAuto},
		{" AUTO ", ApprovalAuto},
		{"external", ApprovalExternal},
		{"External", ApprovalExternal},
		{"ask", ApprovalAsk},
		{"ASK", ApprovalAsk},
	} {
		got, err := ParseApprovalMode(tc.raw)
		if err != nil || got != tc.want {
			t.Fatalf("ParseApprovalMode(%q) = (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
		}
	}
	for _, bad := range []string{"", "prompt", "always", "never", "on-request"} {
		if _, err := ParseApprovalMode(bad); err == nil {
			t.Fatalf("ParseApprovalMode(%q) expected error, got nil", bad)
		}
	}
}

func TestRequiresApprovalTruthTable(t *testing.T) {
	type toolCase struct {
		name         string
		toolName     string
		isMCP        bool
		isReadOnlyMC bool
		wantAuto     bool
		wantExtRO    bool
		wantExtWW    bool
		wantExtDFA   bool
		wantAsk      bool
	}

	cases := []toolCase{
		// 1. Built-in read-only tools (all 9)
		{"builtin_read", "read", false, false, false, false, false, false, false},
		{"builtin_grep", "grep", false, false, false, false, false, false, false},
		{"builtin_find", "find", false, false, false, false, false, false, false},
		{"builtin_ls", "ls", false, false, false, false, false, false, false},
		{"builtin_update_plan", "update_plan", false, false, false, false, false, false, false},
		{"builtin_ask_user", "ask_user", false, false, false, false, false, false, false},
		{"builtin_mcp_tool_search", "mcp_tool_search", false, false, false, false, false, false, false},
		{"builtin_wait_subagents", "wait_subagents", false, false, false, false, false, false, false},
		{"builtin_inspect_subagent", "inspect_subagent", false, false, false, false, false, false, false},

		// 2. Trusted read-only MCP
		{"mcp_trusted_ro", "github__get_issue", true, true, false, false, false, false, false},

		// 3. Subagent write/control tools
		{"subagent_spawn", "spawn_subagent", false, false, false, false, false, false, true},
		{"subagent_send", "send_subagent", false, false, false, false, false, false, true},
		{"subagent_cancel", "cancel_subagent", false, false, false, false, false, false, true},

		// 4. Workspace write tools
		{"workspace_write", "write", false, false, false, false, false, true, true},
		{"workspace_edit", "edit", false, false, false, false, false, true, true},

		// 5. Shell execution
		{"shell_bash", "bash", false, false, false, false, false, true, true},

		// 6. Non-read-only or untrusted MCP (including spoofing builtin names)
		{"mcp_mutating", "github__create_issue", true, false, false, true, true, true, true},
		{"mcp_spoof_read", "read", true, false, false, true, true, true, true},
		{"mcp_spoof_write", "write", true, false, false, true, true, true, true},
		{"unknown_custom_tool", "custom_side_effect", false, false, false, true, true, true, true},
	}

	sandboxes := []SandboxMode{SandboxReadOnly, SandboxWorkspaceWrite, SandboxDangerFullAccess}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, sb := range sandboxes {
				if got := RequiresApproval(ApprovalAuto, sb, tc.toolName, tc.isMCP, tc.isReadOnlyMC); got != tc.wantAuto {
					t.Errorf("auto/%s: got %v, want %v", sb, got, tc.wantAuto)
				}
				if got := RequiresApproval(ApprovalAsk, sb, tc.toolName, tc.isMCP, tc.isReadOnlyMC); got != tc.wantAsk {
					t.Errorf("ask/%s: got %v, want %v", sb, got, tc.wantAsk)
				}
			}
			if got := RequiresApproval(ApprovalExternal, SandboxReadOnly, tc.toolName, tc.isMCP, tc.isReadOnlyMC); got != tc.wantExtRO {
				t.Errorf("external/read-only: got %v, want %v", got, tc.wantExtRO)
			}
			if got := RequiresApproval(ApprovalExternal, SandboxWorkspaceWrite, tc.toolName, tc.isMCP, tc.isReadOnlyMC); got != tc.wantExtWW {
				t.Errorf("external/workspace-write: got %v, want %v", got, tc.wantExtWW)
			}
			if got := RequiresApproval(ApprovalExternal, SandboxDangerFullAccess, tc.toolName, tc.isMCP, tc.isReadOnlyMC); got != tc.wantExtDFA {
				t.Errorf("external/danger-full-access: got %v, want %v", got, tc.wantExtDFA)
			}
			// Unknown/malformed approval modes must fail closed on every non-read-only tool.
			if got := RequiresApproval(ApprovalMode("bogus"), SandboxWorkspaceWrite, tc.toolName, tc.isMCP, tc.isReadOnlyMC); got != tc.wantAsk {
				t.Errorf("unknown-mode/workspace-write: got %v, want %v", got, tc.wantAsk)
			}
		})
	}
}

func TestResolveApprovalModePrecedenceAndNarrowing(t *testing.T) {
	home := t.TempDir()
	cwd := t.TempDir()
	t.Setenv("HOME", home)
	trusted := true

	// 1. DefaultApprovalMode = external when unset in settings.json.
	res, err := Resolve(ResolveInput{
		HomeDir:             home,
		CWD:                 cwd,
		Source:              "acp",
		ProjectTrusted:      &trusted,
		DefaultApprovalMode: ApprovalExternal,
	})
	if err != nil || res.ApprovalMode != ApprovalExternal {
		t.Fatalf("default external: got (%q, %v)", res.ApprovalMode, err)
	}

	// 2. NonInteractive & queue always default to auto even if DefaultApprovalMode is external.
	resNI, err := Resolve(ResolveInput{
		HomeDir:             home,
		CWD:                 cwd,
		Source:              "cli",
		DefaultApprovalMode: ApprovalExternal,
		NonInteractive:      true,
	})
	if err != nil || resNI.ApprovalMode != ApprovalAuto {
		t.Fatalf("non-interactive default: got (%q, %v)", resNI.ApprovalMode, err)
	}
	resQ, err := Resolve(ResolveInput{
		HomeDir:             home,
		CWD:                 cwd,
		Source:              "queue",
		DefaultApprovalMode: ApprovalExternal,
	})
	if err != nil || resQ.ApprovalMode != ApprovalAuto {
		t.Fatalf("queue default: got (%q, %v)", resQ.ApprovalMode, err)
	}

	// 3. User settings.json "approvalMode": "auto" overrides DefaultApprovalMode=external.
	if err := os.WriteFile(filepath.Join(home, "settings.json"), []byte(`{"approvalMode":"auto"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	resUserAuto, err := Resolve(ResolveInput{
		HomeDir:             home,
		CWD:                 cwd,
		Source:              "acp",
		ProjectTrusted:      &trusted,
		DefaultApprovalMode: ApprovalExternal,
	})
	if err != nil || resUserAuto.ApprovalMode != ApprovalAuto {
		t.Fatalf("user settings auto override: got (%q, %v)", resUserAuto.ApprovalMode, err)
	}

	// 4. Trusted project can narrow auto -> ask, but cannot relax ask -> auto.
	projDir := filepath.Join(cwd, ".dura")
	if err := os.MkdirAll(projDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "settings.json"), []byte(`{"approvalMode":"ask"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	resNarrowed, err := Resolve(ResolveInput{
		HomeDir:             home,
		CWD:                 cwd,
		Source:              "cli",
		ProjectTrusted:      &trusted,
		DefaultApprovalMode: ApprovalExternal,
	})
	if err != nil || resNarrowed.ApprovalMode != ApprovalAsk {
		t.Fatalf("project narrowing auto->ask: got (%q, %v)", resNarrowed.ApprovalMode, err)
	}

	if err := os.WriteFile(filepath.Join(home, "settings.json"), []byte(`{"approvalMode":"ask"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "settings.json"), []byte(`{"approvalMode":"auto"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	resNoRelax, err := Resolve(ResolveInput{
		HomeDir:             home,
		CWD:                 cwd,
		Source:              "cli",
		ProjectTrusted:      &trusted,
		DefaultApprovalMode: ApprovalExternal,
	})
	if err != nil || resNoRelax.ApprovalMode != ApprovalAsk {
		t.Fatalf("project must not relax ask->auto: got (%q, %v)", resNoRelax.ApprovalMode, err)
	}

	// 5. Explicit FlagApprovalMode overrides both user and project settings, even in NonInteractive mode.
	resFlag, err := Resolve(ResolveInput{
		HomeDir:          home,
		CWD:              cwd,
		Source:           "cli",
		ProjectTrusted:   &trusted,
		FlagApprovalMode: "external",
		NonInteractive:   true,
	})
	if err != nil || resFlag.ApprovalMode != ApprovalExternal {
		t.Fatalf("explicit flag in non-interactive: got (%q, %v)", resFlag.ApprovalMode, err)
	}

	// 6. Invalid approvalMode in user settings or DefaultApprovalMode returns an error.
	if _, err := Resolve(ResolveInput{
		HomeDir:             home,
		CWD:                 cwd,
		Source:              "cli",
		DefaultApprovalMode: ApprovalMode("bogus"),
	}); err == nil {
		t.Fatal("expected error for invalid DefaultApprovalMode")
	}
	if err := os.WriteFile(filepath.Join(home, "settings.json"), []byte(`{"approvalMode":"bogus"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Resolve(ResolveInput{HomeDir: home, CWD: cwd, Source: "cli"}); err == nil {
		t.Fatal("expected error for invalid user settings approvalMode")
	}
}

func TestParseModePatchApproval(t *testing.T) {
	patch, err := ParseModePatch("danger-full-access approval=ask")
	if err != nil {
		t.Fatalf("ParseModePatch: %v", err)
	}
	if patch.SandboxMode == nil || *patch.SandboxMode != SandboxDangerFullAccess {
		t.Fatalf("SandboxMode = %v, want danger-full-access", patch.SandboxMode)
	}
	if patch.ApprovalMode == nil || *patch.ApprovalMode != ApprovalAsk {
		t.Fatalf("ApprovalMode = %v, want ask", patch.ApprovalMode)
	}
	if !patch.HasExecutionChanges() {
		t.Fatal("expected HasExecutionChanges = true")
	}

	onlyApproval, err := ParseModePatch("approval=external")
	if err != nil {
		t.Fatalf("ParseModePatch approval only: %v", err)
	}
	if onlyApproval.IsEmpty() || onlyApproval.HasExecutionChanges() {
		t.Fatalf("approval-only patch flags wrong: isEmpty=%v hasExec=%v", onlyApproval.IsEmpty(), onlyApproval.HasExecutionChanges())
	}
	if onlyApproval.ApprovalMode == nil || *onlyApproval.ApprovalMode != ApprovalExternal {
		t.Fatalf("ApprovalMode = %v, want external", onlyApproval.ApprovalMode)
	}

	if _, err := ParseModePatch("approval=invalid"); err == nil {
		t.Fatal("expected error for approval=invalid")
	}
}
