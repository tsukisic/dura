package toolruntime

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/internal/policy"
)

type fakeApprovalPrompter struct {
	lastReq  ApprovalRequest
	calls    int
	decision ApprovalDecision
}

func (f *fakeApprovalPrompter) RequestApproval(_ context.Context, req ApprovalRequest) (ApprovalDecision, error) {
	f.calls++
	f.lastReq = req
	return f.decision, nil
}

func osToolNames(tools []agent.Tool) []string {
	out := make([]string, 0, len(tools))
	for _, t := range tools {
		if t != nil {
			out = append(out, t.Spec().Name)
		}
	}
	return out
}

func TestBuild_OpenSandboxGatingAndFilterSplit(t *testing.T) {
	cwd := t.TempDir()
	conn := policy.OpenSandboxConnection{
		Domain:         "127.0.0.1:8080",
		Protocol:       "http",
		Image:          "ubuntu:24.04",
		TimeoutSeconds: 120,
	}
	hash := conn.ConfigHash()

	basePolicy := policy.EffectivePolicy{
		Version:     policy.PolicySnapshotVersion,
		SandboxMode: policy.SandboxDangerFullAccess,
		OpenSandbox: &policy.OpenSandboxPolicy{Enabled: true, ConfigHash: hash},
	}

	t.Run("included_in_external_mode_and_excluded_from_AllowedBuiltins", func(t *testing.T) {
		cand, err := Build(context.Background(), BuildRequest{
			CWD:          cwd,
			Policy:       basePolicy,
			ApprovalMode: policy.ApprovalExternal,
			OpenSandbox:  &conn,
		})
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		defer cand.Cleanup()

		names := osToolNames(cand.Tools)
		if !slices.Contains(names, policy.OpenSandboxToolName) {
			t.Fatalf("expected %s in tools, got %v", policy.OpenSandboxToolName, names)
		}
		if slices.Contains(cand.AllowedBuiltins, policy.OpenSandboxToolName) {
			t.Fatalf("AllowedBuiltins must stay codingtools-only, got %v", cand.AllowedBuiltins)
		}
	})

	t.Run("explicit_tools_sandbox_exec_only_does_not_fail_codingtools", func(t *testing.T) {
		pol := basePolicy
		pol.ToolFilter = policy.ToolFilter{ToolsExplicit: true, Tools: []string{policy.OpenSandboxToolName}}
		cand, err := Build(context.Background(), BuildRequest{
			CWD:          cwd,
			Policy:       pol,
			ApprovalMode: policy.ApprovalAsk,
			OpenSandbox:  &conn,
		})
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		defer cand.Cleanup()

		names := osToolNames(cand.Tools)
		if !slices.Equal(names, []string{policy.OpenSandboxToolName}) {
			t.Fatalf("tools = %v, want [%s]", names, policy.OpenSandboxToolName)
		}
		if len(cand.AllowedBuiltins) != 0 {
			t.Fatalf("AllowedBuiltins = %v, want empty", cand.AllowedBuiltins)
		}
	})

	blockedCases := []struct {
		name     string
		pol      policy.EffectivePolicy
		approval policy.ApprovalMode
		conn     *policy.OpenSandboxConnection
	}{
		{"approval_auto", basePolicy, policy.ApprovalAuto, &conn},
		{"read_only_mode", func() policy.EffectivePolicy {
			p := basePolicy
			p.SandboxMode = policy.SandboxReadOnly
			return p
		}(), policy.ApprovalExternal, &conn},
		{"no_tools", func() policy.EffectivePolicy {
			p := basePolicy
			p.ToolFilter.NoTools = true
			return p
		}(), policy.ApprovalExternal, &conn},
		{"no_builtins", func() policy.EffectivePolicy {
			p := basePolicy
			p.ToolFilter.NoBuiltins = true
			return p
		}(), policy.ApprovalExternal, &conn},
		{"exclude_tool", func() policy.EffectivePolicy {
			p := basePolicy
			p.ToolFilter.ExcludeTools = []string{policy.OpenSandboxToolName}
			return p
		}(), policy.ApprovalExternal, &conn},
		{"config_hash_mismatch", func() policy.EffectivePolicy {
			p := basePolicy
			p.OpenSandbox = &policy.OpenSandboxPolicy{Enabled: true, ConfigHash: "deadbeef"}
			return p
		}(), policy.ApprovalExternal, &conn},
		{"nil_connection", basePolicy, policy.ApprovalExternal, nil},
	}

	for _, tc := range blockedCases {
		t.Run(tc.name, func(t *testing.T) {
			cand, err := Build(context.Background(), BuildRequest{
				CWD:          cwd,
				Policy:       tc.pol,
				ApprovalMode: tc.approval,
				OpenSandbox:  tc.conn,
			})
			if err != nil {
				t.Fatalf("Build(%s): %v", tc.name, err)
			}
			defer cand.Cleanup()
			if slices.Contains(osToolNames(cand.Tools), policy.OpenSandboxToolName) {
				t.Fatalf("%s unexpectedly registered %s", tc.name, policy.OpenSandboxToolName)
			}
		})
	}
}

func TestApprovalMiddleware_OpenSandboxSingleShotSummaryAndAutoDeny(t *testing.T) {
	state, err := NewApprovalState(policy.ApprovalExternal)
	if err != nil {
		t.Fatalf("NewApprovalState: %v", err)
	}
	prompter := &fakeApprovalPrompter{decision: ApprovalAllowOnce}
	mw := NewApprovalMiddleware(ApprovalMiddlewareConfig{
		State:       state,
		Prompter:    prompter,
		SandboxMode: func() policy.SandboxMode { return policy.SandboxWorkspaceWrite },
	})

	args := json.RawMessage(`{"command":"go test ./...","upload_files":["main.go","go.mod"]}`)
	res, err := mw.PreToolUse(context.Background(), durablesession.PreToolUseEvent{
		ToolName:  policy.OpenSandboxToolName,
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("PreToolUse(external): %v", err)
	}
	if res.Decision != durablesession.PreToolAllow {
		t.Fatalf("Decision = %q, want allow", res.Decision)
	}
	if prompter.calls != 1 {
		t.Fatalf("prompter.calls = %d, want 1", prompter.calls)
	}
	if !prompter.lastReq.DisallowRemember {
		t.Fatal("expected DisallowRemember=true for sandbox_exec")
	}
	for _, want := range []string{"main.go", "go.mod", "go test ./..."} {
		if !strings.Contains(prompter.lastReq.Summary, want) {
			t.Errorf("approval summary %q missing %q", prompter.lastReq.Summary, want)
		}
	}

	// Long upload lists (>120 chars) must never truncate away the command itself.
	longArgs := json.RawMessage(`{"command":"pytest -q tests/smoke_test.py","upload_files":["very/long/nested/directory/path/one/alpha_module.py","very/long/nested/directory/path/two/beta_module.py","very/long/nested/directory/path/three/gamma_module.py"]}`)
	resLong, err := mw.PreToolUse(context.Background(), durablesession.PreToolUseEvent{
		ToolName:  policy.OpenSandboxToolName,
		Arguments: longArgs,
	})
	if err != nil {
		t.Fatalf("PreToolUse(long uploads): %v", err)
	}
	if resLong.Decision != durablesession.PreToolAllow {
		t.Fatalf("Decision(long uploads) = %q, want allow", resLong.Decision)
	}
	if !strings.Contains(prompter.lastReq.Summary, "pytest -q tests/smoke_test.py") {
		t.Errorf("long upload summary %q truncated command", prompter.lastReq.Summary)
	}
	if !strings.Contains(prompter.lastReq.Summary, "upload(3)") {
		t.Errorf("long upload summary %q missing upload count", prompter.lastReq.Summary)
	}

	// Switching mid-session to ApprovalAuto must still fail-closed for sandbox_exec.
	if err := state.SetMode(policy.ApprovalAuto); err != nil {
		t.Fatalf("SetMode(auto): %v", err)
	}
	resAuto, err := mw.PreToolUse(context.Background(), durablesession.PreToolUseEvent{
		ToolName:  policy.OpenSandboxToolName,
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("PreToolUse(auto): %v", err)
	}
	if resAuto.Decision != durablesession.PreToolDeny {
		t.Fatalf("Decision in auto mode = %q, want deny", resAuto.Decision)
	}
}
