package toolruntime

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/resources"
)

type stubPromptTool struct {
	name string
	desc string
}

func (s stubPromptTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{Name: s.name, Description: s.desc}
}

func (s stubPromptTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return nil, nil
}

func TestRuntimePromptReflectsToolsAndPolicy(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cwd := t.TempDir()
	tools, err := codingtools.New(cwd, nil)
	if err != nil {
		t.Fatal(err)
	}
	tools = append(tools, stubPromptTool{name: "spawn_subagent", desc: "Spawn a subagent"})
	cand := &Candidate{CWD: cwd, Tools: tools, Policy: policy.EffectivePolicy{
		SandboxMode: policy.SandboxWorkspaceWrite, NetworkAccess: true,
	}}
	res := &resources.Resources{
		Context: []resources.ContextFile{{Path: "AGENTS.md", Content: "<local>"}},
		Skills:  []resources.Skill{{Name: "sample", Path: "/skill/SKILL.md"}, {Name: "hidden", DisableModelInvocation: true}},
	}
	prompt := AssembleSystemPrompt(res, cand, policy.ApprovalExternal, nil)
	index := 0
	for _, section := range []string{"<runtime>", "<tools>", "<rules>", "<project_context>", "<available_skills>"} {
		next := strings.Index(prompt[index:], section)
		if next < 0 {
			t.Fatalf("missing or misplaced section %q:\n%s", section, prompt)
		}
		index += next + len(section)
	}
	for _, want := range []string{"<sandbox>workspace-write</sandbox>", "<network>true</network>", "<approval>external</approval>",
		"<cwd>" + cwd + "</cwd>", "- edit:", "- read:", "- bash:", "shell redirection", "sed -i", "python -c",
		"Use read to view images", "Batch code searches", "wait_subagents or cancel_subagent", "<local>", "Load matching skills with read"} {
		if !strings.Contains(prompt, want) {
			t.Errorf("missing %q in prompt:\n%s", want, prompt)
		}
	}
	if strings.Contains(prompt, "hidden") || len(strings.Split(prompt, "</rules>")[0]) > 2600 {
		t.Fatalf("unexpected core prompt:\n%s", prompt)
	}
	updated := UpdatePromptApproval(prompt, policy.ApprovalAsk)
	if !strings.Contains(updated, "<approval>ask</approval>") || strings.Contains(updated, "<approval>external</approval>") {
		t.Fatalf("approval update = %s", updated)
	}

	cand.Policy.SandboxMode = policy.SandboxReadOnly
	cand.ReadOnlySandboxUnavailable = true
	cand.Tools = tools[:1]
	prompt = AssembleSystemPrompt(nil, cand, policy.ApprovalAuto, nil)
	for _, want := range []string{"<sandbox>read-only</sandbox>", "<network>false</network>", "filesystem is read-only", "Only read is available"} {
		if !strings.Contains(prompt, want) {
			t.Errorf("missing %q in read-only prompt:\n%s", want, prompt)
		}
	}
	if strings.Contains(prompt, "- bash:") || strings.Contains(prompt, "- edit:") || strings.Contains(prompt, "Batch code searches") || strings.Contains(prompt, "shell redirection") {
		t.Fatalf("prompt advertised unavailable tools:\n%s", prompt)
	}
}

func TestAssembleSystemPromptRespectsResourcesSystemOverride(t *testing.T) {
	tools, err := codingtools.New(t.TempDir(), []string{"read"})
	if err != nil {
		t.Fatal(err)
	}

	// Without SYSTEM.md override, uses DefaultHarnessPrompt + context.
	res := &resources.Resources{
		CWD: "/work",
		Context: []resources.ContextFile{
			{Path: "/home/.dura/AGENTS.md", Content: "GLOBAL_RULE_MARKER"},
		},
	}
	got := AssembleSystemPrompt(res, &Candidate{CWD: res.CWD, Tools: tools}, policy.ApprovalAuto, nil)
	if !strings.Contains(got, "running inside Dura") || !strings.Contains(got, "GLOBAL_RULE_MARKER") {
		t.Fatalf("expected harness prompt + AGENTS.md, got:\n%s", got)
	}

	// With explicit SYSTEM.md, keeps user SYSTEM.md as base.
	resOverride := &resources.Resources{
		CWD:    "/work",
		System: "CUSTOM_SYSTEM_MD",
	}
	gotOverride := AssembleSystemPrompt(resOverride, &Candidate{CWD: resOverride.CWD, Tools: tools}, policy.ApprovalAuto, nil)
	if !strings.Contains(gotOverride, "CUSTOM_SYSTEM_MD") || strings.Contains(gotOverride, "running inside Dura") {
		t.Fatalf("expected SYSTEM.md override to replace default harness base, got:\n%s", gotOverride)
	}

	// With nil resources, still returns DefaultHarnessPrompt.
	gotNil := AssembleSystemPrompt(nil, &Candidate{Tools: tools}, policy.ApprovalAuto, nil)
	if !strings.Contains(gotNil, "running inside Dura") {
		t.Fatalf("expected fallback to DefaultHarnessPrompt, got:\n%s", gotNil)
	}
}

type stubDeferredPromptMCPTool struct {
	server string
	remote string
	desc   string
	schema json.RawMessage
}

func (s stubDeferredPromptMCPTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        s.server + "__" + s.remote,
		Description: s.desc,
		Parameters:  s.schema,
	}
}

func (s stubDeferredPromptMCPTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	return nil, nil
}
func (s stubDeferredPromptMCPTool) IsReadOnly() bool   { return true }
func (s stubDeferredPromptMCPTool) RemoteName() string { return s.remote }
func (s stubDeferredPromptMCPTool) ServerName() string { return s.server }

func TestSystemPromptDeferredMCPCatalog(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	baseTools, err := codingtools.New(t.TempDir(), []string{"read"})
	if err != nil {
		t.Fatal(err)
	}

	// Without deferred tools, prompt is unchanged and contains no <deferred_mcp_tools> block.
	plainPrompt := AssembleSystemPrompt(nil, &Candidate{Tools: baseTools}, policy.ApprovalAuto, nil)
	if strings.Contains(plainPrompt, "<deferred_mcp_tools>") || strings.Contains(plainPrompt, "mcp_tool_search") {
		t.Fatalf("prompt without deferred tools should not mention deferred catalog:\n%s", plainPrompt)
	}

	// With deferred MCP proxy tools, emits deterministic sorted bare-name block with zero schemas/descriptions.
	rawMCP := []agent.Tool{
		stubDeferredPromptMCPTool{
			server: "zeta",
			remote: "z_op",
			desc:   "VERBOSE_DESC_MUST_NOT_LEAK",
			schema: json.RawMessage(`{"type":"object","properties":{"secret_field":{"type":"string"}}}`),
		},
		stubDeferredPromptMCPTool{
			server: "zeta",
			remote: "y_op",
			desc:   "desc y",
			schema: json.RawMessage(`{"type":"object"}`),
		},
		stubDeferredPromptMCPTool{
			server: "alpha",
			remote: "b_op",
			desc:   "desc b",
			schema: json.RawMessage(`{"type":"object"}`),
		},
		stubDeferredPromptMCPTool{
			server: "alpha",
			remote: "a_op",
			desc:   "desc a",
			schema: json.RawMessage(`{"type":"object"}`),
		},
	}
	proxied := mcpclient.ApplyDeferredProxy(rawMCP, false, mcpclient.DeferredOptions{MaxEagerTools: 1})
	toolsWithDeferred := append(append([]agent.Tool{}, baseTools...), proxied...)

	got := AssembleSystemPrompt(nil, &Candidate{Tools: toolsWithDeferred}, policy.ApprovalAuto, nil)
	wantBlock := "<deferred_mcp_tools>\n- alpha: a_op, b_op\n- zeta: y_op, z_op\n</deferred_mcp_tools>"
	if !strings.Contains(got, wantBlock) {
		t.Fatalf("prompt missing deterministic deferred block:\ngot:\n%s\nwant substring:\n%s", got, wantBlock)
	}
	for _, want := range []string{
		"call mcp_tool_search first",
		"mcp_tool_call",
		"Find a deferred MCP tool and inspect its schema.",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("prompt missing rule %q:\n%s", want, got)
		}
	}
	for _, forbid := range []string{"VERBOSE_DESC_MUST_NOT_LEAK", "secret_field"} {
		if strings.Contains(got, forbid) {
			t.Fatalf("prompt leaked deferred description/schema %q:\n%s", forbid, got)
		}
	}

	// AssembleSystemPrompt still attaches <deferred_mcp_tools> when SYSTEM.md overrides base prompt.
	resOverride := &resources.Resources{
		CWD:    "/work",
		System: "CUSTOM_SYSTEM_MD",
	}
	gotOverride := AssembleSystemPrompt(resOverride, &Candidate{CWD: resOverride.CWD, Tools: toolsWithDeferred}, policy.ApprovalAuto, nil)
	if !strings.Contains(gotOverride, "CUSTOM_SYSTEM_MD") || !strings.Contains(gotOverride, wantBlock) {
		t.Fatalf("expected SYSTEM.md override + deferred catalog block, got:\n%s", gotOverride)
	}
}

func TestSystemPromptUpdatePlanRule(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cwd := t.TempDir()
	baseTools, err := codingtools.New(cwd, []string{"read"})
	if err != nil {
		t.Fatal(err)
	}

	withoutPlan := AssembleSystemPrompt(nil, &Candidate{CWD: cwd, Tools: baseTools}, policy.ApprovalAuto, nil)
	if strings.Contains(withoutPlan, "update_plan") {
		t.Fatalf("prompt without update_plan tool should not mention update_plan:\n%s", withoutPlan)
	}

	withPlanTools := append(append([]agent.Tool{}, baseTools...), codingtools.NewUpdatePlanTool())
	withPlan := AssembleSystemPrompt(nil, &Candidate{CWD: cwd, Tools: withPlanTools}, policy.ApprovalAuto, nil)
	for _, want := range []string{
		"- update_plan:",
		"Use update_plan only for multi-step tasks",
	} {
		if !strings.Contains(withPlan, want) {
			t.Fatalf("prompt with update_plan missing %q:\n%s", want, withPlan)
		}
	}
	if strings.Contains(withPlan, "Additional tools (see their schemas): update_plan") {
		t.Fatalf("update_plan should be listed as a built-in tool, not Additional tools:\n%s", withPlan)
	}
}
