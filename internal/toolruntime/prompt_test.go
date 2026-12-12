package toolruntime

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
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

func TestDefaultHarnessPromptReflectsSelectedTools(t *testing.T) {
	build := func(names []string) string {
		t.Helper()
		tools, err := codingtools.New(t.TempDir(), names)
		if err != nil {
			t.Fatal(err)
		}
		return DefaultHarnessPrompt(tools)
	}

	// Default 4 tools (read/bash/edit/write): prefer read over bash, use bash for listing/searching.
	standard := build(nil)
	if !strings.Contains(standard, "running inside Dura") {
		t.Fatalf("missing Dura identity: %s", standard)
	}
	if !strings.Contains(standard, "- edit:") || !strings.Contains(standard, "Prefer read over bash") || !strings.Contains(standard, "Use bash for listing") {
		t.Fatalf("unexpected standard prompt:\n%s", standard)
	}

	// Full 7 tools: prefer dedicated read-only tools over bash.
	full, err := codingtools.New(t.TempDir(), []string{"read", "bash", "edit", "write", "grep", "find", "ls"})
	if err != nil {
		t.Fatal(err)
	}
	full = append(full,
		stubPromptTool{name: "spawn_subagent", desc: "Spawn a subagent"},
		stubPromptTool{name: "demo__lookup", desc: "Lookup via MCP"},
	)
	fullPrompt := DefaultHarnessPrompt(full)
	for _, want := range []string{
		"running inside Dura",
		"- read:",
		"- grep:",
		"- find:",
		"- ls:",
		"- spawn_subagent:",
		"Prefer dedicated read-only tools (read/grep/find/ls) over bash",
		"Use subagent tools only when",
		"Use configured MCP tools",
	} {
		if !strings.Contains(fullPrompt, want) {
			t.Fatalf("full prompt missing %q:\n%s", want, fullPrompt)
		}
	}

	// Read-only tools without bash.
	readOnly := build([]string{"read", "grep"})
	if !strings.Contains(readOnly, "- grep:") || strings.Contains(readOnly, "Use bash") || strings.Contains(readOnly, "- edit:") {
		t.Fatalf("unexpected read-only prompt:\n%s", readOnly)
	}
}

func TestAssembleSystemPromptRespectsResourcesSystemOverride(t *testing.T) {
	tools, err := codingtools.New(t.TempDir(), []string{"read", "grep"})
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
	got := AssembleSystemPrompt(res, tools, nil)
	if !strings.Contains(got, "running inside Dura") || !strings.Contains(got, "GLOBAL_RULE_MARKER") {
		t.Fatalf("expected harness prompt + AGENTS.md, got:\n%s", got)
	}

	// With explicit SYSTEM.md, keeps user SYSTEM.md as base.
	resOverride := &resources.Resources{
		CWD:    "/work",
		System: "CUSTOM_SYSTEM_MD",
	}
	gotOverride := AssembleSystemPrompt(resOverride, tools, nil)
	if !strings.Contains(gotOverride, "CUSTOM_SYSTEM_MD") || strings.Contains(gotOverride, "running inside Dura") {
		t.Fatalf("expected SYSTEM.md override to replace default harness base, got:\n%s", gotOverride)
	}

	// With nil resources, still returns DefaultHarnessPrompt.
	gotNil := AssembleSystemPrompt(nil, tools, nil)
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

func TestDefaultHarnessPromptDeferredMCPCatalog(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	baseTools, err := codingtools.New(t.TempDir(), []string{"read", "grep"})
	if err != nil {
		t.Fatal(err)
	}

	// Without deferred tools, prompt is unchanged and contains no <deferred_mcp_tools> block.
	plainPrompt := DefaultHarnessPrompt(baseTools)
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

	got := DefaultHarnessPrompt(toolsWithDeferred)
	wantBlock := "<deferred_mcp_tools>\n- alpha: a_op, b_op\n- zeta: y_op, z_op\n</deferred_mcp_tools>"
	if !strings.Contains(got, wantBlock) {
		t.Fatalf("prompt missing deterministic deferred block:\ngot:\n%s\nwant substring:\n%s", got, wantBlock)
	}
	for _, want := range []string{
		"call mcp_tool_search first",
		"mcp_tool_call",
		"Use configured MCP tools according to their schemas and server instructions.",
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
	gotOverride := AssembleSystemPrompt(resOverride, toolsWithDeferred, nil)
	if !strings.Contains(gotOverride, "CUSTOM_SYSTEM_MD") || !strings.Contains(gotOverride, wantBlock) {
		t.Fatalf("expected SYSTEM.md override + deferred catalog block, got:\n%s", gotOverride)
	}
}
