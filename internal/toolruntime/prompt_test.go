package toolruntime

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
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
