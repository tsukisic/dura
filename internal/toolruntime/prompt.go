package toolruntime

import (
	"fmt"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/resources"
)

// SkillReader returns the preferred tool name for loading skill files from the
// active tool catalog ("read", "bash", or "").
func SkillReader(tools []agent.Tool) string {
	reader := ""
	for _, tool := range tools {
		if tool == nil {
			continue
		}
		switch tool.Spec().Name {
		case "read":
			return "read"
		case "bash":
			reader = "bash"
		}
	}
	return reader
}

// DefaultHarnessPrompt builds Dura's lightweight built-in harness system prompt
// describing the runtime identity, configured built-in tools, any static
// deferred MCP bare-name catalog, and tool usage rules.
//
// Deferred MCP Hook boundary: when large MCP servers are folded behind
// mcp_tool_search and mcp_tool_call, durablesession fires PreToolUse and
// PostToolUse hooks on the outer mcp_tool_call invocation (carrying
// {"server": "...", "tool": "...", "arguments": {...}}), rather than on inner
// delegated <server>__<tool> executions.
func DefaultHarnessPrompt(tools []agent.Tool) string {
	var b strings.Builder
	b.WriteString("You are a coding assistant running inside Dura. Help the user inspect their project, run commands, and modify code.")

	subagentNames := orchestrate.ReservedSubagentToolNames()
	var (
		hasRead, hasBash, hasSearch, hasEdit, hasWrite bool
		hasSubagents, hasMCP, hasDeferredMCP           bool
		readOnlyNames                                  []string
		descriptions                                   []string
	)
	for _, tool := range tools {
		if tool == nil {
			continue
		}
		spec := tool.Spec()
		switch spec.Name {
		case "read":
			hasRead = true
			if !slices.Contains(readOnlyNames, spec.Name) {
				readOnlyNames = append(readOnlyNames, spec.Name)
			}
		case "bash":
			hasBash = true
		case "find", "ls", "grep":
			hasSearch = true
			if !slices.Contains(readOnlyNames, spec.Name) {
				readOnlyNames = append(readOnlyNames, spec.Name)
			}
		case "edit":
			hasEdit = true
		case "write":
			hasWrite = true
		case mcpclient.DeferredToolSearchName, mcpclient.DeferredToolCallName:
			hasMCP = true
			hasDeferredMCP = true
			continue
		default:
			if slices.Contains(subagentNames, spec.Name) {
				hasSubagents = true
				descriptions = append(descriptions, fmt.Sprintf("- %s: %s", spec.Name, spec.Description))
				continue
			}
			if strings.Contains(spec.Name, "__") {
				hasMCP = true
			}
			continue
		}
		descriptions = append(descriptions, fmt.Sprintf("- %s: %s", spec.Name, spec.Description))
	}

	deferredBlock := mcpclient.FormatDeferredCatalogBlock(tools)
	if deferredBlock != "" {
		hasMCP = true
		hasDeferredMCP = true
	}

	if len(descriptions) > 0 {
		b.WriteString("\n\n<tools>\n")
		b.WriteString(strings.Join(descriptions, "\n"))
		b.WriteString("\n</tools>")
	}
	if deferredBlock != "" {
		b.WriteString("\n\n")
		b.WriteString(deferredBlock)
	}

	b.WriteString("\n\n<rules>\nUse the tools available for the current request.")
	if hasBash && hasSearch {
		b.WriteString("\nPrefer dedicated read-only tools (" + strings.Join(readOnlyNames, "/") + ") over bash for reading, listing, and searching files; reserve bash for running commands, builds, tests, or mutations.")
	} else if hasBash && hasRead {
		b.WriteString("\nPrefer read over bash for reading files. Use bash for listing and searching files with ls, rg, or find.")
	} else if hasBash && !hasSearch {
		b.WriteString("\nUse bash for listing and searching files with ls, rg, or find.")
	}
	if hasEdit {
		b.WriteString("\nFor a targeted edit, match the original text exactly and include enough context for a unique match.")
	}
	if hasWrite {
		b.WriteString("\nUse write to create a file or replace its entire contents.")
	}
	if hasSubagents {
		b.WriteString("\nUse subagent tools only when parallel exploration or isolated delegation clearly helps, and wait for or cancel subagents before finishing.")
	}
	if hasDeferredMCP {
		b.WriteString("\nFor tools listed in <deferred_mcp_tools>, call mcp_tool_search first to load their input schemas and then mcp_tool_call to execute them.")
	}
	if hasMCP {
		b.WriteString("\nUse configured MCP tools according to their schemas and server instructions.")
	}
	b.WriteString("\nBe concise and give clear file paths when reporting changes.\n</rules>")
	return b.String()
}

// AssembleSystemPrompt builds the effective system prompt from loaded resources
// (when non-nil), Dura's lightweight harness prompt, any static deferred MCP
// bare-name catalog, and any active MCP server instructions.
func AssembleSystemPrompt(res *resources.Resources, tools []agent.Tool, mcpMgr *mcpclient.Manager) string {
	base := DefaultHarnessPrompt(tools)
	var prompt string
	usedDefaultBase := true
	if res != nil {
		prompt = res.SystemPromptWithReader(base, SkillReader(tools))
		usedDefaultBase = strings.TrimSpace(res.System) == ""
	} else {
		prompt = base
	}
	if !usedDefaultBase {
		if deferredBlock := mcpclient.FormatDeferredCatalogBlock(tools); deferredBlock != "" {
			if prompt != "" {
				prompt += "\n\n"
			}
			prompt += deferredBlock + "\nUse mcp_tool_search to inspect input schemas and mcp_tool_call to execute tools listed in <deferred_mcp_tools>."
		}
	}
	if mcpMgr != nil {
		if instr := strings.TrimSpace(mcpMgr.Instructions()); instr != "" {
			if prompt != "" {
				prompt += "\n\n"
			}
			prompt += "<mcp_instructions>\n" + instr + "\n</mcp_instructions>"
		}
	}
	return prompt
}
