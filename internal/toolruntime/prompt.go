package toolruntime

import (
	"fmt"
	"html"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/orchestrate"
	"github.com/tsukisic/dura/resources"
)

// SkillReader chooses a tool that can load the skills listed in the prompt.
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

// AssembleSystemPrompt renders the current tool catalog and its effective runtime policy.
func AssembleSystemPrompt(res *resources.Resources, cand *Candidate, approval policy.ApprovalMode, mcpMgr *mcpclient.Manager) string {
	var b strings.Builder
	mode := cand.Policy.StoredModeString()
	fmt.Fprintf(&b, "<runtime>\n<sandbox>%s</sandbox>\n<network>%t</network>\n<approval>%s</approval>\n<cwd>%s</cwd>\n",
		html.EscapeString(mode),
		cand.Policy.SandboxMode == policy.SandboxDangerFullAccess || (cand.Policy.SandboxMode != policy.SandboxReadOnly && cand.Policy.NetworkAccess),
		html.EscapeString(string(approval)), html.EscapeString(cand.CWD))
	if res == nil || res.System == "" {
		b.WriteString("You are a coding assistant running inside Dura.\n")
	}
	if cand.Policy.SandboxMode == policy.SandboxReadOnly {
		b.WriteString("The filesystem is read-only.\n")
		for _, tool := range cand.Tools {
			if tool != nil && tool.Spec().Name == "bash" {
				b.WriteString("Sandboxed bash can write to its private temporary directory.\n")
				break
			}
		}
	}
	if cand.ReadOnlySandboxUnavailable {
		b.WriteString("OS sandbox unavailable. Only read is available among built-in coding tools.\n")
	}
	b.WriteString("</runtime>")

	appendToolRules(&b, cand.Tools)
	if res != nil {
		if res.System != "" || res.AppendSystem != "" || len(res.Context) > 0 {
			b.WriteString("\n\n<project_context>\n")
			for _, prompt := range []string{res.System, res.AppendSystem} {
				if prompt != "" {
					fmt.Fprintln(&b, prompt)
				}
			}
			for _, file := range res.Context {
				fmt.Fprintf(&b, "<file path=\"%s\">\n%s\n</file>\n", html.EscapeString(file.Path), file.Content)
			}
			b.WriteString("</project_context>")
		}
		if skills := res.AvailableSkillsPrompt(SkillReader(cand.Tools)); skills != "" {
			b.WriteString("\n\n" + skills)
		}
	}
	prompt := mcpclient.WithDeferredCatalog(b.String(), cand.Tools)
	if mcpMgr != nil {
		if instr := strings.TrimSpace(mcpMgr.Instructions()); instr != "" {
			prompt += "\n\n<mcp_instructions>\n" + instr + "\n</mcp_instructions>"
		}
	}
	return prompt
}

func appendToolRules(b *strings.Builder, tools []agent.Tool) {
	enabled := make(map[string]bool, len(tools))
	subagents := orchestrate.ReservedSubagentToolNames()
	var mcpNames []string
	b.WriteString("\n\n<tools>\n")
	for _, tool := range tools {
		if tool == nil {
			continue
		}
		spec := tool.Spec()
		enabled[spec.Name] = true
		var usage string
		switch spec.Name {
		case "read":
			usage = "Read text by line or view an image. Continue with offset when truncated."
		case "edit":
			usage = "Atomically change one file. Use content to create or overwrite, or edits with unique oldText matches."
		case "bash":
			usage = "Run shell commands. Synchronous commands default to a 120-second timeout."
		case "bash_io":
			usage = "Start explicitly with bash background: true, then poll, kill, or list with bash_io."
		case policy.OpenSandboxToolName:
			usage = "Run an isolated command in a remote OpenSandbox container (deny-all egress, optional one-way workspace file uploads)."
		case UpdatePlanToolName:
			usage = "Report the current task plan as ordered steps; send an empty list or clear=true to remove it."
		case mcpclient.DeferredToolSearchName:
			usage = "Find a deferred MCP tool and inspect its schema."
		case mcpclient.DeferredToolCallName:
			usage = "Call a deferred MCP tool with its validated arguments."
		default:
			if slices.Contains(subagents, spec.Name) {
				usage = spec.Description
			} else {
				mcpNames = append(mcpNames, spec.Name)
			}
		}
		if usage != "" {
			fmt.Fprintf(b, "- %s: %s\n", html.EscapeString(spec.Name), html.EscapeString(usage))
		}
	}
	if len(mcpNames) != 0 {
		fmt.Fprintf(b, "Additional tools (see their schemas): %s\n", html.EscapeString(strings.Join(mcpNames, ", ")))
	}
	b.WriteString("</tools>\n\n<rules>\n")
	if enabled["edit"] {
		b.WriteString("Create and modify source text with edit. Do not use shell redirection, sed -i, or python -c for source edits.\n")
	}
	if enabled["bash"] {
		if enabled["edit"] {
			b.WriteString("Use bash for builds, package management, git, and code generation.\n")
		}
		b.WriteString("Batch code searches, directory listings, and git inspection in bash.\n")
	}
	if enabled["read"] {
		b.WriteString("Use read to view images.\n")
	}
	if enabled[UpdatePlanToolName] {
		b.WriteString("Use update_plan only for multi-step tasks; keep entries concise and mark steps completed or clear the plan as work progresses.\n")
	}
	if enabled["spawn_subagent"] {
		b.WriteString("Keep subagents read-only and offline by default. Set sandbox and network only as the task requires within the parent limits. Before finishing, use wait_subagents or cancel_subagent to settle any outstanding subagents.\n")
	}
	b.WriteString("</rules>")
}

// UpdatePromptApproval keeps the runtime section current across approval-only switches.
func UpdatePromptApproval(prompt string, mode policy.ApprovalMode) string {
	if !strings.HasPrefix(prompt, "<runtime>\n<sandbox>") {
		return prompt
	}
	runtime, rest, ok := strings.Cut(prompt, "</runtime>")
	if !ok {
		return prompt
	}
	before, value, ok := strings.Cut(runtime, "<approval>")
	if !ok {
		return prompt
	}
	_, after, ok := strings.Cut(value, "</approval>")
	if !ok {
		return prompt
	}
	return before + "<approval>" + html.EscapeString(string(mode)) + "</approval>" + after + "</runtime>" + rest
}
