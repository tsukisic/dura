package policy

import (
	"fmt"
	"strings"
)

// ApprovalMode controls interactive human-in-the-loop tool approval across
// both ACP and TUI sessions.
type ApprovalMode string

const (
	ApprovalAuto     ApprovalMode = "auto"
	ApprovalExternal ApprovalMode = "external"
	ApprovalAsk      ApprovalMode = "ask"
)

// ParseApprovalMode parses a canonical approval mode string.
func ParseApprovalMode(raw string) (ApprovalMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(ApprovalAuto):
		return ApprovalAuto, nil
	case string(ApprovalExternal):
		return ApprovalExternal, nil
	case string(ApprovalAsk):
		return ApprovalAsk, nil
	default:
		return "", fmt.Errorf("unknown approval mode %q (use auto, external, or ask)", raw)
	}
}

// ApprovalStrictnessRank returns monotonic strictness: auto < external < ask.
// Project settings may only narrow (raise strictness), never weaken user defaults.
func ApprovalStrictnessRank(m ApprovalMode) int {
	switch m {
	case ApprovalAuto:
		return 0
	case ApprovalExternal:
		return 1
	case ApprovalAsk:
		return 2
	default:
		return 2
	}
}

// IsReadOnlyBuiltinTool reports whether name is a built-in read-only or
// host-interactive tool that never requires approval.
func IsReadOnlyBuiltinTool(name string) bool {
	switch name {
	case "read", "bash_io",
		"update_plan", "ask_user",
		"mcp_tool_search",
		"wait_subagents", "inspect_subagent":
		return true
	default:
		return false
	}
}

// IsSubagentControlTool reports whether name is a built-in subagent write or
// control tool. These inherit the parent sandbox and approval middleware, so
// they are allowed automatically in external mode and gated in ask mode.
func IsSubagentControlTool(name string) bool {
	switch name {
	case "spawn_subagent", "send_subagent", "cancel_subagent":
		return true
	default:
		return false
	}
}

// IsWorkspaceWriteTool reports whether name is a built-in workspace file
// mutation tool.
func IsWorkspaceWriteTool(name string) bool {
	return name == "edit"
}

// IsShellTool reports whether name is the built-in shell execution tool.
func IsShellTool(name string) bool {
	return name == "bash"
}

// RequiresApproval evaluates the unified 3-tier approval truth table.
//
// Truth table:
//   - auto: allow everything.
//   - MCP tools (isMCP == true): allow only when isReadOnlyMCP is true
//     (trusted server + read-only hint/allowlist); otherwise require approval in
//     both external and ask modes.
//   - Built-in read-only tools: always allow.
//   - Subagent write/control tools (spawn_subagent, send_subagent, cancel_subagent):
//     allow in external (any sandbox), require approval in ask.
//   - Workspace write (edit) and shell (bash):
//     allow in external + (read-only | workspace-write); require approval in
//     external + danger-full-access (or unknown sandbox) and in ask, except
//     that read-only bash always runs in an OS sandbox and is exempt.
//   - Any other non-read-only/unknown tool: fail-closed (require approval in
//     external and ask).
func RequiresApproval(approvalMode ApprovalMode, sandboxMode SandboxMode, toolName string, isMCP, isReadOnlyMCP bool) bool {
	if approvalMode == ApprovalAuto {
		return false
	}
	if isMCP {
		return !isReadOnlyMCP
	}
	if IsReadOnlyBuiltinTool(toolName) {
		return false
	}
	if IsSubagentControlTool(toolName) {
		return approvalMode != ApprovalExternal
	}
	if IsWorkspaceWriteTool(toolName) || IsShellTool(toolName) {
		if approvalMode == ApprovalAsk {
			return toolName != "bash" || sandboxMode != SandboxReadOnly
		}
		if approvalMode == ApprovalExternal {
			return sandboxMode != SandboxReadOnly && sandboxMode != SandboxWorkspaceWrite
		}
		return true
	}
	if isReadOnlyMCP {
		return false
	}
	return true
}
