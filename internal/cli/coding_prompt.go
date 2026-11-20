package cli

import (
	"fmt"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

// defaultCodingPrompt describes the configured coding tools. Other tools
// publish their own request schemas, including dynamically discovered MCP tools.
func defaultCodingPrompt(tools []agent.Tool) string {
	var b strings.Builder
	b.WriteString("You are a coding assistant running inside GoPi. Help the user inspect their project, run commands, and modify code.")
	var hasBash, hasSearch, hasEdit, hasWrite bool
	var descriptions []string
	for _, tool := range tools {
		spec := tool.Spec()
		switch spec.Name {
		case "read":
		case "bash":
			hasBash = true
		case "find", "ls", "grep":
			hasSearch = true
		case "edit":
			hasEdit = true
		case "write":
			hasWrite = true
		default:
			continue
		}
		descriptions = append(descriptions, fmt.Sprintf("- %s: %s", spec.Name, spec.Description))
	}
	if len(descriptions) > 0 {
		b.WriteString("\n\n<tools>\n")
		b.WriteString(strings.Join(descriptions, "\n"))
		b.WriteString("\n</tools>")
	}
	b.WriteString("\n\n<rules>\nUse the tools available for the current request.")
	if hasBash && !hasSearch {
		b.WriteString("\nUse bash for listing and searching files with ls, rg, or find.")
	}
	if hasEdit {
		b.WriteString("\nFor a targeted edit, match the original text exactly and include enough context for a unique match.")
	}
	if hasWrite {
		b.WriteString("\nUse write to create a file or replace its entire contents.")
	}
	b.WriteString("\nBe concise and give clear file paths when reporting changes.\n</rules>")
	return b.String()
}
