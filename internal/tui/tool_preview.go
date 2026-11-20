package tui

import (
	"fmt"
	"slices"
	"strings"

	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
)

type toolArguments struct {
	Path    string `json:"path"`
	Command string `json:"command"`
}

type toolHeading struct {
	action string
	target string
}

func (args toolArguments) title(name string) toolHeading {
	switch name {
	case "read", "write", "edit":
		return toolHeading{action: name + " ", target: args.Path}
	case "bash":
		if args.Command != "" {
			return toolHeading{action: "$ ", target: args.Command}
		}
		return toolHeading{action: "bash"}
	}
	if name != "" {
		return toolHeading{target: name}
	}
	return toolHeading{target: "Tool"}
}

func isPreviewTool(name string) bool {
	switch name {
	case "read", "write", "edit", "bash":
		return true
	}
	return false
}

const toolResultIndent = "    "

func toolResultWidth(width int) int {
	if width <= len(toolResultIndent) {
		return width
	}
	return width - len(toolResultIndent)
}

func toolStatus(failed bool) string {
	if failed {
		return "Failed"
	}
	return "Done"
}

func renderToolGroup(title toolHeading, status string, lines []string, width int, expanded bool, colors palette) []string {
	marker := colors.failure.Render("× " + status)
	switch status {
	case "Done":
		marker = colors.success.Render("✓")
	case "Pending":
		marker = colors.warning.Render("○ Pending")
	case "Running", "Canceling", "Saving":
		marker = colors.warning.Render("◈ " + status)
	}
	action := title.action
	target := singleLine(title.target)
	if target == "" {
		action = strings.TrimSpace(action)
	}
	targetStyle := colors.text
	if action != "" {
		targetStyle = colors.toolTitle
	}
	prefix := marker + " " + colors.muted.Render(action)
	result := []string{clipLine(prefix+targetStyle.Render(target), width)}
	if prefixWidth := ansi.StringWidth(prefix); expanded && target != "" && width > prefixWidth {
		indent := strings.Repeat(" ", prefixWidth)
		result = prefixLines(wrapText(strings.TrimSpace(title.target), width-prefixWidth, targetStyle), prefix, indent, width)
	}
	return append(result, prefixLines(lines, colors.muted.Render("  └ "), toolResultIndent, width)...)
}

func (tool *toolRun) render(width int, thinking, expanded bool, colors palette, callView, resultView *sdk.UIPresentation) []string {
	args := tool.args
	if tool.preview.Path != "" {
		args.Path = tool.preview.Path
	}
	title := args.title(tool.name)
	status := tool.status
	if status == "Running" && !tool.started {
		status = "Pending"
	}
	resultWidth := toolResultWidth(width)
	var lines []string
	if callView != nil {
		if callView.Title != "" {
			title = toolHeading{target: callView.Title}
		}
		lines = extensionLines(sdk.UIPresentation{Lines: callView.Lines}, resultWidth, colors)
	}
	if resultView != nil {
		if resultView.Title != "" {
			title = toolHeading{target: resultView.Title}
		}
		lines = append(lines, extensionLines(sdk.UIPresentation{Lines: resultView.Lines}, resultWidth, colors)...)
		return renderToolGroup(title, status, lines, width, expanded, colors)
	}
	if expanded && callView == nil && !isPreviewTool(tool.name) && len(tool.arguments) > 0 {
		lines = append(lines, wrapText(string(tool.arguments), resultWidth, colors.tool)...)
	}
	lines = append(lines, tool.resultPreview(resultWidth, thinking, expanded, colors)...)
	return renderToolGroup(title, status, lines, width, expanded, colors)
}

func (tool *toolRun) resultPreview(width int, thinking, expanded bool, colors palette) []string {
	preview := tool.preview
	if tool.status == "Failed" || tool.status == "Interrupted" {
		var lines []string
		if tool.message != nil {
			lines = renderBlocks(tool.message.Content, width, thinking, expanded, colors, colors.tool, nil, nil)
		} else if tool.output != "" && tool.output != tool.err {
			lines = wrapText(tool.output, width, colors.tool)
		}
		if tool.err != "" && (tool.message == nil || !slices.ContainsFunc(tool.message.Content, func(block agent.Block) bool {
			return block.Type == "text" && block.Text == tool.err
		})) {
			lines = append(lines, wrapText(tool.err, width, colors.tool)...)
		}
		if !expanded && len(lines) > 3 {
			lines = []string{lines[0], clipLine(colors.muted.Render(omissionLabel(len(lines)-2, "more ")), width), lines[len(lines)-1]}
		}
		return lines
	}

	if tool.name == "bash" {
		output := tool.output
		if tool.message != nil {
			output = strings.TrimSuffix(textOf(*tool.message), preview.Notice)
		}
		lines := renderShellOutput(output, preview.TotalLines, width, expanded, colors)
		if notice := strings.TrimSpace(preview.Notice); notice != "" && expanded {
			lines = append(lines, wrapText(notice, width, colors.muted)...)
		}
		elapsed := tool.elapsed
		if tool.hasPreview {
			elapsed = preview.Elapsed
		}
		if expanded && elapsed > 0 {
			lines = append(lines, wrapText(fmt.Sprintf("Took %.2fs", elapsed.Seconds()), width, colors.muted)...)
		}
		return lines
	}
	if tool.message == nil {
		if expanded && tool.output != "" {
			return wrapText(tool.output, width, colors.tool)
		}
		return nil
	}

	switch tool.name {
	case "read":
		if len(tool.message.Content) == 1 && tool.message.Content[0].Type == "text" {
			text := strings.TrimSuffix(textOf(*tool.message), preview.Notice)
			return renderFilePreview(text, strings.TrimSpace(preview.Notice), preview.StartLine, width, expanded, colors)
		}
	case "write":
		if !expanded {
			return nil
		}
		if tool.hasPreview && (preview.Content != "" || preview.Notice != "") {
			return renderFilePreview(preview.Content, preview.Notice, 1, width, true, colors)
		}
	case "edit":
		if preview.Diff != "" {
			return renderEditPreview(preview.Diff, width, expanded, colors)
		}
	default:
		if !expanded {
			return nil
		}
	}
	return renderBlocks(tool.message.Content, width, thinking, expanded, colors, colors.tool, nil, nil)
}

func renderEditPreview(text string, width int, expanded bool, colors palette) []string {
	diff := toolOutputLines(text)
	count := len(diff)
	if !expanded {
		count = min(count, 8)
	}
	var lines []string
	for _, line := range diff[:count] {
		style := colors.tool
		// The markers also distinguish additions and removals in monochrome.
		switch {
		case strings.HasPrefix(line, "+ "):
			style = style.Foreground(lipgloss.Color("2"))
		case strings.HasPrefix(line, "- "):
			style = style.Foreground(lipgloss.Color("1"))
		}
		lines = append(lines, renderToolLine(line, width, expanded, style)...)
	}
	if count < len(diff) {
		lines = append(lines, clipLine(colors.muted.Render(omissionLabel(len(diff)-count, "more ")), width))
	}
	return lines
}

func renderFilePreview(text, notice string, start, width int, expanded bool, colors palette) []string {
	fileLines := toolOutputLines(text)
	if !expanded {
		switch {
		case len(fileLines) == 1 && notice == "":
			return renderToolLine(fileLines[0], width, false, colors.tool)
		case len(fileLines) > 0:
			noun := "lines"
			if len(fileLines) == 1 {
				noun = "line"
			}
			return []string{clipLine(colors.tool.Render(fmt.Sprintf("Read %d %s", len(fileLines), noun)), width)}
		case notice != "":
			return []string{clipLine(colors.tool.Render(notice), width)}
		default:
			return nil
		}
	}
	var lines []string
	for i, line := range fileLines {
		if start > 0 {
			line = fmt.Sprintf("%d  %s", start+i, line)
		}
		lines = append(lines, renderToolLine(line, width, true, colors.tool)...)
	}
	if notice != "" {
		lines = append(lines, wrapText(notice, width, colors.muted)...)
	}
	return lines
}

func renderShellOutput(text string, total, width int, expanded bool, colors palette) []string {
	output := toolOutputLines(text)
	var lines []string
	if !expanded {
		const visible = 4
		omitted := max(len(output), total) - min(visible, len(output))
		if omitted > 0 {
			// Preserve e.g. the branch in git status and the totals in git diff --stat.
			if total <= len(output) {
				lines = append(lines, renderToolLine(output[0], width, false, colors.tool)...)
				output = output[len(output)-(visible-1):]
			} else {
				output = output[len(output)-min(visible, len(output)):]
			}
			lines = append(lines, clipLine(colors.muted.Render(omissionLabel(omitted, "omitted ")), width))
		}
	}
	for _, line := range output {
		lines = append(lines, renderToolLine(line, width, expanded, colors.tool)...)
	}
	return lines
}

func renderToolLine(line string, width int, expanded bool, style lipgloss.Style) []string {
	if !expanded {
		return []string{style.Render(ansi.Truncate(line, max(1, width), "…"))}
	}
	var text markdownText
	text.write(line, &style)
	return text.wrap(max(1, width), false)
}

func toolOutputLines(text string) []string {
	if text == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(safeText(text), "\n"), "\n")
}

func omissionLabel(count int, qualifier string) string {
	noun := "lines"
	if count == 1 {
		noun = "line"
	}
	return fmt.Sprintf("… %d %s%s", count, qualifier, noun)
}
