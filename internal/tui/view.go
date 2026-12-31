package tui

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"charm.land/bubbles/v2/textarea"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
	journal "github.com/tsukisic/dura/transcript"
)

func (m *model) resize(width, height int) {
	if width <= 0 || height <= 0 {
		return
	}
	m.width, m.height = width, height
	m.editor.MaxHeight = min(6, max(1, height/4))
	m.viewport.SetWidth(width)
	prompt := "› "
	if width < 4 {
		prompt = ""
	}
	m.editor.SetPromptFunc(lipgloss.Width(prompt), func(info textarea.PromptInfo) string {
		if info.LineNumber == 0 {
			return prompt
		}
		return ""
	})
	m.editor.SetWidth(width)
	m.layout()
	m.refresh()
}

func (m *model) availableBodyHeight() int {
	dialog := m.currentDialog()
	anchored := dialog == nil && m.panel != nil && m.panel.anchored
	editorHeight := m.editor.Height()
	if anchored {
		editorHeight = 1
	} else if m.navigation.search != nil && dialog == nil {
		editorHeight = 2
	}
	height := max(0, m.height-editorHeight-2-1)
	if m.regularScreen {
		height = max(0, height-1)
	}
	return height
}

func (m *model) layout() {
	dialog := m.currentDialog()
	anchored := dialog == nil && m.panel != nil && m.panel.anchored
	if !anchored && m.navigation.search != nil && dialog == nil {
		m.navigation.search.input.SetWidth(max(1, m.width-20))
	}
	height := m.availableBodyHeight()
	planHeight := planBarLineCount(len(m.activePlan), m.planBarBudget(height, dialog == nil && m.panel == nil))
	height -= planHeight
	pickerHeight := 0
	if anchored {
		pickerHeight = min(height, m.panel.headingHeight()+modelPickerRows)
		height -= pickerHeight
	}
	if m.regularScreen && dialog == nil && (m.panel == nil || anchored) {
		wanted := m.viewport.TotalLineCount()
		if m.panel == nil && m.completion.available() {
			wanted = max(wanted, min(m.autocompleteMaxVisible, len(m.completion.items)))
		}
		height = min(height, wanted)
	}
	m.viewport.SetHeight(height)
	m.viewport.SetYOffset(m.viewport.YOffset())
	if m.following {
		m.viewport.GotoBottom()
	}
	if m.panel != nil {
		m.panel.drawHeight = height
		if anchored {
			m.panel.drawHeight = pickerHeight
		}
		m.panel.setHeight(m.panel.drawHeight)
		if m.panel.input != nil {
			m.panel.input.SetWidth(max(1, m.width-3))
		}
	}
	if dialog != nil {
		dialog.resize(m.width)
	}
}

func (m *model) refresh() {
	first := 0
	if m.regularScreen {
		m.queueScrollback()
		first = m.scrollback.next
		if !m.scrollback.ready {
			first = len(m.transcript.rows)
		}
	} else {
		m.navigation.userLines = nil
	}
	lines := m.renderTranscriptRange(first, len(m.transcript.rows), true)
	if m.bash != nil {
		lines = append(lines, m.bash.render(m)...)
	}
	m.viewport.SetContentLines(lines)
	if m.regularScreen {
		m.layout()
	} else {
		m.updateTranscriptMatches()
	}
	if m.following {
		m.viewport.GotoBottom()
	}
}

func (m *model) scroll(lines int) {
	if lines < 0 {
		m.viewport.ScrollUp(-lines)
		m.following = m.viewport.AtBottom()
	} else {
		m.viewport.ScrollDown(lines)
		m.following = m.viewport.AtBottom()
	}
}

func (m *model) View() tea.View {
	view := m.view()
	if view.AltScreen && m.selection.active() {
		view.SetContent(m.selection.highlightView(view.Content, m.viewport.GetContent(), m.viewport.YOffset(), m.viewport.Height()))
	}
	return view
}

func (m *model) view() tea.View {
	if m.scrollback.closing {
		return m.regularExitView()
	}
	body := m.viewport.View()
	if !m.regularScreen && len(m.transcript.rows) == 0 && m.transcript.assistant == nil && m.transcript.recovery == nil && m.bash == nil && m.viewport.Height() >= 3 {
		lines := strings.Split(body, "\n")
		lines[0] = clipLine(m.colors.muted.Render("/  commands     @  attach a file     !  run a shell command"), m.width)
		body = strings.Join(lines, "\n")
	}
	dialog := m.currentDialog()
	anchored := dialog == nil && m.panel != nil && m.panel.anchored
	if dialog != nil {
		body = dialog.render(m.width, m.viewport.Height(), m.colors)
	} else if m.panel != nil {
		if !anchored {
			body = m.panel.render(m.width, m.viewport.Height(), m.colors)
		}
	} else if m.completion.available() {
		body = m.completion.render(body, m.width, m.viewport.Height(), m.autocompleteMaxVisible, m.colors)
	}
	status := m.status()
	var shortcuts []string
	add := func(action, label string) {
		if key := m.shortcutLabel(action); key != "" {
			shortcuts = append(shortcuts, key+" "+label)
		}
	}
	if m.completion.available() && m.completingSlash() {
		add("tui.input.submit", "select")
		add("tui.input.tab", "complete")
		shortcuts = append(shortcuts, "esc dismiss")
	} else if m.bash != nil && m.bash.cancel != nil {
		add("app.interrupt", "cancel shell")
	} else if m.busy() && !m.canceling {
		add("app.interrupt", "stop waiting")
		add("tui.input.submit", "steer")
		add("app.message.followUp", "follow-up")
	} else if m.completion.available() {
		add("tui.input.tab", "complete")
	}
	hint := strings.Join(shortcuts, "  ")
	if dialog != nil {
		hint = dialog.hint()
	} else if m.panel != nil {
		hint = m.panel.hint()
	}

	search := m.navigation.search
	planLines := renderPlanBarLines(m.activePlan, m.width, m.planBarBudget(m.availableBodyHeight(), dialog == nil && m.panel == nil), m.colors)
	view := tea.NewView("")
	if m.height > 1 {
		var content []string
		if m.viewport.Height() > 0 {
			content = append(content, body)
		}
		if anchored && m.panel.drawHeight > 0 {
			content = append(content, m.panel.render(m.width, m.panel.drawHeight, m.colors))
		}
		if len(planLines) > 0 {
			content = append(content, strings.Join(planLines, "\n"))
		}
		if m.height > 2 {
			content = append(content, clipLine(m.colors.text.Render(status), m.width))
		}
		if anchored {
			content = append(content, clipLine(m.panel.input.View(), m.width))
		} else if search != nil && dialog == nil && m.panel == nil {
			content = append(content, search.view(m.width, m.colors))
		} else {
			content = append(content, m.editor.View())
		}
		if m.height > 3 {
			content = append(content, m.composerRule())
		}
		if m.height > 3 {
			if hint == "" && dialog == nil && m.panel == nil {
				content = append(content, m.sessionFooter())
			} else {
				content = append(content, clipLine(m.colors.muted.Render(hint), m.width))
			}
		}
		view.SetContent(strings.Join(content, "\n"))
	}
	view.AltScreen = !m.regularScreen
	if view.AltScreen {
		view.MouseMode = tea.MouseModeCellMotion
	}
	if anchored && m.height > 1 {
		if cursor := m.panel.input.Cursor(); cursor != nil {
			cursor.Y += m.viewport.Height() + m.panel.drawHeight
			if m.height > 2 {
				cursor.Y++
			}
			view.Cursor = cursor
		}
	} else if dialog == nil && m.panel != nil && m.panel.input != nil && m.viewport.Height() >= 2 {
		if cursor := m.panel.input.Cursor(); cursor != nil {
			cursor.Y += 1 + len(m.panel.details)
			view.Cursor = cursor
		}
	}
	if dialog == nil && m.panel == nil && m.height > 1 {
		cursor := m.editor.Cursor()
		if search != nil {
			cursor = search.input.Cursor()
		}
		if cursor != nil {
			cursor.Y += m.viewport.Height() + len(planLines)
			if m.height > 2 {
				cursor.Y++
			}
			view.Cursor = cursor
		}
	}
	return view
}

func (m *model) composerRule() string {
	return m.colors.border.Render(strings.Repeat("─", max(0, m.width)))
}

// Keep the current model and project visible while the prompt is editable.
func (m *model) sessionFooter() string {
	model := singleLine(m.currentModel)
	if m.thinkingLevel != "" && m.thinkingLevel != "default" && !strings.HasSuffix(model, ":"+m.thinkingLevel) {
		model += " " + m.thinkingLevel
	}
	dir := singleLine(m.workingDirectory())
	if home, err := os.UserHomeDir(); err == nil && (dir == home || strings.HasPrefix(dir, home+"/")) {
		dir = "~" + strings.TrimPrefix(dir, home)
	}
	if lipgloss.Width(model+"    "+dir) > m.width-12 {
		dir = filepath.Base(dir)
	}
	items := []string{}
	if model != "" {
		items = append(items, m.colors.heading.Render(model))
	}
	if dir != "" {
		items = append(items, m.colors.muted.Render(dir))
	}
	if m.contextWindow > 0 {
		items = append(items, m.colors.muted.Render(fmt.Sprintf("%.0f%% context", 100*float64(m.contextUsed)/float64(m.contextWindow))))
	}
	left := strings.Join(items, "   ")
	help := "/hotkeys"
	if m.usage.Input > 0 || m.usage.Output > 0 {
		usage := fmt.Sprintf("↑%d ↓%d", m.usage.Input, m.usage.Output)
		if lipgloss.Width(left)+lipgloss.Width(usage)+len(help)+9 <= m.width {
			left += "   " + m.colors.muted.Render(usage)
		}
	}
	gap := m.width - lipgloss.Width(left) - len(help)
	if gap >= 3 {
		return left + strings.Repeat(" ", gap) + m.colors.muted.Render(help)
	}
	return clipLine(left, m.width)
}

func (m *model) statusBadge() string {
	for _, cmd := range m.commands {
		if b, ok := cmd.(interface{ StatusBadge() string }); ok {
			if text := singleLine(b.StatusBadge()); text != "" {
				return text
			}
		}
	}
	return ""
}

func (m *model) status() string {
	var parts []string
	if badge := m.statusBadge(); badge != "" {
		parts = append(parts, badge)
	}
	if engine := m.sessionEngine(); engine != "" {
		switch {
		case m.sessionStatus.Parked:
			engine += " · parked"
		case m.sessionStatus.HasPending:
			engine += " · pending"
		}
		parts = append(parts, engine)
	}
	switch {
	case m.canceling:
		parts = append(parts, "Stopping wait…")
	case m.activity != "":
		label := m.activityLabel()
		if !m.retryAt.IsZero() {
			label = m.colors.warning.Render(label)
		}
		parts = append(parts, label)
	case m.op.name != "":
		parts = append(parts, m.op.name)
	}
	if m.notice != "" {
		parts = append(parts, singleLine(m.notice))
	}
	if len(m.images) != 0 {
		parts = append(parts, m.attachmentStatus())
	}
	if len(m.pending) > 0 {
		parts = append(parts, fmt.Sprintf("%d queued", len(m.pending)))
	}
	if m.startupPaused && len(m.initial) > 0 {
		hint := "Enter to continue"
		if m.hasPending() {
			hint = "/resume to recover work"
		}
		parts = append(parts, fmt.Sprintf("%d startup prompts paused (%s)", len(m.initial), hint))
	}
	if m.sessionStatus.Parked {
		parts = append(parts, parkedNotice)
	}
	if !m.following && !m.viewport.AtBottom() {
		parts = append(parts, strings.TrimSpace(m.scrollIndicator())+"  Ctrl+End to follow")
	}
	if len(parts) == 0 {
		return m.composerRule()
	}
	return strings.Join(parts, "  |  ")
}

func (t *transcript) renderRange(first, end int, live bool, width int, thinking, tools bool, colors palette, cwd string) []string {
	var lines []string
	afterTool := first > 0 && t.rows[first-1].isToolRow()
	appendRow := func(row transcriptRow, streaming bool) {
		body := row.render(width, thinking, tools, colors, streaming, cwd)
		if len(body) == 0 {
			return
		}
		if afterTool && row.message.Role == "assistant" {
			lines = append(lines, "")
		}
		lines = append(lines, body...)
		afterTool = row.isToolRow()
	}
	recovery := t.recovery
	var recoveredTools map[string]*sdk.ToolProgress
	if live && recovery != nil {
		recoveredTools = make(map[string]*sdk.ToolProgress, len(recovery.Tools))
		for i := range recovery.Tools {
			tool := &recovery.Tools[i]
			if run := t.tools[tool.CallID]; run == nil || run.message == nil {
				recoveredTools[tool.CallID] = tool
			}
		}
	}
	for i := first; i < end; i++ {
		row := t.rows[i]
		if row.tool != nil && row.tool == t.tools[row.tool.id] {
			if tool := recoveredTools[row.tool.id]; tool != nil {
				delete(recoveredTools, tool.CallID)
				lines = append(lines, renderRecoveredTool(*tool, width, tools, colors)...)
				afterTool = true
				continue
			}
		}
		appendRow(row, false)
	}
	if live && t.assistant != nil && len(t.assistant.Content) > 0 {
		appendRow(transcriptRow{message: *t.assistant}, true)
	}
	if live && recovery != nil {
		if a := recovery.Assistant; a != nil && t.assistant == nil {
			label := "Assistant snapshot"
			if a.Interrupted {
				label = "Interrupted response"
			}
			appendRow(transcriptRow{message: a.Message, title: label}, false)
		}
		for _, tool := range recovery.Tools {
			if recoveredTools[tool.CallID] != nil {
				lines = append(lines, renderRecoveredTool(tool, width, tools, colors)...)
				delete(recoveredTools, tool.CallID)
			}
		}
	}
	return lines
}

func (row transcriptRow) isToolRow() bool {
	return row.tool != nil || row.message.Role == "tool" || row.message.Role == journal.BashRole
}

func renderRecoveredTool(tool sdk.ToolProgress, width int, expanded bool, colors palette) []string {
	resultWidth := toolResultWidth(width)
	var lines []string
	if tool.DroppedBytes != 0 || tool.DroppedLines != 0 {
		notice := fmt.Sprintf("Earlier output truncated (%d bytes, %d lines)", tool.DroppedBytes, tool.DroppedLines)
		lines = append(lines, wrapText(notice, resultWidth, colors.muted)...)
	}
	if tool.Output != "" {
		output := wrapText(tool.Output, resultWidth, colors.tool)
		if !expanded && len(output) > 3 {
			lines = append(lines, wrapText(fmt.Sprintf("%d earlier lines hidden", len(output)-3), resultWidth, colors.muted)...)
			output = output[len(output)-3:]
		}
		lines = append(lines, output...)
	}
	return renderToolGroup(toolHeading{target: tool.Name}, tool.Status, lines, width, expanded, colors)
}

func (row transcriptRow) render(width int, thinking, tools bool, colors palette, streaming bool, cwd string) []string {
	if row.tool != nil {
		return row.tool.render(width, thinking, tools, colors)
	}
	if record, ok := journal.DecodeBash(row.message); ok {
		return renderBash(record, "", width, tools, colors)
	}
	role := row.message.Role
	userBand := role == "user" && row.title == ""
	bodyWidth := width
	if userBand {
		bodyWidth -= min(2, max(0, width-1))
	}
	var renderText func(string) []string
	if role == "assistant" {
		marker := "• "
		renderText = func(text string) []string {
			body := assistantMarkdown(text, width-2, colors, streaming, cwd)
			lines := prefixLines(body, colors.heading.Render(marker), "  ", width)
			if len(lines) > 0 {
				marker = "  "
			}
			return lines
		}
	}
	lines := renderBlocks(row.message.Content, bodyWidth, thinking, tools, colors, colors.text, renderText, row.groupedCalls)
	if userBand {
		if len(lines) == 0 {
			lines = []string{""}
		}
		if row.message.IsError {
			return append(append([]string{colors.failure.Bold(true).Render("× Failed")}, renderUserBand(lines, width, colors.user)...), "")
		}
		return append(renderUserBand(lines, width, colors.user), "")
	}
	if role == "assistant" {
		switch {
		case row.message.IsError:
			lines = append([]string{clipLine(colors.failure.Bold(true).Render("× Failed"), width)}, lines...)
		case row.title != "":
			lines = append([]string{clipLine(colors.muted.Render(row.title), width)}, lines...)
		}
		if len(lines) == 0 {
			return nil
		}
		return append(lines, "")
	}
	title := row.title
	if title == "" {
		if role == "tool" {
			return renderToolGroup(toolHeading{target: "Tool"}, toolStatus(row.message.IsError), lines, width, tools, colors)
		}
		title = role
	}
	if row.message.IsError {
		title += " [Failed]"
	}
	heading := colors.heading
	if role == "diagnostic" {
		heading = colors.failure.Bold(true)
		if strings.HasPrefix(title, "Retry ") {
			heading = colors.warning.Bold(true)
		}
	}
	return section(title, lines, width, heading)
}

func renderUserBand(lines []string, width int, style lipgloss.Style) []string {
	lines = prefixLines(lines, "❯ ", "  ", width)
	for i, line := range lines {
		plain := ansi.Strip(line)
		lines[i] = style.Render(plain + strings.Repeat(" ", max(0, width-ansi.StringWidth(plain))))
	}
	return lines
}

func prefixLines(lines []string, first, rest string, width int) []string {
	prefixed := make([]string, 0, len(lines))
	for i, line := range lines {
		prefix := rest
		if i == 0 {
			prefix = first
		}
		if width > ansi.StringWidth(prefix) {
			line = prefix + line
		}
		prefixed = append(prefixed, clipLine(line, width))
	}
	return prefixed
}

func renderBlocks(blocks []agent.Block, width int, thinking, tools bool, colors palette, style lipgloss.Style, renderText func(string) []string, groupedCalls bool) []string {
	var lines []string
	for _, block := range blocks {
		if groupedCalls && block.Type == "tool_call" && block.ID != "" {
			continue
		}
		switch block.Type {
		case "thinking":
			if thinking && block.Text != "" {
				lines = append(lines, clipLine(colors.muted.Render("∿ Thinking"), width))
				body := wrapText(block.Text, width-2, colors.thinking.Faint(true))
				lines = append(lines, prefixLines(body, "  ", "  ", width)...)
			}
		case "tool_call":
			var args toolArguments
			_ = json.Unmarshal(block.Arguments, &args)
			tool := toolRun{name: block.Name, status: "Running", args: args, arguments: block.Arguments}
			lines = append(lines, tool.render(width, thinking, tools, colors)...)
		case "image":
			lines = append(lines, clipLine(colors.muted.Render(singleLine(imageLabel(block.MIMEType))), width))
		default:
			if block.Text != "" {
				if block.Type == "text" && renderText != nil {
					lines = append(lines, renderText(block.Text)...)
				} else {
					lines = append(lines, wrapText(block.Text, width, style)...)
				}
			}
		}
	}
	return lines
}

func section(title string, lines []string, width int, heading lipgloss.Style) []string {
	return append(append([]string{clipLine(heading.Render(singleLine(title)), width)}, lines...), "")
}

func wrapText(text string, width int, style lipgloss.Style) []string {
	var plain markdownText
	plain.write(safeText(text), &style)
	return plain.wrap(max(1, width), true)
}

func clipLine(text string, width int) string {
	return ansi.Truncate(text, max(1, width), "…")
}

func singleLine(text string) string {
	return strings.Join(strings.Fields(safeText(text)), " ")
}
