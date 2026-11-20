package tui

import (
	"fmt"
	"slices"
	"strings"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/session"
)

type panel struct {
	title      string
	items      []panelItem
	index      int
	offset     int
	height     int
	input      *textinput.Model
	filter     func(string) []panelItem
	empty      string
	back       func()
	submitText func(string) tea.Cmd
	key        func(string) (tea.Cmd, bool)
	keyHint    string
	anchored   bool
	drawHeight int
}

type panelItem struct {
	label  string
	text   string
	action func() tea.Cmd
}

func (p *panel) setHeight(height int) {
	p.height = max(1, height-p.headingHeight())
	p.offset = min(p.offset, max(0, len(p.items)-p.height))
	if p.index < p.offset {
		p.offset = p.index
	}
	if p.index >= p.offset+p.height {
		p.offset = p.index - p.height + 1
	}
}

func (p *panel) headingHeight() int {
	if p.input != nil && !p.anchored {
		return 2
	}
	return 1
}

func (p *panel) move(delta int) {
	p.index = min(max(0, len(p.items)-1), max(0, p.index+delta))
	p.setHeight(p.height + p.headingHeight())
}

func (p *panel) render(width, height int, colors palette) string {
	if height <= 0 {
		return ""
	}
	lines := []string{clipLine(colors.heading.Render(p.title), width)}
	if p.input != nil && !p.anchored && height > 1 {
		lines = append(lines, clipLine(p.input.View(), width))
	}
	if p.filter != nil && len(p.items) == 0 && height > p.headingHeight() {
		empty := p.empty
		if empty == "" {
			empty = "No matching models"
		}
		lines = append(lines, clipLine(colors.muted.Render(empty), width))
	}
	end := min(len(p.items), p.offset+height-p.headingHeight())
	for i := p.offset; i < end; i++ {
		line := colors.text.Render("  " + p.items[i].label)
		if i == p.index {
			line = colors.active.Render("❯ " + p.items[i].label)
		}
		lines = append(lines, clipLine(line, width))
	}
	for len(lines) < height {
		lines = append(lines, "")
	}
	return strings.Join(lines, "\n")
}

func (p *panel) hint() string {
	switch {
	case p.keyHint != "":
		return p.keyHint
	case p.title == "Session tree":
		return "↑/↓ navigate  Enter select branch  Ctrl+X copy  Esc back"
	case p.filter != nil:
		return "↑/↓ navigate  Enter select  Esc back"
	case p.submitText != nil:
		return "Enter summarize  Esc back"
	case p.input != nil:
		return "Enter set model  Esc back"
	case p.title == "Fork session":
		return "↑/↓ navigate  Enter fork  Ctrl+X copy  Esc back"
	case p.title == "Summarize branch?":
		return "↑/↓ navigate  Enter select  Esc back"
	case p.title == "Theme":
		return "↑/↓ navigate  Enter choose  Esc back"
	case p.title == "Settings":
		return "↑/↓ navigate  Enter toggle  Esc back"
	default:
		return "↑/↓ scroll  Esc back"
	}
}

func (p *panel) update(msg tea.Msg) tea.Cmd {
	if p.input == nil {
		return nil
	}
	before := p.input.Value()
	input, cmd := p.input.Update(msg)
	p.input = &input
	if p.filter != nil && before != input.Value() {
		p.index, p.offset = 0, 0
		p.items = p.filter(input.Value())
		p.setHeight(p.height + p.headingHeight())
	}
	return cmd
}

func (m *model) openPanel(p *panel) {
	m.panel = p
	m.layout()
}

func (m *model) panelKey(msg tea.KeyPressMsg) tea.Cmd {
	p := m.panel
	key := normalizeKey(msg.Keystroke())
	if slices.Contains(m.configuredKeys("tui.select.cancel", "esc", "ctrl+c"), key) {
		m.panel = nil
		if p.back != nil {
			p.back()
		}
		m.layout()
		return nil
	}
	if p.key != nil {
		if cmd, handled := p.key(key); handled {
			return cmd
		}
	}
	if p.input != nil && p.filter == nil {
		if slices.Contains(m.configuredKeys("tui.select.confirm", "enter", "ctrl+m"), key) {
			if p.submitText != nil {
				cmd := p.submitText(p.input.Value())
				m.layout()
				return cmd
			}
			m.panel = nil
			m.layout()
			return m.setModel(strings.TrimSpace(p.input.Value()))
		}
		return p.update(msg)
	}
	confirm := []string{"enter", "ctrl+m"}
	if p.input == nil {
		confirm = append(confirm, "space")
	}
	switch {
	case slices.Contains(m.configuredKeys("tui.select.up", "up"), key):
		p.move(-1)
	case slices.Contains(m.configuredKeys("tui.select.down", "down"), key):
		p.move(1)
	case slices.Contains(m.configuredKeys("tui.select.pageUp", "pgup"), key):
		p.move(-p.height)
	case slices.Contains(m.configuredKeys("tui.select.pageDown", "pgdown"), key):
		p.move(p.height)
	case key == "ctrl+home" || p.input == nil && key == "home":
		p.move(-len(p.items))
	case key == "ctrl+end" || p.input == nil && key == "end":
		p.move(len(p.items))
	case slices.Contains(m.configuredKeys("tui.select.confirm", confirm...), key):
		if len(p.items) > 0 && p.items[p.index].action != nil {
			cmd := p.items[p.index].action()
			m.layout()
			return cmd
		}
	case m.actions[key] == "app.message.copy":
		if len(p.items) > 0 && (p.title == "Session tree" || p.title == "Fork session") {
			return m.copy(p.items[p.index].text)
		}
	default:
		return p.update(msg)
	}
	return nil
}

func (m *model) showHelp() {
	var lines []string
	add := func(action, description string) {
		if key := m.shortcutLabel(action); key != "" {
			lines = append(lines, fmt.Sprintf("%-18s %s", key, description))
		}
	}
	add("tui.input.submit", "Send, or steer an active turn")
	add("app.message.followUp", "Queue a follow-up")
	for _, key := range m.configuredKeys("tui.input.newLine", "shift+enter", "ctrl+j") {
		lines = append(lines, fmt.Sprintf("%-18s Insert a newline", key))
	}
	add("app.interrupt", "Cancel active work or close suggestions")
	add("app.clear", "Copy selection, cancel, clear, or quit")
	add("app.exit", "Quit when the editor is empty")
	add("tui.altScreen.pageUp", "Scroll transcript up")
	add("tui.altScreen.pageDown", "Scroll transcript down")
	add("tui.altScreen.bottom", "Follow new transcript output")
	add("tui.editor.historyPrevious", "Previous input history")
	add("app.message.copy", "Copy selection or latest assistant reply")
	add("app.tools.expand", "Toggle tool details")
	add("app.thinking.toggle", "Toggle thinking")
	add("tui.input.tab", "Complete the current input")
	add("app.clipboard.pasteImage", "Paste text, files, or an image")
	if m.modelHost() != nil {
		add("app.model.cycleForward", "Next model")
		add("app.model.cycleBackward", "Previous model")
		add("app.thinking.cycle", "Cycle thinking level")
	}
	lines = append(lines, "/tree              Browse conversation history", "/settings          Display settings", "/quit              Exit GoPi")
	if m.canSetModel() {
		lines = append(lines, "/model [id]      Switch model")
		add("app.model.select", "Open the model selector")
	}
	if _, ok := m.convo.(sdk.Compactor); ok {
		lines = append(lines, "/compact [keep]  Summarize earlier conversation")
	}
	if m.savedSessionHost() != nil {
		lines = append(lines, "/resume          Open a saved session")
	} else if _, ok := m.convo.(sdk.Resumer); ok {
		lines = append(lines, "/resume          Continue interrupted conversation")
	}
	keys := make(map[string]bool)
	for _, scope := range m.extensionUI.scopes {
		if scope.config == nil || !scope.alive() {
			continue
		}
		for _, shortcut := range scope.config.Request.Config.Shortcuts {
			if m.actions[shortcut.Key] == "" && !keys[shortcut.Key] {
				keys[shortcut.Key] = true
				lines = append(lines, fmt.Sprintf("%-18s %s", shortcut.Key, singleLine(shortcut.Description)))
			}
		}
	}
	names := make(map[string]bool)
	for _, commands := range m.commands {
		if commands == nil {
			continue
		}
		for _, name := range commands.Names() {
			if !names[name] {
				lines = append(lines, "/"+singleLine(name))
				names[name] = true
			}
		}
	}
	p := &panel{title: "Help"}
	for _, line := range lines {
		p.items = append(p.items, panelItem{label: line})
	}
	m.openPanel(p)
}

func (m *model) showSettings() {
	p := &panel{title: "Settings"}
	for _, option := range []struct {
		name  string
		value *bool
	}{
		{"Tool details", &m.tools},
		{"Thinking", &m.thinking},
		{"Follow new output", &m.following},
	} {
		p.items = append(p.items, panelItem{
			label: settingLabel(option.name, *option.value),
			action: func() tea.Cmd {
				*option.value = !*option.value
				p.items[p.index].label = settingLabel(option.name, *option.value)
				m.refresh()
				return nil
			},
		})
	}
	if len(m.themes) > 0 {
		label := "Theme  Configured theme"
		if m.theme != "" {
			label = "Theme  " + singleLine(m.theme)
		}
		p.items = append(p.items, panelItem{label: label, action: func() tea.Cmd { m.showThemes(); return nil }})
	}
	m.openPanel(p)
}

func settingLabel(name string, enabled bool) string {
	if enabled {
		return "[on]   " + name
	}
	return "[off]  " + name
}

func (m *model) selectPanelItem(y int) tea.Cmd {
	p := m.panel
	if p.anchored {
		y -= m.viewport.Height()
	}
	firstRow := p.headingHeight()
	index := p.offset + y - firstRow
	if y < firstRow || y >= p.drawHeight || index >= len(p.items) {
		return nil
	}
	if index == p.index && p.items[index].action != nil {
		return p.items[index].action()
	}
	p.move(index - p.index)
	return nil
}

func (m *model) loadHistory() {
	m.transcript = newTranscript()
	m.contextUsed = int64(session.EstimateInputTokens(agent.Request{Messages: m.convo.Messages()}))
	m.invalidateExtensionRenders()
	if history, ok := m.convo.(treeConversation); ok {
		entries := history.Entries()
		head := history.Head()
		branch := activeBranch(entries, head)
		if head == "" || len(branch) > 0 {
			for _, entry := range branch {
				if entry.Message != nil {
					m.transcript.completeWithPreview(entry.ID, *entry.Message, entry.ToolPreview)
				} else if entry.BranchSummary != nil {
					m.transcript.appendMessage(entry.ID, entry.BranchSummary.Message(), "Branch summary")
				} else if entry.Compaction != nil {
					m.transcript.appendMessage(entry.ID, compactMessage(entry.Compaction.Summary), "Compaction")
				}
			}
			return
		}
	}
	for _, message := range m.convo.Messages() {
		m.transcript.complete("", message)
	}
}

func activeBranch(entries []sessionEntry, head string) []sessionEntry {
	var branch []sessionEntry
	for i := len(entries) - 1; i >= 0 && head != ""; i-- {
		if entries[i].ID == head {
			branch = append(branch, entries[i])
			head = entries[i].ParentID
		}
	}
	slices.Reverse(branch)
	return branch
}
