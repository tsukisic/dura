package tui

import (
	"strings"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/dura/internal/autocomplete"
)

type completion struct {
	items    []autocomplete.Item
	index    int
	snapshot completionSnapshot
}

type completionSnapshot struct {
	revision uint64
	cursor   int
}

func (m *model) completingSlash() bool {
	_, slash := autocomplete.SlashPrefix(m.editor.Value())
	return slash
}

func (m *model) autocompleteSnapshot() completionSnapshot {
	return completionSnapshot{revision: m.editorRevision, cursor: m.editorOffset()}
}

func (m *model) suggest(force bool) {
	m.completion = nil
	if m.panel != nil || m.currentDialog() != nil {
		return
	}
	snapshot := m.autocompleteSnapshot()
	input := autocomplete.Input{Draft: m.editor.Value(), Cursor: snapshot.cursor, Force: force}
	if items := autocomplete.Builtin(input, m.convo, m.commands); len(items) != 0 {
		m.completion = &completion{items: items, snapshot: snapshot}
	}
}

func (c *completion) available() bool {
	return c != nil && len(c.items) != 0
}

func (m *model) discardStaleAutocomplete() {
	if m.completion != nil && (m.panel != nil || m.currentDialog() != nil || m.completion.snapshot != m.autocompleteSnapshot()) {
		m.completion = nil
	}
}

func (m *model) applyCompletion(c *completion, executeSlash bool) tea.Cmd {
	m.completion = nil
	if !c.available() || c.snapshot != m.autocompleteSnapshot() {
		return nil
	}
	item := c.items[c.index]
	text, cursor, err := item.Edit.Apply(m.editor.Value())
	if err != nil {
		return nil
	}
	if executeSlash && !item.Continue && m.bash == nil {
		if cmd, handled := m.runCompletedSlash(item.Value, text); handled {
			return cmd
		}
	}
	m.editorRevision++
	m.editor.SetValue(text)
	m.editor.MoveToEnd()
	// Textarea columns count runes, while completion edits use byte offsets.
	before := text[:cursor]
	row := strings.Count(before, "\n")
	col := utf8.RuneCountInString(before[strings.LastIndexByte(before, '\n')+1:])
	for m.editor.Line() > row {
		m.editor.CursorStart()
		m.editor.CursorUp()
	}
	m.editor.SetCursorColumn(col)
	m.resetHistoryNavigation()
	m.layout()
	if item.Continue {
		m.suggest(false)
	}
	return nil
}

func (m *model) runCompletedSlash(value, text string) (tea.Cmd, bool) {
	name, slash := autocomplete.SlashPrefix(value)
	if !slash || name == "" || strings.TrimSpace(text) != value {
		return nil, false
	}
	if _, resource := m.expandSkill(text); resource {
		return nil, false
	}
	commands := m.hostCommand(name)
	if commands != nil {
		runner, ok := commands.(interface{ CanRunWithoutArgs(string) bool })
		if !ok || !runner.CanRunWithoutArgs(name) {
			return nil, false
		}
	}
	return m.runSlash(value, name, "", commands)
}

func (c *completion) render(body string, width, height, maxVisible int, colors palette) string {
	count := min(height, maxVisible, len(c.items))
	if count <= 0 {
		return body
	}
	lines := strings.Split(body, "\n")
	for len(lines) < height {
		lines = append(lines, "")
	}
	start := min(c.index, len(c.items)-count)
	for i, item := range c.items[start : start+count] {
		label := singleLine(item.Label)
		if item.Description != "" {
			label += "  " + singleLine(item.Description)
		}
		line := colors.text.Render("  " + label)
		if start+i == c.index {
			line = colors.active.Render("❯ " + label)
		}
		lines[height-count+i] = clipLine(line, width)
	}
	return strings.Join(lines, "\n")
}
