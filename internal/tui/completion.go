package tui

import (
	"context"
	"slices"
	"strings"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/internal/autocomplete"
	"github.com/tsukisic/gopi/sdk"
)

type completion struct {
	items     []sdk.UIAutocompleteItem
	index     int
	snapshot  completionSnapshot
	providers []*sdk.UICall
}

type completionSnapshot struct {
	revision uint64
	cursor   int
}

type completionRun struct {
	snapshot completionSnapshot
	cancel   context.CancelFunc
}

type completionDone struct {
	run       *completionRun
	items     []sdk.UIAutocompleteItem
	providers []*sdk.UICall
	err       error
}

type extensionAutocompleteReset struct{ scope string }

const completionRows = 6

func (m *model) completingSlash() bool {
	_, slash := autocomplete.SlashPrefix(m.editor.Value())
	return slash
}

func (m *model) autocompleteSnapshot() completionSnapshot {
	return completionSnapshot{revision: m.editorRevision, cursor: m.editorOffset()}
}

func (m *model) cancelAutocomplete() {
	if m.completing != nil {
		m.completing.cancel()
		m.completing = nil
	}
}

func (m *model) suggest(force bool) tea.Cmd {
	m.cancelAutocomplete()
	m.completion = nil
	if m.panel != nil || m.extensionUI.current() != nil {
		return nil
	}
	snapshot := m.autocompleteSnapshot()
	input := sdk.UIAutocompleteInput{Draft: m.editor.Value(), Cursor: snapshot.cursor, Force: force}
	base := autocomplete.Builtin(input, m.convo, m.commands)
	if len(base) != 0 {
		m.completion = &completion{items: base, snapshot: snapshot}
	}
	var providers []*sdk.UICall
	for _, call := range m.extensionUI.autocompleteProviders {
		if call.HasAutocomplete() {
			providers = append(providers, call)
		}
	}
	if len(providers) == 0 || !sdk.AutocompleteActive(input, base, providers) {
		return nil
	}
	ctx, cancel := context.WithCancel(m.ctx)
	run := &completionRun{snapshot: snapshot, cancel: cancel}
	m.completing = run
	return func() tea.Msg {
		items, err := sdk.CompleteAutocomplete(ctx, input, base, providers)
		return completionDone{run: run, items: items, providers: providers, err: err}
	}
}

func (m *model) finishAutocomplete(done completionDone) {
	if m.completing != done.run {
		return
	}
	m.cancelAutocomplete()
	if done.err != nil || m.autocompleteSnapshot() != done.run.snapshot || m.panel != nil || m.extensionUI.current() != nil {
		return
	}
	c := &completion{items: done.items, snapshot: done.run.snapshot, providers: done.providers}
	if c.available() {
		if previous := m.completion; m.completingSlash() && previous.available() && previous.index != 0 {
			selected := previous.items[previous.index]
			if index := slices.IndexFunc(c.items, func(item sdk.UIAutocompleteItem) bool {
				return item.Value == selected.Value && item.Label == selected.Label
			}); index >= 0 {
				c.index = index
			}
		}
		m.completion = c
	} else if len(done.items) == 0 {
		m.completion = nil
	}
}

func (m *model) configureAutocomplete(call *sdk.UICall) tea.Cmd {
	scope := call.Request.Scope
	providers := &m.extensionUI.autocompleteProviders
	index := slices.IndexFunc(*providers, func(previous *sdk.UICall) bool { return previous.Request.Scope == scope })
	if !call.HasAutocomplete() {
		return m.removeAutocomplete(scope)
	}
	if index < 0 {
		*providers = append(*providers, call)
	} else {
		(*providers)[index] = call
	}
	return m.refreshAutocomplete()
}

func (m *model) removeAutocomplete(scope string) tea.Cmd {
	providers := &m.extensionUI.autocompleteProviders
	index := slices.IndexFunc(*providers, func(call *sdk.UICall) bool { return call.Request.Scope == scope })
	if index < 0 {
		return nil
	}
	*providers = slices.Delete(*providers, index, index+1)
	return m.refreshAutocomplete()
}

func (m *model) refreshAutocomplete() tea.Cmd {
	if m.completing == nil && m.completion == nil {
		return nil
	}
	return m.suggest(false)
}

func (c *completion) available() bool {
	if c == nil || len(c.items) == 0 {
		return false
	}
	for _, call := range c.providers {
		if !call.HasAutocomplete() {
			return false
		}
	}
	return true
}

func (m *model) discardStaleAutocomplete() {
	if m.completion == nil && m.completing == nil {
		return
	}
	now := m.autocompleteSnapshot()
	blocked := m.panel != nil || m.extensionUI.current() != nil
	if m.completing != nil && (blocked || m.completing.snapshot != now) {
		m.cancelAutocomplete()
	}
	if m.completion != nil && (blocked || m.completion.snapshot != now) {
		m.completion = nil
	}
}

func (m *model) applyCompletion(c *completion, executeSlash bool) tea.Cmd {
	m.cancelAutocomplete()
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
	// Textarea columns count runes, while the process protocol uses byte offsets.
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
		return m.suggest(false)
	}
	return nil
}

func (m *model) runCompletedSlash(value, text string) (tea.Cmd, bool) {
	name, slash := autocomplete.SlashPrefix(value)
	if !slash || name == "" || strings.TrimSpace(text) != value {
		return nil, false
	}
	if _, resource := m.expandPrompt(text); resource {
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

func (c *completion) render(body string, width, height int, colors palette) string {
	count := min(height, completionRows, len(c.items))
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
