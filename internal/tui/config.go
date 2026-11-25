package tui

import (
	"image/color"
	"maps"
	"strings"

	"charm.land/bubbles/v2/key"
	"charm.land/bubbles/v2/textarea"
	"charm.land/lipgloss/v2"
)

type palette struct {
	heading, muted, active, text, user, thinking, tool lipgloss.Style
	success, warning, failure, border, toolTitle, link lipgloss.Style
}

// The terminal owns the main text and background. Interface accents and the
// user message band have fixed colors for light and dark terminal backgrounds.
func terminalPalette(lightBackground bool) palette {
	colorFor := func(dark, light string) color.Color {
		if lightBackground {
			return lipgloss.Color(light)
		}
		return lipgloss.Color(dark)
	}
	plain := lipgloss.NewStyle()
	accent := plain.Foreground(colorFor("#8ec2d6", "#275d76"))
	user := plain.Foreground(colorFor("#e2ecf1", "#26363e")).
		Background(colorFor("#29343c", "#e6eef1"))
	return palette{
		heading:   accent.Bold(true),
		muted:     plain.Foreground(colorFor("#9da7ae", "#59646c")),
		active:    accent.Reverse(true),
		text:      plain,
		user:      user,
		thinking:  plain.Foreground(colorFor("#b7a8c8", "#6a527b")),
		tool:      plain.Foreground(colorFor("#929fa7", "#5c696f")),
		link:      plain.Foreground(colorFor("#7bb3da", "#3376a1")),
		toolTitle: plain.Foreground(colorFor("#c2b195", "#735c42")),
		success:   plain.Foreground(colorFor("#85c8a0", "#267249")),
		warning:   plain.Foreground(colorFor("#e4b875", "#85590e")),
		failure:   plain.Foreground(colorFor("#f08c92", "#b83240")),
		border:    plain.Foreground(colorFor("#56646d", "#9ca9af")),
	}
}

// Binding values use Bubble Tea key names and Pi's action identifiers.
func (m *model) loadBindings() {
	m.bindings = make(map[string]string)
	for _, commands := range m.commands {
		if bindings, ok := commands.(interface{ Keybindings() map[string]string }); ok {
			maps.Copy(m.bindings, bindings.Keybindings())
		}
	}
	m.bindKeys()
}

func (m *model) applyPalette() {
	m.colors = terminalPalette(m.lightBackground)
	styles := m.editor.Styles()
	styles.Focused.Text = m.colors.text
	styles.Focused.Prompt = m.colors.heading
	styles.Focused.Placeholder = m.colors.muted
	styles.Cursor.Color = m.colors.heading.GetForeground()
	m.editor.SetStyles(styles)
	m.refresh()
}

type shortcut struct {
	name string
	keys []string
}

var shortcuts = []shortcut{
	{"tui.input.submit", []string{"enter", "ctrl+m"}},
	{"app.message.followUp", []string{"alt+enter", "ctrl+q"}},
	{"app.interrupt", []string{"esc"}},
	{"app.clear", []string{"ctrl+c"}},
	{"app.exit", []string{"ctrl+d"}},
	{"app.message.copy", []string{"ctrl+x", "ctrl+shift+c"}},
	{"app.model.select", []string{"ctrl+l"}},
	{"app.thinking.cycle", []string{"shift+tab"}},
	{"app.clipboard.pasteImage", []string{"ctrl+v"}},
	{"app.tools.expand", []string{"ctrl+o"}},
	{"app.thinking.toggle", []string{"ctrl+t"}},
	{"tui.altScreen.pageUp", []string{"pgup", "ctrl+pgup"}},
	{"tui.altScreen.pageDown", []string{"pgdown", "ctrl+pgdown"}},
	{"tui.altScreen.top", []string{"ctrl+home"}},
	{"tui.altScreen.bottom", []string{"ctrl+end"}},
	{"tui.altScreen.search", []string{"ctrl+f", "ctrl+shift+f"}},
	{"tui.altScreen.previousUserMessage", []string{"ctrl+up"}},
	{"tui.altScreen.nextUserMessage", []string{"ctrl+down"}},
	{"tui.editor.historyPrevious", []string{"alt+up"}},
	{"tui.editor.historyNext", []string{"alt+down"}},
	{"tui.input.tab", []string{"tab"}},
	{"app.session.tree", nil},
	{"app.session.fork", nil},
}

func (m *model) configuredKeys(action string, defaults ...string) []string {
	value, configured := m.bindings[action]
	if !configured {
		return defaults
	}
	var keys []string
	for key := range strings.SplitSeq(value, ",") {
		if key = normalizeKey(key); key != "" {
			keys = append(keys, key)
		}
	}
	return keys
}

func normalizeKey(key string) string {
	key = strings.ToLower(strings.TrimSpace(key))
	return strings.NewReplacer("escape", "esc", "return", "enter", "pageup", "pgup", "pagedown", "pgdown").Replace(key)
}

func (m *model) shortcutLabel(action string) string {
	for _, shortcut := range shortcuts {
		if shortcut.name == action {
			for _, key := range m.configuredKeys(action, shortcut.keys...) {
				if m.actions[key] == action {
					return key
				}
			}
			break
		}
	}
	return ""
}

func (m *model) bindKeys() {
	m.actions = make(map[string]string)
	for _, action := range shortcuts {
		for _, key := range m.configuredKeys(action.name, action.keys...) {
			if _, exists := m.actions[key]; !exists {
				m.actions[key] = action.name
			}
		}
	}
	for _, action := range shortcuts {
		if _, configured := m.bindings[action.name]; configured {
			for _, key := range m.configuredKeys(action.name) {
				m.actions[key] = action.name
			}
		}
	}
	m.editor.KeyMap = textarea.DefaultKeyMap()
	m.editor.KeyMap.InsertNewline.SetKeys(m.configuredKeys("tui.input.newLine", "shift+enter", "ctrl+j")...)
	for action, binding := range map[string]*key.Binding{
		"tui.editor.cursorUp":           &m.editor.KeyMap.LinePrevious,
		"tui.editor.cursorDown":         &m.editor.KeyMap.LineNext,
		"tui.editor.cursorLeft":         &m.editor.KeyMap.CharacterBackward,
		"tui.editor.cursorRight":        &m.editor.KeyMap.CharacterForward,
		"tui.editor.cursorWordLeft":     &m.editor.KeyMap.WordBackward,
		"tui.editor.cursorWordRight":    &m.editor.KeyMap.WordForward,
		"tui.editor.cursorLineStart":    &m.editor.KeyMap.LineStart,
		"tui.editor.cursorLineEnd":      &m.editor.KeyMap.LineEnd,
		"tui.editor.deleteCharBackward": &m.editor.KeyMap.DeleteCharacterBackward,
		"tui.editor.deleteCharForward":  &m.editor.KeyMap.DeleteCharacterForward,
		"tui.editor.deleteWordBackward": &m.editor.KeyMap.DeleteWordBackward,
		"tui.editor.deleteWordForward":  &m.editor.KeyMap.DeleteWordForward,
		"tui.editor.deleteToLineStart":  &m.editor.KeyMap.DeleteBeforeCursor,
		"tui.editor.deleteToLineEnd":    &m.editor.KeyMap.DeleteAfterCursor,
	} {
		binding.SetKeys(m.configuredKeys(action, binding.Keys()...)...)
	}
}
