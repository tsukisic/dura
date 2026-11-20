package tui

import (
	"image/color"
	"maps"
	"slices"
	"strconv"
	"strings"

	"charm.land/bubbles/v2/key"
	"charm.land/bubbles/v2/textarea"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/tsukisic/gopi/internal/preferences"
)

type palette struct {
	heading, muted, active, text, user, thinking, tool lipgloss.Style
	success, warning, failure, border, toolTitle, link lipgloss.Style
}

func themePalette(values map[string]string) palette {
	foreground := func(style lipgloss.Style, roles ...string) lipgloss.Style {
		for _, role := range roles {
			if value := themeColor(values[role]); value != nil {
				return style.Foreground(value)
			}
		}
		return style
	}
	plain := lipgloss.NewStyle()
	return palette{
		heading:   foreground(plain.Bold(true), "accent", "text"),
		muted:     foreground(plain, "muted", "text"),
		active:    foreground(plain.Reverse(true), "accent", "text"),
		text:      foreground(plain, "text"),
		user:      userBandStyle(foreground(plain, "userMessageText", "text"), themeColor(values["userMessageBg"])),
		thinking:  foreground(plain, "thinkingText", "muted", "text"),
		tool:      foreground(plain, "toolOutput", "muted", "text"),
		link:      foreground(plain.Foreground(lipgloss.Color("12")), "mdLink"),
		toolTitle: foreground(plain, "toolTitle", "toolTitleText", "text"),
		success:   foreground(plain.Foreground(lipgloss.Color("2")), "success"),
		warning:   foreground(plain.Foreground(lipgloss.Color("3")), "warning"),
		failure:   foreground(plain.Foreground(lipgloss.Color("1")), "error"),
		border:    foreground(plain, "borderMuted", "border", "muted"),
	}
}

func userBandStyle(style lipgloss.Style, background color.Color) lipgloss.Style {
	const dark = "#22252a"
	const light = "#edeef0"
	foreground := style.GetForeground()
	_, unset := foreground.(lipgloss.NoColor)
	if background == nil {
		background = lipgloss.Color(dark)
		if !unset && darkColor(foreground) {
			background = lipgloss.Color(light)
		}
	}
	if unset {
		text := dark
		if darkColor(background) {
			text = light
		}
		style = style.Foreground(lipgloss.Color(text))
	}
	return style.Background(background)
}

func darkColor(value color.Color) bool {
	r, g, b, _ := value.RGBA()
	return (299*r+587*g+114*b)/1000 < 0x8000
}

func themeColor(value string) color.Color {
	if strings.HasPrefix(value, "#") && (len(value) == 7 || len(value) == 4) {
		if _, err := strconv.ParseUint(value[1:], 16, 32); err == nil {
			return lipgloss.Color(value)
		}
	}
	if _, err := strconv.ParseUint(value, 10, 8); err == nil {
		return lipgloss.Color(value)
	}
	return nil
}

// Hosts supply resolved theme colors as hex or xterm palette numbers. Binding
// values use Bubble Tea key names and Pi's action identifiers.
func (m *model) loadConfig() {
	m.themes = make(map[string]map[string]string)
	m.defaultColors = make(map[string]string)
	m.bindings = make(map[string]string)
	for _, commands := range m.commands {
		if theme, ok := commands.(interface{ ThemeColors() map[string]string }); ok {
			maps.Copy(m.defaultColors, theme.ThemeColors())
		}
		if themes, ok := commands.(interface {
			Themes() map[string]map[string]string
		}); ok {
			maps.Copy(m.themes, themes.Themes())
		}
		if bindings, ok := commands.(interface{ Keybindings() map[string]string }); ok {
			maps.Copy(m.bindings, bindings.Keybindings())
		}
	}
	if host := m.preferenceHost(); host != nil {
		m.theme = host.Preferences().Theme
	} else if _, found := m.themes[m.theme]; !found {
		m.theme = ""
	}
	m.applyTheme()
	m.bindKeys()
}

// Defaults cover interface roles. The terminal owns the main text and background.
func (m *model) resolveTheme() map[string]string {
	var colors map[string]string
	if m.lightBackground {
		colors = map[string]string{
			"accent": "#275d76", "muted": "#59646c", "borderMuted": "#9ca9af",
			"userMessageText": "#26363e", "userMessageBg": "#e6eef1",
			"mdLink": "#3376a1", "toolTitle": "#735c42", "toolOutput": "#5c696f", "thinkingText": "#6a527b",
			"success": "#267249", "warning": "#85590e", "error": "#b83240",
		}
	} else {
		colors = map[string]string{
			"accent": "#8ec2d6", "muted": "#9da7ae", "borderMuted": "#56646d",
			"userMessageText": "#e2ecf1", "userMessageBg": "#29343c",
			"mdLink": "#7bb3da", "toolTitle": "#c2b195", "toolOutput": "#929fa7", "thinkingText": "#b7a8c8",
			"success": "#85c8a0", "warning": "#e4b875", "error": "#f08c92",
		}
	}
	selected := m.defaultColors
	if theme, found := m.themes[m.theme]; found && m.theme != preferences.DefaultTheme {
		selected = theme
	}
	maps.Copy(colors, selected)
	return colors
}

func (m *model) applyTheme() {
	colors := m.resolveTheme()
	m.resolvedColors = colors
	m.invalidateExtensionRenders()
	m.colors = themePalette(colors)
	styles := m.editor.Styles()
	styles.Focused.Text = m.colors.text
	styles.Focused.Prompt = m.colors.heading
	styles.Focused.Placeholder = m.colors.muted
	styles.Cursor.Color = themeColor(colors["accent"])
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
	{"app.model.cycleForward", []string{"ctrl+p"}},
	{"app.model.cycleBackward", []string{"ctrl+shift+p", "alt+p"}},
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

func (m *model) showThemes(back func(), save func(string) bool) {
	p := &panel{title: "Theme", back: back}
	choose := func(name string) panelItem {
		label := name
		if label == "" {
			label = "Default"
			if save == nil {
				label = "Configured theme"
			}
		}
		if name == m.theme || name == "" && m.theme == preferences.DefaultTheme {
			label += " [current]"
			p.index = len(p.items)
		}
		return panelItem{label: label, action: func() tea.Cmd {
			if save != nil {
				selected := name
				if selected == "" {
					selected = preferences.DefaultTheme
				}
				if !save(selected) {
					return nil
				}
				m.loadConfig()
			} else {
				m.theme = name
				m.applyTheme()
			}
			back()
			return nil
		}}
	}
	p.items = append(p.items, choose(""))
	for _, name := range slices.Sorted(maps.Keys(m.themes)) {
		if save == nil || name != preferences.DefaultTheme {
			p.items = append(p.items, choose(name))
		}
	}
	m.openPanel(p)
}
