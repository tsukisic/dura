package tui

import (
	"strconv"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/internal/preferences"
	"github.com/tsukisic/gopi/session"
)

type preferenceHost interface {
	Preferences() preferences.Values
	PreferenceOverride(key string) string
	SavePreference(key string, value any) error
}

func (m *model) preferenceHost() preferenceHost {
	for _, commands := range m.commands {
		if host, ok := commands.(preferenceHost); ok {
			return host
		}
	}
	return nil
}

func (m *model) loadPreferences() {
	if host := m.preferenceHost(); host != nil {
		settings := host.Preferences()
		m.thinking = settings.ShowThinking
		m.tools = settings.ExpandTools
		m.autocompleteMaxVisible = settings.AutocompleteMaxVisible
	}
}

func (m *model) addBasicSettings(p *panel) {
	host := m.preferenceHost()
	returnToSettings := func() {
		m.showSettings()
		m.panel.move(p.index)
	}
	save := func(key string, value any) bool {
		if host != nil {
			if err := host.SavePreference(key, value); err != nil {
				m.notice = "Could not save setting: " + err.Error()
				return false
			}
		}
		m.notice = ""
		return true
	}
	add := func(key, label string, action func()) {
		item := panelItem{label: label, action: func() tea.Cmd { action(); return nil }}
		if host != nil {
			if source := host.PreferenceOverride(key); source != "" {
				item.label += "  (" + source + ")"
				item.action = nil
			}
		}
		p.items = append(p.items, item)
	}
	add(preferences.ExpandTools, settingLabel("Tool details", m.tools), func() {
		if save(preferences.ExpandTools, !m.tools) {
			m.tools = !m.tools
			m.invalidateExtensionRenders()
			m.refresh()
			returnToSettings()
		}
	})
	add(preferences.ShowThinking, settingLabel("Thinking", m.thinking), func() {
		if save(preferences.ShowThinking, !m.thinking) {
			m.thinking = !m.thinking
			m.refresh()
			returnToSettings()
		}
	})
	if len(m.themes) > 0 {
		theme := singleLine(m.theme)
		var saveTheme func(string) bool
		if host != nil {
			saveTheme = func(name string) bool { return save(preferences.Theme, name) }
		}
		switch theme {
		case preferences.DefaultTheme:
			theme = "Default"
		case "":
			theme = "Configured theme"
		}
		add(preferences.Theme, "Theme  "+theme, func() { m.showThemes(returnToSettings, saveTheme) })
	}
	if host == nil {
		return
	}
	settings := host.Preferences()
	add(preferences.TUIMode, "TUI mode (next launch)  "+settings.TUIMode, func() {
		next := preferences.Regular
		if settings.TUIMode == preferences.Regular {
			next = preferences.Fullscreen
		}
		if save(preferences.TUIMode, next) {
			returnToSettings()
		}
	})
	add(preferences.AutocompleteMaxVisible, "Autocomplete rows  "+strconv.Itoa(m.autocompleteMaxVisible), func() {
		input := newPanelInput("Number of rows")
		input.SetValue(strconv.Itoa(m.autocompleteMaxVisible))
		m.openPanel(&panel{
			title: "Autocomplete rows", input: &input, back: returnToSettings, keyHint: "Enter save  Esc back",
			submitText: func(text string) tea.Cmd {
				count, err := strconv.Atoi(strings.TrimSpace(text))
				if err != nil || count < 1 {
					m.notice = "Enter a positive number of rows"
				} else if save(preferences.AutocompleteMaxVisible, count) {
					m.autocompleteMaxVisible = count
					returnToSettings()
				}
				return nil
			},
		})
	})
	for _, queue := range []struct{ key, label, mode string }{
		{preferences.SteeringMode, "Steering queue", settings.SteeringMode},
		{preferences.FollowUpMode, "Follow-up queue", settings.FollowUpMode},
	} {
		add(queue.key, queue.label+"  "+queue.mode, func() {
			next := session.QueueAll
			if queue.mode == session.QueueAll {
				next = session.QueueOne
			}
			if save(queue.key, next) {
				returnToSettings()
			}
		})
	}
	add(preferences.AutoCompaction, settingLabel("Automatic compaction", settings.AutoCompaction), func() {
		if save(preferences.AutoCompaction, !settings.AutoCompaction) {
			returnToSettings()
		}
	})
}
