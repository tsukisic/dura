package tui

import (
	"path/filepath"
	"strings"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/sdk"
)

type savedSessionHost interface {
	sdk.Commands
	SavedSessions() ([]sdk.SavedSession, error)
}

func (m *model) savedSessionHost() savedSessionHost {
	for _, commands := range m.commands {
		if host, ok := commands.(savedSessionHost); ok {
			return host
		}
	}
	return nil
}

func (m *model) showResume() tea.Cmd {
	host := m.savedSessionHost()
	if host == nil {
		return m.resume()
	}
	if m.busy() || m.hostCancel != nil || m.bash != nil {
		m.notice = "Wait for the current work to finish before resuming a session"
		return nil
	}
	sessions, err := host.SavedSessions()
	if err != nil {
		m.notice = err.Error()
		return nil
	}
	current := m.conversationPath()
	p := newSearchPanel("Resume session", "Search sessions", "No matching saved sessions")
	p.filter = func(query string) []panelItem {
		var items []panelItem
		for _, saved := range sessions {
			file := filepath.Base(saved.Path)
			format := "JSONL"
			if saved.Engine == "durable" {
				format = "SQLite"
			}
			date := saved.Modified.Format("2006-01-02 15:04")
			if !matchesPicker(query, saved.Path+" "+saved.Name+" "+format+" "+date) {
				continue
			}
			label := file
			if saved.Name != "" {
				label = saved.Name + "  " + file
			}
			label += "  " + format + "  " + date
			if saved.Path == current {
				label += "  [current]"
			}
			items = append(items, panelItem{label: singleLine(label), action: func() tea.Cmd {
				if m.busy() || m.hostCancel != nil || m.bash != nil {
					m.notice = "Wait for the current work to finish before resuming a session"
					return nil
				}
				m.panel = nil
				if saved.Path == m.conversationPath() {
					m.notice = "Session is already open"
					return nil
				}
				return m.runHost(host, "open", saved.Path, "")
			}})
		}
		return items
	}
	p.items = p.filter("")
	m.openPanel(p)
	return nil
}

func newSearchPanel(title, placeholder, empty string) *panel {
	input := newPanelInput(placeholder)
	return &panel{title: title, input: &input, empty: empty}
}

func newPanelInput(placeholder string) textinput.Model {
	input := textinput.New()
	input.Prompt = "❯ "
	input.Placeholder = placeholder
	input.SetVirtualCursor(false)
	input.Focus()
	return input
}

func matchesPicker(query, item string) bool {
	item = strings.ToLower(item)
	for _, word := range strings.Fields(strings.ToLower(query)) {
		if !strings.Contains(item, word) {
			return false
		}
	}
	return true
}
