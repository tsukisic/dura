package tui

import (
	"context"
	"path/filepath"
	"strings"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/sdk"
)

func (m *model) savedSessionHost() sdk.SavedSessionHost {
	for _, commands := range m.commands {
		if host, ok := commands.(sdk.SavedSessionHost); ok {
			return host
		}
	}
	return nil
}

func (m *model) showResume() tea.Cmd {
	host := m.savedSessionHost()
	if current, ok := m.convo.(interface{ HasPending() bool }); ok && current.HasPending() && m.conversationPath() == "" {
		return m.resume()
	}
	if host == nil {
		return m.resume()
	}
	if m.busy() || m.hostCancel != nil || m.bash != nil {
		m.notice = "Wait for the current work to finish before resuming a session"
		return nil
	}
	p := newSearchPanel("Resume session", "Search sessions", "No matching saved sessions")
	p.keyHint = "↑/↓ navigate  Enter select  Tab scope  Esc back"
	var sessions []sdk.SavedSession
	all := false
	load := func(scope bool) bool {
		found, err := host.SavedSessions(m.ctx, scope)
		if err != nil {
			m.notice = errorNotice(err, true)
			return false
		}
		sessions, all = found, scope
		p.title = "Resume session (current project)"
		if all {
			p.title = "Resume session (all projects)"
		}
		return true
	}
	if !load(false) {
		return nil
	}
	p.filter = func(query string) []panelItem {
		var items []panelItem
		for _, saved := range sessions {
			file := filepath.Base(saved.Path)
			format := "JSONL"
			if saved.Engine == "durable" {
				format = "SQLite"
			}
			date := saved.Modified.Format("2006-01-02 15:04")
			if !matchesPicker(query, saved.Path+" "+saved.ID+" "+saved.CWD+" "+saved.Name+" "+format+" "+date) {
				continue
			}
			label := file
			if saved.Name != "" {
				label = saved.Name + "  " + file
			}
			if all {
				project := saved.CWD
				if project == "" {
					project = "[workspace unknown]"
				}
				label += "  " + project
			}
			label += "  " + format + "  " + date
			if saved.Path == m.conversationPath() {
				label += "  [current]"
			}
			items = append(items, panelItem{label: singleLine(label), action: func() tea.Cmd {
				if m.busy() || m.hostCancel != nil || m.bash != nil {
					m.notice = "Wait for the current work to finish before resuming a session"
					return nil
				}
				m.panel = nil
				if saved.Path == m.conversationPath() {
					if convo, ok := m.convo.(interface{ HasPending() bool }); ok && convo.HasPending() {
						return m.resume()
					}
					m.notice = "Session is already open"
					return nil
				}
				return m.runHostOperation("resume", "", func(ctx context.Context) (string, error) {
					return "", host.OpenSession(ctx, saved.Path)
				})
			}})
		}
		return items
	}
	p.key = func(key string) (tea.Cmd, bool) {
		if key != "tab" {
			return nil, false
		}
		if load(!all) {
			p.index, p.offset = 0, 0
			p.items = p.filter(p.input.Value())
			m.layout()
		}
		return nil, true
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
