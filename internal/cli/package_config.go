package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/gopi/resources"
)

func runPackageConfig(ctx context.Context, cwd, home string, trusted, project bool, in, out *os.File) error {
	if !isTerminal(in) || !isTerminal(out) {
		return errors.New("gopi config requires a terminal")
	}
	menu := &packageConfigMenu{cwd: cwd, home: home, trusted: trusted, project: project, rows: 10, columns: 80}
	menu.refresh()
	program := tea.NewProgram(menu, tea.WithContext(ctx), tea.WithInput(in), tea.WithOutput(out))
	_, err := program.Run()
	return err
}

type packageConfigMenu struct {
	cwd, home     string
	trusted       bool
	project       bool
	cursor        int
	rows, columns int
	items         []resources.ConfigResource
	err           error
}

func (m *packageConfigMenu) refresh() {
	m.items, m.err = resources.ListResourceConfig(m.cwd, m.home, m.project, m.trusted)
	m.cursor = min(m.cursor, max(0, len(m.items)-1))
}

func (m *packageConfigMenu) Init() tea.Cmd { return nil }

func (m *packageConfigMenu) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.rows, m.columns = msg.Height, msg.Width
	case tea.KeyPressMsg:
		switch msg.String() {
		case "esc", "q", "ctrl+c":
			return m, tea.Quit
		case "tab":
			if m.trusted {
				m.project, m.cursor = !m.project, 0
				m.refresh()
			} else {
				m.err = resources.ErrUntrusted
			}
		case "up":
			m.cursor = max(0, m.cursor-1)
		case "down":
			m.cursor = min(max(0, len(m.items)-1), m.cursor+1)
		case "space", "enter":
			if len(m.items) > 0 {
				item := m.items[m.cursor]
				enabled := !item.Enabled
				next := &enabled
				if m.project {
					switch {
					case item.Override == nil:
						enabled = true
					case *item.Override:
						enabled = false
					default:
						next = nil
					}
				}
				if err := resources.SetResourceOverride(m.cwd, m.home, item, m.project, m.trusted, next); err != nil {
					m.err = err
				} else {
					m.refresh()
				}
			}
		}
	}
	return m, nil
}

func (m *packageConfigMenu) View() tea.View {
	scope, action := "Personal", "toggle"
	if m.project {
		scope, action = "Project", "cycle inherit / enable / disable"
	}
	lines := []string{"GoPi config  " + scope}
	if m.err != nil {
		lines = append(lines, strings.ReplaceAll(m.err.Error(), "\n", " / "))
	}
	hint := "↑ ↓ Move   Space " + action + "   Tab Switch scope   Esc Exit"
	count := max(1, m.rows-len(lines)-2)
	start := max(0, m.cursor-count+1)
	for offset, item := range m.items[start:min(start+count, len(m.items))] {
		cursor, state := " ", " "
		if start+offset == m.cursor {
			cursor = ">"
		}
		switch {
		case item.Override != nil && *item.Override:
			state = "+"
		case item.Override != nil:
			state = "-"
		case item.Enabled:
			state = "x"
		}
		label := item.Label
		if item.Source != "" {
			label = item.Source + " / " + label
		}
		lines = append(lines, fmt.Sprintf("%s [%s] %s  %s", cursor, state, item.Kind, label))
	}
	lines = append(lines, hint)
	for i, line := range lines {
		lines[i] = ansi.Truncate(ansi.Strip(line), m.columns, "…")
	}
	return tea.NewView(strings.Join(lines, "\n"))
}
