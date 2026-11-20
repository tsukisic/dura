package tui

import (
	"context"
	"io"
	"path/filepath"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/sdk"
)

type projectTrustHost interface {
	ProjectTrust() (cwd string, saved *resources.TrustDecision, trusted bool, err error)
}

type trustOption struct {
	choice, label, path string
	trusted             bool
}

func trustOptions(cwd string, startup bool) []trustOption {
	options := []trustOption{{"yes", "Trust", cwd, true}}
	if parent := filepath.Dir(cwd); parent != cwd {
		options = append(options, trustOption{"parent", "Trust parent folder (" + safeTrustPath(parent) + ")", parent, true})
	}
	if startup {
		options = append(options, trustOption{"session-yes", "Trust (this session only)", "", true})
	}
	options = append(options, trustOption{"no", "Do not trust", cwd, false})
	if startup {
		options = append(options, trustOption{"session-no", "Do not trust (this session only)", "", false})
	}
	return options
}

func safeTrustPath(path string) string {
	return safeText(strings.NewReplacer("\n", "\\n", "\r", "\\r", "\t", "\\t").Replace(path))
}

func trustLabel(trusted bool) string {
	if trusted {
		return "trusted"
	}
	return "untrusted"
}

func (m *model) showProjectTrust(commands sdk.Commands, host projectTrustHost) {
	cwd, saved, trusted, err := host.ProjectTrust()
	if err != nil {
		m.notice = errorNotice(err, true)
		return
	}
	decision := "none"
	if saved != nil {
		decision = trustLabel(saved.Trusted)
		if saved.Path != cwd {
			decision += " (inherited from " + safeTrustPath(saved.Path) + ")"
		} else {
			decision += " (" + safeTrustPath(saved.Path) + ")"
		}
	}
	p := &panel{
		title:   "Project trust",
		details: []string{safeTrustPath(cwd), "", "Saved decision: " + decision, "Current session: " + trustLabel(trusted), ""},
		keyHint: "↑/↓ navigate  Enter save  Esc back",
	}
	for i, option := range trustOptions(cwd, false) {
		label := "  " + option.label
		if saved != nil && saved.Path == option.path && saved.Trusted == option.trusted {
			label = "✓ " + option.label
			p.index = i
		}
		p.items = append(p.items, panelItem{label: label, action: func() tea.Cmd {
			m.panel = nil
			return m.runHost(commands, "trust", option.choice, "")
		}})
	}
	p.key = func(key string) (tea.Cmd, bool) {
		switch key {
		case "j":
			p.move(1)
		case "k":
			p.move(-1)
		default:
			return nil, false
		}
		return nil, true
	}
	m.openPanel(p)
}

// SelectStartupTrust prompts before the CLI loads project resources.
func SelectStartupTrust(ctx context.Context, in io.Reader, out io.Writer, cwd string) (string, error) {
	menu := &startupTrustMenu{cwd: cwd, options: trustOptions(cwd, true), width: 80}
	_, err := tea.NewProgram(menu, tea.WithContext(ctx), tea.WithInput(in), tea.WithOutput(out)).Run()
	return menu.choice, err
}

type startupTrustMenu struct {
	cwd, choice  string
	options      []trustOption
	index, width int
}

func (m *startupTrustMenu) Init() tea.Cmd { return nil }

func (m *startupTrustMenu) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
	case tea.KeyPressMsg:
		switch msg.Keystroke() {
		case "up", "k":
			m.index = max(0, m.index-1)
		case "down", "j":
			m.index = min(len(m.options)-1, m.index+1)
		case "enter", "ctrl+m":
			m.choice = m.options[m.index].choice
			return m, tea.Quit
		case "esc", "ctrl+c":
			return m, tea.Quit
		}
	}
	return m, nil
}

func (m *startupTrustMenu) View() tea.View {
	lines := []string{
		"Trust project folder?",
		safeTrustPath(m.cwd),
		"",
		"Trust allows GoPi to load project settings and run project extensions and MCP servers.",
		"",
	}
	for i, option := range m.options {
		marker := "  "
		if i == m.index {
			marker = "❯ "
		}
		lines = append(lines, marker+option.label)
	}
	lines = append(lines, "", "↑/↓ navigate  Enter confirm  Esc skip")
	for i, line := range lines {
		lines[i] = clipLine(line, m.width)
	}
	return tea.NewView(strings.Join(lines, "\n"))
}

type defaultTrustHost interface {
	DefaultTrustPolicy() (string, error)
	SaveDefaultTrustPolicy(string) error
}

func (m *model) addDefaultTrustSetting(p *panel) {
	for _, commands := range m.commands {
		host, ok := commands.(defaultTrustHost)
		if !ok {
			continue
		}
		current, err := host.DefaultTrustPolicy()
		if err != nil {
			m.notice = errorNotice(err, true)
			return
		}
		p.items = append(p.items, panelItem{label: "Default project trust  " + current, action: func() tea.Cmd {
			choices := &panel{title: "Default project trust", details: []string{"For new projects without a saved decision"}, back: m.showSettings, keyHint: "↑/↓ navigate  Enter save  Esc back"}
			for _, option := range []struct{ value, label string }{
				{"ask", "Ask when opening project resources"},
				{"always", "Always trust project resources"},
				{"never", "Keep project resources disabled"},
			} {
				if option.value == current {
					choices.index = len(choices.items)
				}
				choices.items = append(choices.items, panelItem{label: option.label, action: func() tea.Cmd {
					if err := host.SaveDefaultTrustPolicy(option.value); err != nil {
						m.notice = errorNotice(err, true)
						return nil
					}
					m.showSettings()
					return nil
				}})
			}
			m.openPanel(choices)
			return nil
		}})
		return
	}
}
