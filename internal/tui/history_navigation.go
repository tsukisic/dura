package tui

import (
	"fmt"
	"slices"
	"strings"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/x/ansi"
)

func (m *model) renderTranscriptRange(first, end int, live bool) []string {
	if first == end && !live {
		return nil
	}
	return m.transcript.renderRange(first, end, live, m.width, m.thinking, m.tools, m.colors, m.extensionUI.renders, m.workingDirectory())
}

type transcriptNavigation struct {
	search    *transcriptSearch
	userLines []int
	userIndex int // One-based. Zero means the viewport is the navigation anchor.
	userY     int
}

type transcriptSearch struct {
	input        textinput.Model
	query        string
	matches      []int
	index        int
	previousY    int
	wasFollowing bool
}

func (m *model) jumpUserMessage(direction int) {
	if m.regularScreen {
		return
	}
	n := &m.navigation
	if n.userLines == nil {
		var lines []int
		first, offset := 0, 0
		for i, row := range m.transcript.rows {
			if row.message.Role == "user" && row.title == "" {
				offset += len(m.renderTranscriptRange(first, i, false))
				lines = append(lines, offset)
				first = i
			}
		}
		n.userLines = lines
	}
	index := n.userIndex - 1 + direction
	if m.following || n.userIndex == 0 || n.userY != m.viewport.YOffset() {
		anchor := m.viewport.YOffset()
		if m.following || m.viewport.AtBottom() {
			anchor = m.viewport.TotalLineCount()
		}
		at, exact := slices.BinarySearch(n.userLines, anchor)
		index = at
		if direction < 0 {
			index--
		} else if exact {
			index++
		}
	}
	if index >= len(n.userLines) && direction > 0 {
		n.userIndex = 0
		m.following = true
		m.viewport.GotoBottom()
		return
	}
	if index >= 0 && index < len(n.userLines) {
		m.following = false
		m.viewport.SetYOffset(n.userLines[index])
		n.userIndex = index + 1
		n.userY = m.viewport.YOffset()
	}
}

func (m *model) openTranscriptSearch() tea.Cmd {
	if m.regularScreen {
		return nil
	}
	m.cancelAutocomplete()
	m.completion = nil
	input := textinput.New()
	input.Prompt = "Find "
	input.SetVirtualCursor(false)
	m.navigation.search = &transcriptSearch{
		input: input, previousY: m.viewport.YOffset(), wasFollowing: m.following,
	}
	m.layout()
	return m.navigation.search.input.Focus()
}

func (m *model) searchTranscript(msg tea.Msg) tea.Cmd {
	s := m.navigation.search
	if key, ok := msg.(tea.KeyPressMsg); ok {
		switch {
		case m.actions[normalizeKey(key.Keystroke())] == "app.interrupt", key.String() == "ctrl+c":
			m.closeTranscriptSearch()
			return nil
		case key.String() == "enter", key.String() == "shift+enter":
			if len(s.matches) > 0 {
				delta := 1
				if key.String() == "shift+enter" {
					delta = -1
				}
				s.index = (s.index + len(s.matches) + delta) % len(s.matches)
				m.showTranscriptMatch()
			}
			return nil
		}
	}
	var cmd tea.Cmd
	s.input, cmd = s.input.Update(msg)
	m.updateTranscriptMatches()
	return cmd
}

func (m *model) updateTranscriptMatches() {
	s := m.navigation.search
	if s == nil {
		return
	}
	query := strings.ToLower(s.input.Value())
	anchor := s.previousY
	if s.query == query && len(s.matches) > 0 {
		anchor = s.matches[s.index]
	} else if s.wasFollowing {
		anchor = m.viewport.TotalLineCount()
	}
	s.query = query
	s.matches = s.matches[:0]
	s.index = 0
	if query != "" {
		for line, content := range strings.Split(m.viewport.GetContent(), "\n") {
			if strings.Contains(strings.ToLower(ansi.Strip(content)), query) {
				s.matches = append(s.matches, line)
			}
		}
	}
	if len(s.matches) == 0 {
		m.viewport.StyleLineFunc = nil
		m.following = s.wasFollowing
		if m.following {
			m.viewport.GotoBottom()
		} else {
			m.viewport.SetYOffset(s.previousY)
		}
		return
	}
	index, _ := slices.BinarySearch(s.matches, anchor)
	s.index = min(index, len(s.matches)-1)
	m.showTranscriptMatch()
}

func (m *model) showTranscriptMatch() {
	s := m.navigation.search
	line := s.matches[s.index]
	m.viewport.StyleLineFunc = func(i int) lipgloss.Style {
		if i == line {
			return m.colors.active
		}
		return lipgloss.NewStyle()
	}
	m.following = false
	m.navigation.userIndex = 0
	m.viewport.SetYOffset(line)
}

func (m *model) closeTranscriptSearch() {
	m.navigation.search = nil
	m.viewport.StyleLineFunc = nil
	m.layout()
}

func (s *transcriptSearch) view(width int, colors palette) string {
	hint := "Enter next  Shift+Enter previous  Esc close"
	summary := ""
	if len(s.matches) > 0 {
		summary = fmt.Sprintf("  %d/%d", s.index+1, len(s.matches))
	} else if s.query != "" {
		summary = "  No matches"
	}
	return clipLine(s.input.View()+colors.muted.Render(summary), width) +
		"\n" + clipLine(colors.muted.Render(hint), width)
}

func (m *model) scrollIndicator() string {
	total := m.viewport.TotalLineCount()
	if total <= m.viewport.Height() || m.viewport.Height() == 0 {
		return ""
	}
	start := m.viewport.YOffset() + 1
	end := min(total, start+m.viewport.Height()-1)
	return fmt.Sprintf("  %d–%d/%d", start, end, total)
}
