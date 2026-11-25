package tui

import (
	"strings"

	tea "charm.land/bubbletea/v2"
)

type regularScrollback struct {
	ready, writing, closing bool
	next                    int
	seen                    map[string]bool
	pending                 []string
}

type scrollbackWritten struct{}

func (m *model) queueScrollback() {
	s := &m.scrollback
	if !s.ready {
		return
	}
	start := s.next
	for s.next < len(m.transcript.rows) {
		row := m.transcript.rows[s.next]
		id := row.id
		if row.tool != nil {
			if row.tool.status == "Running" {
				break
			}
			id = row.tool.entryID
		}
		if id != "" && s.seen[id] {
			s.pending = append(s.pending, m.renderTranscriptRange(start, s.next, false)...)
			s.next++
			start = s.next
			continue
		}
		if id != "" {
			if s.seen == nil {
				s.seen = make(map[string]bool)
			}
			s.seen[id] = true
		}
		s.next++
	}
	s.pending = append(s.pending, m.renderTranscriptRange(start, s.next, false)...)
}

func (m *model) flushScrollback() tea.Cmd {
	s := &m.scrollback
	if !m.regularScreen || s.writing {
		return nil
	}
	if len(s.pending) == 0 {
		if s.closing {
			return tea.Quit
		}
		return nil
	}
	s.writing = true
	cmds := make([]tea.Cmd, 0, len(s.pending)+1)
	for _, line := range s.pending {
		if line == "" {
			line = " "
		}
		cmds = append(cmds, tea.Println(line))
	}
	cmds = append(cmds, func() tea.Msg { return scrollbackWritten{} })
	s.pending = nil
	// The inline renderer needs room above the managed frame for each
	// insertion. One line at a time also works for replies taller than a pane.
	return tea.Sequence(cmds...)
}

func (m *model) quit() tea.Cmd {
	if !m.regularScreen {
		return tea.Quit
	}
	m.scrollback.closing = true
	m.interruptAssistant()
	if !m.durableSession() {
		m.transcript.interruptTools()
	}
	m.refresh()
	return nil
}

func (m *model) regularExitView() tea.View {
	path := m.conversationPath()
	if path == "" {
		return tea.NewView(" ")
	}
	command := "gopi --tui-mode regular"
	if c, ok := m.convo.(interface{ Engine() string }); ok {
		command += " --engine " + c.Engine()
	}
	command += " --session '" + strings.ReplaceAll(path, "'", "'\"'\"'") + "'"
	// Bubble Tea clears the final row when it returns control to the shell.
	lines := wrapText("To resume this session: "+command, m.width, m.colors.text)
	return tea.NewView(strings.Join(append(lines, " "), "\n"))
}
