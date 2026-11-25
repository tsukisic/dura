package tui

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/codingtools"
	journal "github.com/tsukisic/gopi/transcript"
)

type bashRun struct {
	command string
	exclude bool
	cancel  context.CancelFunc
	result  *journal.BashRecord

	mu     sync.Mutex
	tail   string
	posted bool
}

type bashExited struct{ record journal.BashRecord }
type bashDone struct{ err error }

func (m *model) runBash(draft, command string, exclude bool) tea.Cmd {
	if m.bash != nil || m.hostCancel != nil {
		m.notice = "A command is already running"
		return nil
	}
	if command == "" {
		m.notice = "Enter a shell command after ! or !!"
		return nil
	}
	var record func(context.Context, journal.BashRecord) error
	switch c := m.convo.(type) {
	case interface {
		Path() string
		RecordBashFor(context.Context, string, journal.BashRecord) error
	}:
		path := c.Path()
		record = func(ctx context.Context, result journal.BashRecord) error {
			return c.RecordBashFor(ctx, path, result)
		}
	case interface {
		RecordBash(context.Context, journal.BashRecord) error
	}:
		record = c.RecordBash
	default:
		m.notice = "Conversation does not support shell history"
		return nil
	}

	ctx, cancel := context.WithCancel(m.ctx)
	run := &bashRun{command: command, exclude: exclude, cancel: cancel}
	cwd := m.workingDirectory()
	m.bash = run
	m.acceptInput(draft)
	m.notice = ""
	m.refresh()
	return func() tea.Msg {
		defer cancel()
		result, err := codingtools.RunBash(ctx, cwd, command, func(delta string) {
			run.appendOutput(delta, m.inbox)
		})
		if err == nil {
			entry := journal.BashRecord{Command: command, ExcludeFromContext: exclude, BashResult: journal.BashResult(result)}
			m.inbox.post(bashExited{record: entry})
			// Escape cancels the shell. Its partial output still belongs in history.
			err = record(m.ctx, entry)
		}
		m.inbox.post(bashDone{err: err})
		return nil
	}
}

func (run *bashRun) appendOutput(delta string, inbox *inbox) {
	run.mu.Lock()
	defer run.mu.Unlock()
	run.tail += delta
	const previewBytes = 16 * 1024
	if start := len(run.tail) - previewBytes; start > 0 {
		for !utf8.RuneStart(run.tail[start]) {
			start++
		}
		run.tail = strings.Clone(run.tail[start:])
	}
	if !run.posted {
		run.posted = true
		inbox.post(run)
	}
}

func (run *bashRun) render(m *model) []string {
	if run.result != nil {
		return renderBash(*run.result, "Saving", m.width, m.tools, m.colors)
	}
	run.mu.Lock()
	tail := run.tail
	run.mu.Unlock()
	record := journal.BashRecord{
		Command: run.command, ExcludeFromContext: run.exclude,
		BashResult: journal.BashResult{Output: tail},
	}
	status := "Running"
	if run.cancel == nil {
		status = "Canceling"
	}
	return renderBash(record, status, m.width, m.tools, m.colors)
}

func renderBash(record journal.BashRecord, status string, width int, expanded bool, colors palette) []string {
	prefix := "!"
	if record.ExcludeFromContext {
		prefix = "!!"
	}
	switch {
	case record.Cancelled:
		status = "Canceled"
	case record.ExitCode != nil && *record.ExitCode != 0:
		status = fmt.Sprintf("Exit %d", *record.ExitCode)
	case status == "":
		status = "Done"
	}
	resultWidth := toolResultWidth(width)
	lines := renderShellOutput(record.Output, 0, resultWidth, expanded, colors)
	if record.Truncated && record.FullOutputPath != "" && !strings.Contains(record.Output, record.FullOutputPath) {
		lines = append(lines, wrapText("Full output: "+record.FullOutputPath, resultWidth, colors.muted)...)
	}
	return renderToolGroup(toolHeading{action: prefix, target: record.Command}, status, lines, width, expanded, colors)
}
