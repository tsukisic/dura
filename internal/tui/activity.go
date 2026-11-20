package tui

import (
	"fmt"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/agent"
)

type activityTick struct{}

func (m *model) activityClock() tea.Cmd {
	if m.clockPending || m.workStarted.IsZero() && m.retryAt.IsZero() {
		return nil
	}
	m.clockPending = true
	return tea.Tick(250*time.Millisecond, func(time.Time) tea.Msg { return activityTick{} })
}

func (m *model) activityLabel() string {
	if !m.retryAt.IsZero() {
		remaining := max(time.Until(m.retryAt), 0)
		return fmt.Sprintf("%s in %.0fs", m.activity, (remaining + 499*time.Millisecond).Seconds())
	}
	if m.workStarted.IsZero() {
		return m.activity
	}
	elapsed := time.Since(m.workStarted)
	frames := [...]string{"⠋", "⠙", "⠹", "⠸"}
	return fmt.Sprintf("%s %s  %s", frames[int(elapsed/(250*time.Millisecond))%len(frames)], m.activity, elapsed.Truncate(time.Second))
}

// Diagnostics belong to the displayed transcript and stay outside model input.
func (m *model) showFailure(title, detail string) {
	if detail == "" {
		return
	}
	m.lastFailure = detail
	m.transcript.appendMessage("", agent.Message{Role: "diagnostic", Content: []agent.Block{{Type: "text", Text: detail}}}, title)
}
