package tui

import (
	"errors"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/dura/sdk"
)

const parkedNotice = "Use /tasks or /resume"

type sessionStatusResult struct {
	request, epoch uint64
	status         sdk.SessionStatus
	resume         bool
	err            error
}

func (m *model) refreshSessionStatus(resume bool) tea.Cmd {
	provider, ok := m.convo.(sdk.SessionStatusProvider)
	if !ok {
		return nil
	}
	m.statusRequest++
	request, epoch := m.statusRequest, m.sessionEpoch
	return func() tea.Msg {
		status, err := provider.SessionStatus(m.ctx)
		m.inbox.post(sessionStatusResult{request, epoch, status, resume, err})
		return nil
	}
}

func (m *model) applySessionStatus(result sessionStatusResult) tea.Cmd {
	if result.request != m.statusRequest || result.epoch != m.sessionEpoch {
		return nil
	}
	if result.err != nil {
		if result.resume || !m.statusReady && len(m.initial) > 0 {
			if !m.taskControlNotice(result.err) {
				m.notice = "Could not read session status: " + result.err.Error()
			}
		}
		return nil
	}
	status := result.status
	if status.SelectionID < m.selectionID {
		return nil
	}
	m.selectionID = status.SelectionID
	if m.panel != nil && m.panel.tasks != nil {
		listID := m.panel.tasks.list.SelectionID
		if listID != 0 && listID != status.SelectionID {
			m.panel = nil
			m.layout()
		}
	}
	m.statusReady = true
	m.sessionStatus = status
	m.transcript.recovery = nil
	if m.op.cancel == nil && m.activity == "" {
		m.transcript.recovery = status.Progress
	}
	if status.HasPending && len(m.initial) > 0 {
		m.startupPaused = true
	}
	if status.HasPending && m.notice == "Stopped waiting" {
		m.notice = "Stopped waiting. Work saved for /resume"
	}
	if result.resume {
		if status.HasPending || m.savedSessionHost() == nil {
			return m.resumeSelection(status.SelectionID)
		}
		return m.showResume()
	}
	return nil
}

func changesSession(command string) bool {
	switch command {
	case "new", "resume", "fork", "clone":
		return true
	}
	return false
}

func (m *model) sessionChanging() {
	m.sessionEpoch++
	m.statusRequest++
	m.statusReady = false
	m.sessionStatus = sdk.SessionStatus{}
	m.transcript.recovery = nil
	hadPlan := len(m.activePlan) > 0
	m.activePlan = nil
	if m.panel != nil && m.panel.tasks != nil {
		m.panel = nil
		m.layout()
	} else if hadPlan && m.width > 0 && m.height > 0 {
		m.layout()
	}
}

func (m *model) resumeCurrentOrSaved() tea.Cmd {
	if m.busy() || m.hostCancel != nil {
		m.notice = "Wait for current work before resuming"
		return nil
	}
	if _, ok := m.convo.(sdk.SessionStatusProvider); ok {
		return m.refreshSessionStatus(true)
	}
	if m.hasPending() || m.savedSessionHost() == nil {
		return m.resume()
	}
	return m.showResume()
}

func (m *model) hasPending() bool {
	if _, ok := m.convo.(sdk.SessionStatusProvider); ok {
		return m.sessionStatus.HasPending
	}
	legacy, ok := m.convo.(interface{ HasPending() bool })
	return ok && legacy.HasPending()
}

func (m *model) sessionEngine() string {
	if m.sessionStatus.Engine != "" {
		return m.sessionStatus.Engine
	}
	if engine, ok := m.convo.(interface{ Engine() string }); ok {
		return engine.Engine()
	}
	return ""
}

func (m *model) durableSession() bool {
	return m.sessionEngine() == "durable" || m.sessionStatus.Parked
}

func (m *model) interruptAssistant() {
	if m.durableSession() {
		m.transcript.assistant = nil // The persisted progress supplies the replaceable partial.
	} else {
		m.transcript.interruptAssistant()
	}
}

func (m *model) markParked() {
	m.sessionStatus.Parked, m.sessionStatus.HasPending = true, true
	m.startupPaused = true
}

// Event.Error is a string. Match the sentinel and its wrapped form.
func parkedEvent(detail string) bool {
	parked := sdk.ErrSessionParked.Error()
	return detail == parked || strings.HasPrefix(detail, parked+":")
}

func (m *model) taskControlNotice(err error) bool {
	switch {
	case errors.Is(err, sdk.ErrTasksUnsupported):
		m.notice = "/tasks is available in durable sessions"
	case errors.Is(err, sdk.ErrSelectionChanged):
		m.notice = "Session changed. Try again"
	case errors.Is(err, sdk.ErrGenerationChanged):
		m.notice = "Pending round changed. Try again"
	case errors.Is(err, sdk.ErrBusy):
		m.notice = "Session is busy. Try again"
	default:
		return false
	}
	return true
}
