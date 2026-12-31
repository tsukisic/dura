package tui

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"charm.land/bubbles/v2/textarea"
	"charm.land/bubbles/v2/viewport"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/internal/preferences"
	"github.com/tsukisic/dura/sdk"
)

type operationState struct {
	name          string
	modelChange   bool
	modelFallback string
	cancel        context.CancelFunc
	whenDone      func(error)
}

type operationDone struct {
	err error
}

type queuedPrompt struct {
	draft    string
	message  agent.Message
	images   []agent.Block
	followUp bool
}

type model struct {
	ctx                    context.Context
	convo                  sdk.Conversation
	inbox                  *inbox
	commands               []sdk.Commands
	hostCancel             context.CancelFunc
	bash                   *bashRun
	colors                 palette
	bindings               map[string]string
	actions                map[string]string
	completion             *completion
	autocompleteMaxVisible int
	dialogs                []*terminalDialog

	editorRevision  uint64
	editor          textarea.Model
	images          []agent.Block
	viewport        viewport.Model
	transcript      transcript
	activePlan      []sdk.PlanEntry
	panel           *panel
	sessionStatus   sdk.SessionStatus
	statusRequest   uint64
	sessionEpoch    uint64
	selectionID     uint64
	statusReady     bool
	width           int
	height          int
	following       bool
	thinking        bool
	tools           bool
	selection       mouseSelection
	lightBackground bool
	regularScreen   bool
	navigation      transcriptNavigation
	scrollback      regularScrollback

	initial       []agent.Message
	pending       []queuedPrompt
	inputHistory  []string
	historyIndex  int
	historyDraft  string
	op            operationState
	activity      string
	canceling     bool
	notice        string
	currentModel  string
	usage         agent.Usage
	startupPaused bool
	workStarted   time.Time
	retryAt       time.Time
	clockPending  bool
	lastFailure   string
	contextUsed   int64
	contextWindow int
	thinkingLevel string
}

func newModel(ctx context.Context, c sdk.Conversation, inbox *inbox, initial []agent.Message, commands []sdk.Commands) *model {
	editor := textarea.New()
	editor.Placeholder = "Message"
	editor.ShowLineNumbers = false
	editor.CharLimit = 0
	editor.MaxWidth = 0
	editor.MaxHeight = 4
	editor.DynamicHeight = true
	editor.MaxContentHeight = 4096
	editor.SetVirtualCursor(false)
	editor.KeyMap.InsertNewline.SetKeys("shift+enter", "ctrl+j")
	styles := editor.Styles()
	styles.Focused.CursorLine = lipgloss.NewStyle()
	styles.Focused.Placeholder = lipgloss.NewStyle().Faint(true)
	styles.Focused.Prompt = lipgloss.NewStyle().Bold(true)
	styles.Cursor.Color = nil
	editor.SetStyles(styles)
	editor.Focus()

	vp := viewport.New()
	vp.KeyMap = viewport.KeyMap{}
	m := &model{
		ctx: ctx, convo: c, inbox: inbox, editor: editor, viewport: vp, commands: commands,
		initial: slices.Clone(initial), following: true, historyIndex: -1,
		autocompleteMaxVisible: preferences.DefaultAutocompleteMaxVisible,
	}
	if c.Busy() {
		m.activity = "Working"
	}
	m.updateCurrentModel("")
	m.loadHistory()
	m.loadInputHistory()
	m.resize(80, 24)
	m.loadPreferences()
	m.loadBindings()
	m.applyPalette()
	return m
}

func (m *model) Init() tea.Cmd {
	if m.regularScreen {
		m.refresh()
	}
	return tea.Batch(m.inbox.wait(m.ctx), m.refreshSessionStatus(false), m.startInitial(), tea.RequestBackgroundColor)
}

func (m *model) Update(msg tea.Msg) (_ tea.Model, cmd tea.Cmd) {
	defer m.discardStaleAutocomplete()
	if m.regularScreen {
		completing := m.completion.available()
		defer func() {
			if completing != m.completion.available() {
				m.layout()
			}
		}()
		defer func() { cmd = tea.Batch(cmd, m.flushScrollback()) }()
		if _, ok := msg.(scrollbackWritten); ok {
			m.scrollback.writing = false
			return m, nil
		}
		if m.scrollback.closing {
			return m, nil
		}
	}
	switch msg := msg.(type) {
	case tea.BackgroundColorMsg:
		if msg.Color == nil {
			return m, nil
		}
		light := !msg.IsDark()
		if light == m.lightBackground {
			return m, nil
		}
		m.lightBackground = light
		m.applyPalette()
		return m, nil
	case activityTick:
		m.clockPending = false
		return m, m.activityClock()
	case tea.WindowSizeMsg:
		m.selection.reset()
		m.scrollback.ready = true
		m.resize(msg.Width, msg.Height)
		return m, nil
	case tea.KeyPressMsg:
		switch m.actions[normalizeKey(msg.Keystroke())] {
		case "app.clear", "app.message.copy":
			if text := m.selectedText(); strings.TrimSpace(text) != "" {
				return m, m.copy(text)
			}
		}
		m.selection.reset()
		if dialog := m.currentDialog(); dialog != nil {
			return m, m.dialogKey(dialog, msg)
		}
		if m.navigation.search != nil {
			return m, m.searchTranscript(msg)
		}
		return m, m.key(msg)
	case tea.PasteMsg:
		m.selection.reset()
		if m.navigation.search != nil && m.currentDialog() == nil {
			return m, m.searchTranscript(msg)
		}
		return m, m.updateEditor(msg)
	case tea.ModeReportMsg:
		m.setSelectionWidth(msg)
	case tea.MouseMsg:
		return m, m.handleMouse(msg)
	case inboxBatch:
		var cmds []tea.Cmd
		var statuses []sessionStatusResult
		var refreshStatus bool
		for _, item := range msg {
			switch item := item.(type) {
			case agent.Event:
				switch {
				case item.Type == agent.EventBranchChanged && item.Error == "":
					m.sessionChanging()
					m.scrollback.next = 0
					refreshStatus = true
				case (item.Type == agent.EventAgentEnd || item.Type == agent.EventCompactionEnd) && m.op.cancel == nil:
					refreshStatus = true
				}
				m.event(item)
			case operationDone:
				m.finishOperation(item.err)
				refreshStatus = true
				if p := m.panel; p != nil && p.title == "Tasks" && p.tasks != nil && !p.tasks.loading && !p.tasks.writing {
					cmds = append(cmds, m.readTasks(p.tasks))
				}
			case hostDone:
				m.hostResult(item)
				refreshStatus = refreshStatus || changesSession(item.name)
			case sessionStatusResult:
				statuses = append(statuses, item)
			case taskListResult:
				m.applyTaskList(item)
			case taskActionResult:
				cmds = append(cmds, m.finishTaskAction(item))
			case *bashRun:
				item.mu.Lock()
				item.posted = false
				item.mu.Unlock()
			case bashExited:
				m.bash.cancel = nil
				m.bash.result = &item.record
			case bashDone:
				if item.err != nil {
					m.notice = item.err.Error()
					if m.bash.result != nil {
						m.transcript.complete("", m.bash.result.Message())
					}
				}
				m.bash = nil
			case dialogRequest:
				cmds = append(cmds, m.openDialog(item.call))
			case dialogCanceled:
				cmds = append(cmds, m.removeDialog(item.id))
			}
		}
		if refreshStatus {
			cmds = append(cmds, m.refreshSessionStatus(false))
		}
		// A branch change later in the same batch must invalidate a status
		// result before it can update the view or trigger Resume.
		for _, status := range statuses {
			cmds = append(cmds, m.applySessionStatus(status))
		}
		m.refresh()
		return m, tea.Batch(append(cmds, m.inbox.wait(m.ctx), m.startInitial(), m.activityClock())...)
	case pastedClipboard:
		return m, m.applyClipboard(msg)
	case clipboardDone:
		if msg.err == nil {
			m.notice = "Copied to clipboard"
			return m, nil
		}
		m.notice = "Sent to terminal clipboard"
		return m, tea.SetClipboard(msg.text)
	case mouseLinkOpened:
		if msg.err != nil {
			m.notice = "Could not open link: " + msg.err.Error()
		}
	default:
		return m, m.updateEditor(msg)
	}
	return m, nil
}

func (m *model) clearLiveRecovery() {
	m.sessionStatus.Progress = nil
	m.transcript.recovery = nil
	m.statusRequest++
}

func (m *model) event(ev agent.Event) {
	switch ev.Type {
	case agent.EventAgentStart:
		m.clearLiveRecovery()
		m.sessionStatus.Parked = false
		m.lastFailure = ""
		m.workStarted = time.Now()
		m.activity = "Working"
	case agent.EventAgentAttemptStart:
		m.clearLiveRecovery()
		if m.durableSession() {
			m.transcript.assistant = nil
		}
	case agent.EventAutoRetryStart:
		m.activity = fmt.Sprintf("Retry %d/%d", ev.Attempt, ev.MaxAttempts)
		m.retryAt = time.Now().Add(time.Duration(ev.DelayMS) * time.Millisecond)
		m.showFailure(m.activity, ev.Error)
	case agent.EventAutoRetryEnd:
		m.retryAt = time.Time{}
		m.activity = "Working"
	case agent.EventTurnStart:
		m.activity = "Waiting for model"
	case agent.EventMessageStart:
		m.clearLiveRecovery()
		if ev.Message != nil && ev.Message.Role == "assistant" {
			if m.durableSession() {
				m.transcript.assistant = nil
			}
			m.transcript.startAssistant(*ev.Message)
		}
	case agent.EventMessageDelta:
		m.clearLiveRecovery()
		if ev.Block != nil {
			m.activity = "Streaming"
			m.transcript.delta(*ev.Block)
		}
	case agent.EventMessageEnd:
		m.clearLiveRecovery()
		if ev.Message != nil && m.transcript.complete(ev.EntryID, *ev.Message) && ev.Message.Role == "user" {
			m.delivered(*ev.Message)
		}
	case agent.EventToolExecutionStart, agent.EventToolExecutionDelta, agent.EventToolExecutionEnd:
		m.clearLiveRecovery()
		m.transcript.toolEvent(ev)
		if ev.Type == agent.EventToolExecutionEnd {
			m.activity = "Working"
			if preview, ok := planPreviewFromToolEnd(ev); ok {
				m.applyPlanPreview(preview)
				m.layout()
			}
		} else {
			m.activity = "Running tool"
		}
	case agent.EventTurnEnd:
		m.interruptAssistant()
		if ev.Usage != nil {
			m.contextUsed = ev.Usage.Input + ev.Usage.CacheRead + ev.Usage.CacheWrite + ev.Usage.Output
			m.usage.Input += ev.Usage.Input
			m.usage.Output += ev.Usage.Output
			m.usage.CacheRead += ev.Usage.CacheRead
			m.usage.CacheWrite += ev.Usage.CacheWrite
		}
	case agent.EventAgentEnd:
		m.interruptAssistant()
		if !m.durableSession() && !parkedEvent(ev.Error) {
			m.transcript.interruptTools()
		}
		m.restorePending()
		switch {
		case parkedEvent(ev.Error):
			m.endActivity("", "")
			m.markParked()
		case m.canceling && m.durableSession():
			// The typed operation result determines whether cancellation won.
			m.endActivity("", "")
		default:
			m.endActivity(ev.Error, "")
		}
	case agent.EventCompactionStart:
		if !ev.Background {
			m.activity = "Compacting"
		}
	case agent.EventCompactionEnd:
		if ev.Error == "" {
			m.contextUsed = int64(ev.EstimatedTokensAfter)
		}
		if ev.Error == "" && ev.Message != nil {
			m.transcript.appendMessage(ev.EntryID, *ev.Message, "Compaction")
		}
		if ev.Background {
			if ev.Error != "" && ev.Error != context.Canceled.Error() {
				m.notice = ev.Error
			}
		} else {
			m.endActivity(ev.Error, "Conversation compacted")
		}
	case agent.EventBranchChanged:
		if ev.Error == "" {
			m.loadHistory()
			m.layout()
			m.following = true
			m.usage = agent.Usage{}
			m.updateCurrentModel("")
		}
		m.endActivity(ev.Error, "Branch selected")
	}
}

func (m *model) busy() bool {
	return m.op.cancel != nil || m.activity != "" || m.convo.Busy()
}

func (m *model) startOperation(name string, run func(context.Context) error) tea.Cmd {
	ctx, cancel := context.WithCancel(m.ctx)
	m.statusRequest++
	m.lastFailure = ""
	m.op = operationState{name: name, cancel: cancel}
	m.notice = ""
	return func() tea.Msg {
		m.inbox.post(operationDone{err: run(ctx)})
		return nil
	}
}

func (m *model) finishOperation(err error) {
	m.op.cancel()
	operation := m.op
	m.op = operationState{}
	if operation.whenDone != nil {
		defer operation.whenDone(err)
	}
	m.activity = ""
	m.workStarted, m.retryAt = time.Time{}, time.Time{}
	wasCanceling := m.canceling
	m.canceling = false
	if (operation.name == "Resuming" || operation.name == abortRound) &&
		(errors.Is(err, sdk.ErrSelectionChanged) || errors.Is(err, sdk.ErrGenerationChanged)) {
		m.taskControlNotice(err)
		return
	}
	if err != nil {
		m.startupPaused = true
		m.interruptAssistant()
		if !m.durableSession() && !errors.Is(err, sdk.ErrSessionParked) {
			m.transcript.interruptTools()
		}
		m.restorePending()
		switch {
		case errors.Is(err, sdk.ErrSessionParked):
			m.markParked()
			return
		case wasCanceling && m.durableSession() && errors.Is(err, context.Canceled):
			m.notice = "Stopped waiting"
			return
		case (operation.name == abortRound || operation.name == "Resuming") && m.taskControlNotice(err):
			return
		}
		m.notice = errorNotice(err, wasCanceling)
		if !errors.Is(err, context.Canceled) && m.notice != m.lastFailure {
			m.showFailure("Error", m.notice)
		}
		return
	}
	if operation.name == abortRound {
		m.notice = "Round aborted"
	}
	if operation.modelChange {
		previous := m.currentModel
		m.updateCurrentModel(operation.modelFallback)
		if m.currentModel != previous {
			m.notice = "Model set to " + m.currentModel
		}
	}
}

func errorNotice(err error, canceling bool) string {
	if canceling && errors.Is(err, context.Canceled) {
		return "Canceled"
	}
	return err.Error()
}

func (m *model) endActivity(err, success string) {
	m.workStarted = time.Time{}
	m.retryAt = time.Time{}
	if err != "" && err != context.Canceled.Error() {
		m.showFailure("Error", err)
	}
	m.activity = ""
	if err != "" {
		m.notice = err
		if m.canceling && err == context.Canceled.Error() {
			m.notice = "Canceled"
		}
	} else if success != "" {
		m.notice = success
	}
	if m.op.cancel == nil {
		m.canceling = false
	}
}

func (m *model) cancel() {
	if m.bash != nil && m.bash.cancel != nil {
		m.bash.cancel()
		m.bash.cancel = nil
		m.refresh()
		return
	}
	if m.hostCancel != nil {
		m.hostCancel()
	}
	if m.canceling || !m.busy() {
		return
	}
	if m.op.cancel == nil && m.hostCancel == nil && m.durableSession() {
		m.notice = "Wait is owned by another caller"
		return
	}
	m.canceling, m.startupPaused = true, true
	if m.op.cancel != nil {
		m.op.cancel()
	} else if !m.durableSession() && m.hostCancel == nil {
		m.convo.Abort()
	}
}

func (m *model) startInitial() tea.Cmd {
	if len(m.initial) == 0 || m.startupPaused || m.busy() || m.bash != nil || m.hostCancel != nil {
		return nil
	}
	if _, ok := m.convo.(sdk.SessionStatusProvider); ok && !m.statusReady {
		return nil
	}
	message := m.initial[0]
	m.initial = m.initial[1:]
	return m.prompt(message)
}

func (m *model) prompt(message agent.Message) tea.Cmd {
	return m.startOperation("Starting", func(ctx context.Context) error {
		return m.convo.PromptMessage(ctx, message)
	})
}

func (m *model) send(draft string, followUp bool) tea.Cmd {
	message, err := m.userMessage(draft)
	if err != nil {
		m.notice = err.Error()
		return nil
	}
	if len(message.Content) == 0 {
		m.notice = "Message is empty"
		return nil
	}
	if m.hostCancel != nil && !m.statusReady {
		m.notice = "Wait for the session switch before sending"
		return nil
	}
	if !m.busy() {
		if _, ok := m.convo.(sdk.SessionStatusProvider); ok && m.durableSession() && !m.statusReady {
			m.notice = "Wait for session status before sending"
			return nil
		}
		if m.durableSession() && m.sessionStatus.HasPending {
			m.notice = "Use /resume or /tasks for pending work"
			return nil
		}
		m.acceptInput(draft)
		m.images = nil
		return m.prompt(message)
	}
	if m.canceling {
		m.notice = "Cancellation in progress"
		return nil
	}
	kind := "Steering"
	if followUp {
		kind = "Follow-up"
	}
	if err := m.enqueue(message, followUp); err != nil {
		m.notice = fmt.Sprintf("%s: %s", kind, err)
		return nil
	}
	m.pending = append(m.pending, queuedPrompt{draft: draft, message: message, images: m.images, followUp: followUp})
	m.acceptInput(draft)
	m.images = nil
	m.notice = kind + " queued"
	return nil
}

func (m *model) enqueue(message agent.Message, followUp bool) error {
	if c, ok := m.convo.(sdk.MessageQueue); ok {
		if followUp {
			return c.FollowUpMessage(message)
		}
		return c.SteerMessage(message)
	}
	if slices.ContainsFunc(message.Content, func(block agent.Block) bool { return block.Type != "text" }) {
		return errors.New("the conversation does not support images in queued messages")
	}
	if followUp {
		return m.convo.FollowUp(textOf(message))
	}
	return m.convo.Steer(textOf(message))
}

func (m *model) delivered(message agent.Message) {
	// The engine may deliver a steer before a matching follow-up already queued.
	for _, followUp := range []bool{false, true} {
		i := slices.IndexFunc(m.pending, func(prompt queuedPrompt) bool {
			return prompt.followUp == followUp && slices.EqualFunc(prompt.message.Content, message.Content,
				func(a, b agent.Block) bool {
					return a.Type == b.Type && a.Text == b.Text && a.MIMEType == b.MIMEType && a.Data == b.Data
				})
		})
		if i >= 0 {
			m.pending = slices.Delete(m.pending, i, i+1)
			return
		}
	}
}

func (m *model) restorePending() {
	if len(m.pending) == 0 {
		return
	}
	drafts := make([]string, 0, len(m.pending)+1)
	var images []agent.Block
	for _, prompt := range m.pending {
		if prompt.draft != "" {
			drafts = append(drafts, prompt.draft)
		}
		images = append(images, prompt.images...)
	}
	m.images = append(images, m.images...)
	if draft := m.editor.Value(); draft != "" {
		drafts = append(drafts, draft)
	}
	m.editorRevision++
	m.editor.SetValue(strings.Join(drafts, "\n\n"))
	m.editor.MoveToEnd()
	m.layout()
	m.pending = nil
	m.resetHistoryNavigation()
}
