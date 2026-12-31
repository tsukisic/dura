package tui

import (
	"context"
	"fmt"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"unicode"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

func (m *model) key(msg tea.KeyPressMsg) tea.Cmd {
	key := normalizeKey(msg.Keystroke())
	if m.panel != nil {
		return m.panelKey(msg)
	}
	if key == "esc" && m.completion.available() {
		m.completion = nil
		return nil
	}
	return m.keyDefault(msg)
}

func (m *model) keyDefault(msg tea.KeyPressMsg) tea.Cmd {
	key := normalizeKey(msg.Keystroke())
	action := m.actions[key]
	if c := m.completion; c.available() {
		switch {
		case action == "app.interrupt" && m.bash == nil:
			m.completion = nil
			return nil
		case action == "tui.input.tab":
			return m.applyCompletion(c, false)
		case action == "tui.input.submit" && m.completingSlash():
			return m.applyCompletion(c, true)
		case key == "up":
			c.index = (c.index + len(c.items) - 1) % len(c.items)
			return nil
		case key == "down":
			c.index = (c.index + 1) % len(c.items)
			return nil
		}
	} else if action == "tui.input.tab" {
		m.suggest(true)
		return nil
	}
	switch action {
	case "tui.input.submit":
		return m.submit(false)
	case "app.message.followUp":
		return m.submit(true)
	case "app.interrupt":
		m.cancel()
	case "app.clear":
		switch {
		case m.editor.HasSelection():
			return m.copy(m.editor.SelectedText())
		case m.busy() || m.bash != nil || m.hostCancel != nil:
			m.cancel()
		case m.editor.Value() != "" || len(m.images) != 0:
			m.editorRevision++
			m.editor.Reset()
			m.images = nil
			m.completion = nil
			m.layout()
			m.resetHistoryNavigation()
		default:
			return m.quit()
		}
	case "app.exit":
		if m.editor.Value() == "" && len(m.images) == 0 && !m.busy() && m.bash == nil && m.hostCancel == nil {
			return m.quit()
		}
		return m.updateEditor(msg)
	case "app.message.copy":
		return m.copySelection()
	case "app.model.select":
		return m.selectModel()
	case "app.thinking.cycle":
		return m.cycleThinking()
	case "app.clipboard.pasteImage":
		return m.pasteClipboard()
	case "app.tools.expand":
		m.tools = !m.tools
		m.refresh()
	case "app.thinking.toggle":
		m.thinking = !m.thinking
		m.refresh()
	case "tui.altScreen.pageUp":
		m.scroll(-max(1, m.viewport.Height()-1))
	case "tui.altScreen.pageDown":
		m.scroll(max(1, m.viewport.Height()-1))
	case "tui.altScreen.top":
		m.viewport.GotoTop()
		m.following = false
	case "tui.altScreen.bottom":
		m.navigation.userIndex = 0
		m.viewport.GotoBottom()
		m.following = true
	case "tui.altScreen.search":
		if m.regularScreen {
			return m.updateEditor(msg)
		}
		return m.openTranscriptSearch()
	case "tui.altScreen.previousUserMessage":
		m.jumpUserMessage(-1)
	case "tui.altScreen.nextUserMessage":
		m.jumpUserMessage(1)
	case "tui.editor.historyPrevious":
		m.browseHistory(-1)
	case "tui.editor.historyNext":
		m.browseHistory(1)
	case "app.session.tree":
		m.showTree()
	case "app.session.fork":
		m.showForkPicker()
	default:
		if (key == "up" || key == "down") && (m.editor.Value() == "" || m.historyIndex >= 0) {
			if key == "up" {
				m.browseHistory(-1)
			} else {
				m.browseHistory(1)
			}
			return nil
		}
		return m.updateEditor(msg)
	}
	return nil
}

func (m *model) updateEditor(msg tea.Msg) tea.Cmd {
	if dialog := m.currentDialog(); dialog != nil {
		return dialog.update(msg)
	}
	if m.panel != nil {
		return m.panel.update(msg)
	}
	before := m.editor.Value()
	row, col := m.editor.Line(), m.editor.Column()
	var cmd tea.Cmd
	m.editor, cmd = m.editor.Update(msg)
	if before != m.editor.Value() {
		m.editorRevision++
		m.resetHistoryNavigation()
		m.layout()
		m.suggest(false)
	} else if row != m.editor.Line() || col != m.editor.Column() {
		m.suggest(false)
	}
	return cmd
}

func (m *model) submit(followUp bool) tea.Cmd {
	text := m.editor.Value()
	trimmed := strings.TrimSpace(text)
	if trimmed == "" && len(m.images) == 0 {
		if !followUp && m.startupPaused && len(m.initial) > 0 && !m.busy() && m.bash == nil {
			if m.hasPending() {
				m.notice = "Use /resume before sending startup prompts"
				return nil
			}
			m.startupPaused = false
			return m.startInitial()
		}
		return nil
	}
	if rest, shell := strings.CutPrefix(trimmed, "!"); shell {
		command, exclude := strings.CutPrefix(rest, "!")
		return m.runBash(text, strings.TrimSpace(command), exclude)
	}
	if m.bash != nil {
		m.notice = "Wait for the shell result before sending"
		return nil
	}
	if rest, slash := strings.CutPrefix(trimmed, "/"); slash {
		name, args := rest, ""
		if i := strings.IndexFunc(rest, unicode.IsSpace); i >= 0 {
			name, args = rest[:i], strings.TrimSpace(rest[i:])
		}
		if _, resource := m.expandSkill(text); resource {
			return m.send(text, followUp)
		}
		if cmd, handled := m.runSlash(text, name, args, m.hostCommand(name)); handled {
			return cmd
		}
	}
	return m.send(text, followUp)
}

func (m *model) runSlash(text, name, args string, commands sdk.Commands) (tea.Cmd, bool) {
	if commands != nil {
		if m.hostCancel != nil {
			m.notice = "A command is already running"
			return nil, true
		}
		m.acceptInput(text)
		if name == "effort" {
			if host, ok := commands.(effortHost); ok {
				if args == "" {
					m.selectEffort(host)
					return nil, true
				}
				return m.setEffort(host, args), true
			}
		}
		if name == "trust" && args == "" {
			if host, ok := commands.(projectTrustHost); ok {
				m.showProjectTrust(commands, host)
				return nil, true
			}
		}
		return m.runHost(commands, name, args), true
	}
	cmd, handled := m.command(name, args)
	if handled {
		m.acceptInput(text)
	}
	return cmd, handled
}

type hostDone struct {
	name, output, previousPath, forkText string
	err                                  error
}

func (m *model) hostCommand(name string) sdk.Commands {
	for _, commands := range m.commands {
		if commands != nil && slices.Contains(commands.Names(), name) {
			return commands
		}
	}
	return nil
}

func (m *model) runHost(commands sdk.Commands, name, args string) tea.Cmd {
	return m.runHostOperation(name, "", func(ctx context.Context) (string, error) { return commands.Run(ctx, name, args) })
}

func (m *model) runHostOperation(name, forkText string, run func(context.Context) (string, error)) tea.Cmd {
	if changesSession(name) {
		m.sessionChanging()
	}
	ctx, cancel := context.WithCancel(m.ctx)
	m.hostCancel = cancel
	m.notice = "Running /" + name
	previousPath := m.conversationPath()
	return func() tea.Msg {
		output, err := run(ctx)
		m.inbox.post(hostDone{name: name, output: output, previousPath: previousPath, forkText: forkText, err: err})
		return nil
	}
}

func (m *model) command(name, args string) (tea.Cmd, bool) {
	switch name {
	case "quit":
		return m.quit(), true
	case "hotkeys":
		m.showHelp()
	case "settings":
		m.showSettings()
	case "tree":
		m.showTree()
	case "fork":
		m.showForkPicker()
	case "copy":
		return m.copy(m.transcript.lastAssistant()), true
	case "model":
		if args == "" {
			return m.selectModel(), true
		}
		return m.setModel(args), true
	case "compact":
		return m.compact(args), true
	case "resume":
		if args == "list" {
			return m.showResume(), true
		}
		if args != "" {
			m.notice = "Usage: /resume [list]"
			return nil, true
		}
		return m.resumeCurrentOrSaved(), true
	case "tasks":
		return m.openTasks(), true
	case "debug":
		return m.debug(), true
	default:
		return nil, false
	}
	return nil, true
}

func (m *model) acceptInput(text string) {
	if text != "" && (len(m.inputHistory) == 0 || m.inputHistory[len(m.inputHistory)-1] != text) {
		m.inputHistory = append(m.inputHistory, text)
	}
	m.editorRevision++
	m.editor.Reset()
	m.completion = nil
	m.layout()
	m.resetHistoryNavigation()
}

func (m *model) resetHistoryNavigation() {
	m.historyIndex = -1
	m.historyDraft = ""
}

func (m *model) browseHistory(delta int) {
	end := len(m.inputHistory)
	if end == 0 || (delta > 0 && m.historyIndex < 0) {
		return
	}
	if m.historyIndex < 0 {
		m.historyDraft = m.editor.Value()
		m.historyIndex = end
	}
	m.historyIndex = min(end, max(0, m.historyIndex+delta))
	if m.historyIndex == end {
		m.editorRevision++
		m.editor.SetValue(m.historyDraft)
		m.resetHistoryNavigation()
	} else {
		m.editorRevision++
		m.editor.SetValue(m.inputHistory[m.historyIndex])
	}
	m.editor.MoveToEnd()
	m.layout()
}

type clipboardDone struct {
	text string
	err  error
}

func (m *model) copySelection() tea.Cmd {
	if m.editor.HasSelection() {
		return m.copy(m.editor.SelectedText())
	}
	return m.copy(m.transcript.lastAssistant())
}

func (m *model) copy(text string) tea.Cmd {
	if strings.TrimSpace(text) == "" {
		m.notice = "Nothing to copy"
		return nil
	}
	if runtime.GOOS != "darwin" {
		m.notice = "Sent to terminal clipboard"
		return tea.SetClipboard(text)
	}
	return func() tea.Msg {
		cmd := exec.CommandContext(m.ctx, "/usr/bin/pbcopy")
		cmd.Stdin = strings.NewReader(text)
		return clipboardDone{text: text, err: cmd.Run()}
	}
}

func (m *model) compact(args string) tea.Cmd {
	c, ok := m.convo.(sdk.Compactor)
	if !ok {
		m.notice = "Conversation does not support compaction"
		return nil
	}
	if m.busy() {
		m.notice = "Wait for the conversation to finish before compacting"
		return nil
	}
	const keep = 4
	if args != "" {
		custom, ok := m.convo.(sdk.InstructedCompactor)
		if !ok {
			m.notice = "Custom compaction instructions are unavailable"
			return nil
		}
		return m.startOperation("Compacting", func(ctx context.Context) error { return custom.CompactWithInstructions(ctx, keep, args) })
	}
	return m.startOperation("Compacting", func(ctx context.Context) error { return c.Compact(ctx, keep) })
}

func (m *model) resume() tea.Cmd {
	return m.resumeSelection(0)
}

func (m *model) resumeSelection(selection uint64) tea.Cmd {
	selected, hasSelected := m.convo.(sdk.SelectionResumer)
	useSelected := selection != 0 && hasSelected
	resumer, hasResume := m.convo.(sdk.Resumer)
	if !useSelected && !hasResume {
		m.notice = "Conversation does not support resuming"
		return nil
	}
	if m.busy() || m.hostCancel != nil || m.bash != nil {
		m.notice = "Conversation is busy"
		return nil
	}
	provider, hasStatus := m.convo.(sdk.SessionStatusProvider)
	return m.startOperation("Resuming", func(ctx context.Context) error {
		if useSelected {
			return selected.ResumeSelection(ctx, selection)
		}
		if hasStatus && selection != 0 {
			status, err := provider.SessionStatus(ctx)
			if err != nil {
				return err
			}
			if status.SelectionID != selection {
				return sdk.ErrSelectionChanged
			}
		}
		return resumer.Resume(ctx)
	})
}

func (m *model) hostResult(result hostDone) {
	m.hostCancel()
	m.hostCancel = nil
	if result.err != nil {
		m.notice = errorNotice(result.err, true)
		return
	}
	pathChanged := result.previousPath != m.conversationPath()
	if pathChanged {
		m.loadPreferences()
		m.loadBindings()
	}
	if pathChanged || result.name == "new" && m.conversationPath() == "" {
		m.scrollback.next = 0
		m.loadHistory()
		m.loadInputHistory()
		m.following = true
		m.usage = agent.Usage{}
		m.layout()
		m.refresh()
	}
	m.updateCurrentModel("")
	m.notice = ""
	if result.name == "fork" && result.forkText != "" {
		m.editorRevision++
		m.editor.SetValue(result.forkText)
		m.editor.MoveToEnd()
		m.layout()
		m.notice = "Forked to new session"
		return
	}
	if result.output == "" {
		m.notice = fmt.Sprintf("/%s completed", result.name)
		return
	}
	m.transcript.appendMessage("", agent.Message{Content: []agent.Block{{Type: "text", Text: result.output}}}, "/"+result.name)
	m.refresh()
}

func (m *model) loadInputHistory() {
	m.inputHistory = nil
	for _, row := range m.transcript.rows {
		if row.title == "" && row.message.Role == "user" {
			text := textOf(row.message)
			if strings.TrimSpace(text) != "" {
				m.inputHistory = append(m.inputHistory, text)
			}
		}
	}
	m.resetHistoryNavigation()
}

func (m *model) conversationPath() string {
	if c, ok := m.convo.(interface{ Path() string }); ok {
		return c.Path()
	}
	return ""
}
