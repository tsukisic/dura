package tui

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"charm.land/bubbles/v2/textarea"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/tsukisic/gopi/sdk"
)

type extensionScope struct {
	id                   string
	lifetime             context.Context
	config               *sdk.UICall
	footer               *sdk.UIPresentation
	editorUI             *sdk.UIPresentation
	editorOff            bool
	watchingAutocomplete bool
}

func extensionKeyPrefix(req sdk.UIRequest) string {
	if req.Scope != "" {
		return req.Scope + "\x00"
	}
	return req.Source + "\x00"
}

func (m *model) trackExtensionScope(call *sdk.UICall) *extensionScope {
	id := call.Request.Scope
	for _, scope := range m.extensionUI.scopes {
		if scope.id == id {
			return scope
		}
	}
	scope := &extensionScope{id: id, lifetime: call.Lifetime}
	m.extensionUI.scopes = append(m.extensionUI.scopes, scope)
	if call.Lifetime != nil {
		go func(ctx context.Context, inbox *inbox) {
			select {
			case <-call.Lifetime.Done():
				inbox.post(extensionUIReset{scope: id})
			case <-ctx.Done():
			}
		}(m.ctx, m.inbox)
	}
	return scope
}

func (m *model) resetExtensionScope(id string) tea.Cmd {
	u := &m.extensionUI
	u.scopes = slices.DeleteFunc(u.scopes, func(scope *extensionScope) bool { return scope.id == id })
	prefix := id + "\x00"
	maps.DeleteFunc(u.status, func(key, _ string) bool { return strings.HasPrefix(key, prefix) })
	maps.DeleteFunc(u.widgets, func(key string, _ sdk.UIRequest) bool { return strings.HasPrefix(key, prefix) })
	if u.noticeScope == id {
		if u.notice == m.notice {
			m.notice = ""
		}
		u.noticeScope, u.notice = "", ""
	}
	if u.gesture != nil && u.gesture.scope.id == id {
		m.cancelExtensionGesture()
	}
	maps.DeleteFunc(u.renders, func(_ extensionRenderKey, value extensionRenderResult) bool { return value.scope.id == id })
	before := len(m.transcript.rows)
	m.transcript.rows = slices.DeleteFunc(m.transcript.rows, func(row transcriptRow) bool {
		return row.extensionEntry != nil && row.scope == id
	})
	if len(m.transcript.rows) != before {
		m.invalidateExtensionRenders()
	}
	var focus tea.Cmd
	if dialog := u.current(); dialog != nil && dialog.call.Request.Scope == id {
		focus = m.removeExtensionDialog(dialog.call.Request.ID)
	}
	m.applyExtensionEditor()
	return focus
}

func (s *extensionScope) alive() bool { return s.lifetime == nil || s.lifetime.Err() == nil }

func (m *model) extensionEditor() *extensionScope {
	for _, scope := range m.extensionUI.scopes {
		if scope.config != nil && !scope.editorOff && scope.alive() && scope.config.Request.Config.Editor != nil {
			return scope
		}
	}
	return nil
}

func (m *model) applyExtensionEditor() {
	m.editor.Prompt = "› "
	m.editor.Placeholder = "Message GoPi"
	if scope := m.extensionEditor(); scope != nil {
		config := scope.config.Request.Config.Editor
		if config.Prompt != nil {
			m.editor.Prompt = singleLine(*config.Prompt)
			if m.editor.Prompt != "" {
				m.editor.Prompt = clipLine(m.editor.Prompt, max(1, m.width-2)) + " "
			}
		}
		if config.Placeholder != nil {
			m.editor.Placeholder = singleLine(*config.Placeholder)
		}
	}
	if m.width < 4 {
		m.editor.Prompt = ""
	}
	prompt := m.editor.Prompt
	m.editor.SetPromptFunc(lipgloss.Width(prompt), func(info textarea.PromptInfo) string {
		if info.LineNumber == 0 {
			return prompt
		}
		return ""
	})
	m.editor.SetWidth(m.width)
	m.layout()
}

func (m *model) extensionEditorLines() []string {
	if m.panel != nil || m.extensionUI.current() != nil || m.height <= 4 {
		return nil
	}
	if scope := m.extensionEditor(); scope != nil && scope.editorUI != nil {
		lines := extensionLines(*scope.editorUI, m.width, m.colors)
		return lines[:min(len(lines), max(1, m.height/4))]
	}
	return nil
}

func (m *model) footerHeight() int {
	if m.extensionUI.current() != nil || m.panel != nil {
		return 1
	}
	return max(1, len(m.extensionFooter()))
}

func (m *model) extensionFooter() []string {
	for _, scope := range m.extensionUI.scopes {
		if scope.footer != nil && scope.alive() {
			lines := extensionLines(*scope.footer, m.width, m.colors)
			return lines[:min(len(lines), max(1, m.height/4))]
		}
	}
	return nil
}

func extensionLines(presentation sdk.UIPresentation, width int, colors palette) []string {
	var lines []string
	if presentation.Title != "" {
		lines = append(lines, clipLine(colors.heading.Render(singleLine(presentation.Title)), width))
	}
	for _, line := range presentation.Lines {
		lines = append(lines, wrapText(line, width, colors.text)...)
	}
	return lines
}

type extensionGesture struct {
	scope         *extensionScope
	cancel        context.CancelFunc
	action        sdk.UIAction
	key           tea.KeyPressMsg
	draftRevision uint64
	line, column  int
}

type extensionGestureDone struct {
	gesture *extensionGesture
	result  sdk.UIActionResult
	err     error
}

func (m *model) extensionGesture(msg tea.KeyPressMsg, allowShortcut bool) (tea.Cmd, bool) {
	key := sdk.NormalizeUIKey(msg.Keystroke())
	var owner *extensionScope
	kind := "shortcut"
	if scope := m.extensionEditor(); scope != nil && slices.Contains(scope.config.Request.Config.Editor.Keys, key) {
		owner, kind = scope, "editor"
	} else if allowShortcut {
		for _, scope := range m.extensionUI.scopes {
			if scope.alive() && scope.config != nil &&
				slices.ContainsFunc(scope.config.Request.Config.Shortcuts, func(binding sdk.UIShortcut) bool { return binding.Key == key }) {
				owner = scope
				break
			}
		}
	}
	if owner == nil {
		return nil, false
	}
	if m.extensionUI.gesture != nil {
		return nil, kind == "shortcut"
	}
	action := sdk.UIAction{Kind: kind, Key: key, Text: msg.Text}
	if kind == "editor" {
		action.Draft = m.editor.Value()
	}
	ctx, cancel := context.WithCancel(m.ctx)
	gesture := &extensionGesture{
		scope: owner, cancel: cancel, action: action, key: msg,
		draftRevision: m.editorRevision, line: m.editor.Line(), column: m.editor.Column(),
	}
	m.extensionUI.gesture = gesture
	config := owner.config
	return func() tea.Msg {
		result, err := config.Invoke(ctx, action)
		return extensionGestureDone{gesture: gesture, result: result, err: err}
	}, true
}

func (m *model) cancelExtensionGesture() {
	if gesture := m.extensionUI.gesture; gesture != nil {
		gesture.cancel()
		m.extensionUI.gesture = nil
	}
}

func (m *model) finishExtensionGesture(done extensionGestureDone) tea.Cmd {
	gesture := done.gesture
	if m.extensionUI.gesture != gesture {
		return nil
	}
	m.cancelExtensionGesture()
	if !gesture.scope.alive() {
		return nil
	}
	if done.err != nil {
		m.notice = fmt.Sprintf("Extension UI %s: %v", gesture.action.Key, done.err)
		if gesture.action.Kind == "editor" {
			gesture.scope.editorOff = true
			m.applyExtensionEditor()
		}
		return nil
	}
	if gesture.action.Kind != "editor" || m.extensionEditor() != gesture.scope {
		return nil
	}
	if done.result.Restore {
		gesture.scope.editorOff = true
	} else if done.result.Presentation != nil {
		gesture.scope.editorUI = done.result.Presentation
	}
	m.applyExtensionEditor()
	if gesture.draftRevision != m.editorRevision ||
		gesture.line != m.editor.Line() || gesture.column != m.editor.Column() {
		return nil
	}
	var completion tea.Cmd
	if done.result.Draft != nil {
		m.editorRevision++
		m.editor.SetValue(safeText(*done.result.Draft))
		m.editor.MoveToEnd()
		m.resetHistoryNavigation()
		m.layout()
		completion = m.suggest(false)
	}
	if done.result.Submit && m.extensionUI.current() == nil && m.panel == nil {
		return m.submit(false)
	}
	if done.result.PassThrough && m.extensionUI.current() == nil && m.panel == nil {
		return tea.Batch(completion, m.keyDefault(gesture.key))
	}
	return completion
}

func (m *model) pendingEditorInput(msg tea.Msg) bool {
	gesture := m.extensionUI.gesture
	if gesture == nil || gesture.action.Kind != "editor" || m.panel != nil || m.extensionUI.current() != nil {
		return false
	}
	if key, ok := msg.(tea.KeyPressMsg); ok {
		switch m.actions[normalizeKey(key.Keystroke())] {
		case "app.interrupt", "app.clear":
			gesture.scope.editorOff = true
			m.cancelExtensionGesture()
			m.applyExtensionEditor()
			return true
		}
	}
	m.extensionUI.editorInput = append(m.extensionUI.editorInput, msg)
	const maxPendingInputs = 64
	if len(m.extensionUI.editorInput) == maxPendingInputs {
		gesture.scope.editorOff = true
		m.cancelExtensionGesture()
		m.applyExtensionEditor()
	}
	return true
}

func (m *model) drainExtensionEditorInput() tea.Cmd {
	u := &m.extensionUI
	var cmds []tea.Cmd
	for u.gesture == nil && len(u.editorInput) > 0 && m.panel == nil && u.current() == nil {
		msg := u.editorInput[0]
		u.editorInput[0] = nil
		u.editorInput = u.editorInput[1:]
		if key, ok := msg.(tea.KeyPressMsg); ok {
			cmds = append(cmds, m.key(key))
		} else {
			cmds = append(cmds, m.updateEditor(msg))
		}
	}
	return tea.Sequence(cmds...)
}
