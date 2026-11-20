package tui

import (
	"context"
	"maps"
	"slices"
	"strings"

	"charm.land/bubbles/v2/textarea"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/sdk"
)

type extensionUIRequest struct{ call *sdk.UICall }
type extensionUICanceled struct{ id string }
type extensionUIReset struct{ scope string }

func deliverExtensionUI(ctx context.Context, ui *sdk.UI, requests <-chan *sdk.UICall, inbox *inbox) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-ui.Done():
			return
		case call := <-requests:
			inbox.post(extensionUIRequest{call})
		}
	}
}

type extensionUIState struct {
	dialogs               []*extensionDialog
	status                map[string]string
	widgets               map[string]sdk.UIRequest
	scopes                []*extensionScope
	autocompleteProviders []*sdk.UICall
	noticeScope           string
	notice                string
	gesture               *extensionGesture
	editorInput           []tea.Msg
	renders               map[extensionRenderKey]extensionRenderResult
	rendering             bool
	renderScheduled       bool
	historyRevision       uint64
}

func (u *extensionUIState) current() *extensionDialog {
	if len(u.dialogs) == 0 {
		return nil
	}
	return u.dialogs[0]
}

type extensionDialog struct {
	call   *sdk.UICall
	stop   func() bool
	index  int
	input  *textinput.Model
	editor *textarea.Model
}

func (m *model) extensionRequest(call *sdk.UICall) tea.Cmd {
	req := call.Request
	u := &m.extensionUI
	if call.Lifetime != nil && call.Lifetime.Err() != nil {
		return nil
	}
	editor := m.extensionEditor()
	scope := m.trackExtensionScope(call)
	switch req.Method {
	case sdk.UIConfigure:
		if gesture := u.gesture; gesture != nil && gesture.action.Kind == "editor" && gesture.scope == scope {
			m.cancelExtensionGesture()
		}
		scope.config = call
		scope.footer = req.Config.Footer
		scope.editorUI, scope.editorOff = nil, false
		if m.extensionEditor() != editor && u.gesture != nil && u.gesture.action.Kind == "editor" {
			m.cancelExtensionGesture()
		}
		m.invalidateExtensionRenders()
		m.applyExtensionEditor()
		if call.HasAutocomplete() && !scope.watchingAutocomplete && call.AutocompleteContext != nil {
			scope.watchingAutocomplete = true
			go func() {
				select {
				case <-call.AutocompleteContext.Done():
					m.inbox.post(extensionAutocompleteReset{scope: req.Scope})
				case <-m.ctx.Done():
				}
			}()
		}
		return m.configureAutocomplete(call)
	case sdk.UIFooter:
		scope.footer = req.Presentation
		m.layout()
	case sdk.UIEntry:
		m.transcript.rows = append(m.transcript.rows, transcriptRow{extensionEntry: req.Entry, scope: req.Scope})

	case sdk.UINotify:
		u.noticeScope = req.Scope
		m.notice = singleLine(req.Message)
		switch req.NotifyType {
		case "warning":
			m.notice = "Warning: " + m.notice
		case "error":
			m.notice = "Error: " + m.notice
		}
		u.notice = m.notice
	case sdk.UIStatus:
		if u.status == nil {
			u.status = make(map[string]string)
		}
		key := extensionKeyPrefix(req) + req.StatusKey
		if req.StatusText == nil {
			delete(u.status, key)
		} else {
			u.status[key] = singleLine(*req.StatusText)
		}
	case sdk.UIWidget:
		if u.widgets == nil {
			u.widgets = make(map[string]sdk.UIRequest)
		}
		key := extensionKeyPrefix(req) + req.WidgetKey
		if len(req.WidgetLines) == 0 {
			delete(u.widgets, key)
		} else {
			u.widgets[key] = req
		}
		m.layout()
	default:
		if call.Context.Err() != nil {
			return nil
		}
		dialog := &extensionDialog{call: call}
		dialog.stop = context.AfterFunc(call.Context, func() {
			m.inbox.post(extensionUICanceled{id: req.ID})
		})
		u.dialogs = append(u.dialogs, dialog)
		if u.current() == dialog {
			return m.focusExtensionDialog()
		}
	}
	return nil
}

func (m *model) focusExtensionDialog() tea.Cmd {
	dialog := m.extensionUI.current()
	if dialog == nil {
		m.layout()
		return nil
	}
	req := dialog.call.Request
	var focus tea.Cmd
	switch req.Method {
	case sdk.UIConfirm:
		dialog.index = 1
	case sdk.UIComponent:
		dialog.index = 0
	case sdk.UIInput:
		input := textinput.New()
		input.Placeholder = singleLine(req.Placeholder)
		input.SetVirtualCursor(true)
		if req.Password {
			input.EchoMode = textinput.EchoPassword
			input.EchoCharacter = '•'
		} else {
			input.SetValue(req.Prefill)
		}
		dialog.input = &input
		focus = dialog.input.Focus()
	case sdk.UIEditor:
		editor := textarea.New()
		editor.SetVirtualCursor(true)
		editor.ShowLineNumbers = false
		editor.Prompt = ""
		editor.CharLimit = 0
		editor.SetValue(req.Prefill)
		dialog.editor = &editor
		focus = dialog.editor.Focus()
	}
	m.layout()
	return focus
}

func (m *model) removeExtensionDialog(id string) tea.Cmd {
	u := &m.extensionUI
	for i, dialog := range u.dialogs {
		if dialog.call.Request.ID == id {
			dialog.stop()
			u.dialogs = slices.Delete(u.dialogs, i, i+1)
			if i == 0 {
				for len(u.dialogs) != 0 && u.dialogs[0].call.Context.Err() != nil {
					u.dialogs[0].stop()
					u.dialogs = slices.Delete(u.dialogs, 0, 1)
				}
				return m.focusExtensionDialog()
			}
			return nil
		}
	}
	return nil
}

func (d *extensionDialog) update(msg tea.Msg) tea.Cmd {
	var cmd tea.Cmd
	if d.input != nil {
		*d.input, cmd = d.input.Update(msg)
	}
	if d.editor != nil {
		*d.editor, cmd = d.editor.Update(msg)
	}
	return cmd
}

func (m *model) extensionKey(dialog *extensionDialog, msg tea.KeyPressMsg) tea.Cmd {
	req := dialog.call.Request
	key := normalizeKey(msg.Keystroke())
	finish := func(result sdk.UIResponse) tea.Cmd {
		dialog.call.Respond(result)
		return m.removeExtensionDialog(req.ID)
	}
	if key == "esc" || key == "ctrl+c" {
		return finish(sdk.UIResponse{Cancelled: true})
	}
	if req.Method == sdk.UIConfirm {
		switch key {
		case "y", "n", "enter":
			confirmed := key == "y" || key == "enter" && dialog.index == 0
			return finish(sdk.UIResponse{Confirmed: &confirmed})
		case "up", "down", "left", "right", "tab":
			dialog.index = 1 - dialog.index
		}
		return nil
	}
	if req.Method == sdk.UISelect || req.Method == sdk.UIComponent {
		options := req.Options
		count := len(options)
		if req.Method == sdk.UIComponent {
			count = len(req.Choices)
		}
		switch key {
		case "up", "down":
			delta := 1
			if key == "up" {
				delta = -1
			}
			dialog.index = min(max(0, dialog.index+delta), count-1)
		case "enter":
			var value string
			if req.Method == sdk.UIComponent {
				value = req.Choices[dialog.index].ID
			} else {
				value = options[dialog.index]
			}
			return finish(sdk.UIResponse{Value: &value})
		}
		return nil
	}
	if dialog.input != nil && key == "enter" {
		value := dialog.input.Value()
		dialog.input.Reset()
		return finish(sdk.UIResponse{Value: &value})
	}
	if dialog.editor != nil && key == "ctrl+s" {
		value := dialog.editor.Value()
		return finish(sdk.UIResponse{Value: &value})
	}
	return dialog.update(msg)
}

func (d *extensionDialog) resize(width, height int) {
	if d.input != nil {
		d.input.SetWidth(max(1, width-3))
	}
	if d.editor != nil {
		d.editor.SetWidth(max(1, width))
		d.editor.SetHeight(max(1, height-2))
	}
}

func (d *extensionDialog) hint() string {
	switch d.call.Request.Method {
	case sdk.UIConfirm:
		return "Y yes  N no  Esc cancel"
	case sdk.UISelect, sdk.UIComponent:
		return "↑/↓ choose  Enter confirm  Esc cancel"
	case sdk.UIEditor:
		return "Ctrl+S submit  Esc cancel"
	default:
		return "Enter submit  Esc cancel"
	}
}

func (d *extensionDialog) render(width, height int, colors palette) string {
	req := d.call.Request
	lines := []string{clipLine(colors.heading.Render(singleLine(req.Title)), width)}
	if req.Method == sdk.UIComponent && req.Presentation != nil {
		lines = extensionLines(*req.Presentation, width, colors)
	}
	if req.Message != "" {
		lines = append(lines, clipLine(singleLine(req.Message), width))
	}
	if req.Method == sdk.UIComponent {
		// Keep room for a focused choice even in a short viewport.
		lines = lines[:min(len(lines), max(0, height-1))]
	}
	switch {
	case d.input != nil:
		lines = append(lines, clipLine(d.input.View(), width))
	case d.editor != nil:
		for _, line := range strings.Split(d.editor.View(), "\n") {
			lines = append(lines, clipLine(line, width))
		}
	default:
		options := req.Options
		if req.Method == sdk.UIComponent {
			options = make([]string, 0, len(req.Choices))
			for _, choice := range req.Choices {
				options = append(options, choice.Label)
			}
		}
		if req.Method == sdk.UIConfirm {
			options = []string{"Yes", "No"}
		}
		available := max(0, height-len(lines))
		start := max(0, d.index-available+1)
		for i := start; i < min(len(options), start+available); i++ {
			line := "  " + singleLine(options[i])
			if i == d.index {
				line = colors.active.Render("❯ " + singleLine(options[i]))
			}
			lines = append(lines, clipLine(line, width))
		}
	}
	for len(lines) < height {
		lines = append(lines, "")
	}
	return strings.Join(lines[:min(len(lines), height)], "\n")
}

func (m *model) extensionStatus() []string {
	status := m.extensionUI.status
	parts := make([]string, 0, len(status))
	for _, key := range slices.Sorted(maps.Keys(status)) {
		parts = append(parts, status[key])
	}
	return parts
}

func (m *model) extensionWidgetLines() (above, below []string) {
	widgets := m.extensionUI.widgets
	remaining := max(0, m.height/4)
	for _, key := range slices.Sorted(maps.Keys(widgets)) {
		req := widgets[key]
		for _, line := range req.WidgetLines {
			if remaining == 0 {
				return above, below
			}
			line = clipLine(singleLine(line), m.width)
			if req.WidgetPlacement == "belowEditor" {
				below = append(below, line)
			} else {
				above = append(above, line)
			}
			remaining--
		}
	}
	return above, below
}
