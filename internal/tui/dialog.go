package tui

import (
	"context"
	"slices"
	"strings"

	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
)

// Dialog is a frontend request. Respond receives nil on cancellation.
type Dialog struct {
	Context  context.Context
	ID       string
	Title    string
	Options  []string
	Input    bool
	Password bool
	Respond  func(*string)
}

type dialogRequest struct{ call Dialog }
type dialogCanceled struct{ id string }

func (m *model) currentDialog() *terminalDialog {
	if len(m.dialogs) == 0 {
		return nil
	}
	return m.dialogs[0]
}

type terminalDialog struct {
	call  Dialog
	stop  func() bool
	index int
	input *textinput.Model
}

func (m *model) openDialog(call Dialog) tea.Cmd {
	if call.Context.Err() != nil {
		return nil
	}
	dialog := &terminalDialog{call: call}
	dialog.stop = context.AfterFunc(call.Context, func() {
		m.inbox.post(dialogCanceled{id: call.ID})
	})
	m.dialogs = append(m.dialogs, dialog)
	if m.currentDialog() == dialog {
		return m.focusDialog()
	}
	return nil
}

func (m *model) focusDialog() tea.Cmd {
	dialog := m.currentDialog()
	if dialog == nil {
		m.layout()
		return nil
	}
	req := dialog.call
	var focus tea.Cmd
	if req.Input {
		input := textinput.New()
		input.SetVirtualCursor(true)
		if req.Password {
			input.EchoMode = textinput.EchoPassword
			input.EchoCharacter = '•'
		}
		dialog.input = &input
		focus = dialog.input.Focus()
	}
	m.layout()
	return focus
}

func (m *model) removeDialog(id string) tea.Cmd {
	for i, dialog := range m.dialogs {
		if dialog.call.ID == id {
			dialog.stop()
			m.dialogs = slices.Delete(m.dialogs, i, i+1)
			if i == 0 {
				for len(m.dialogs) != 0 && m.dialogs[0].call.Context.Err() != nil {
					m.dialogs[0].stop()
					m.dialogs = slices.Delete(m.dialogs, 0, 1)
				}
				return m.focusDialog()
			}
			return nil
		}
	}
	return nil
}

func (d *terminalDialog) update(msg tea.Msg) tea.Cmd {
	var cmd tea.Cmd
	if d.input != nil {
		*d.input, cmd = d.input.Update(msg)
	}
	return cmd
}

func (m *model) dialogKey(dialog *terminalDialog, msg tea.KeyPressMsg) tea.Cmd {
	req := dialog.call
	key := normalizeKey(msg.Keystroke())
	finish := func(value *string) tea.Cmd {
		req.Respond(value)
		return m.removeDialog(req.ID)
	}
	if key == "esc" || key == "ctrl+c" {
		return finish(nil)
	}
	if !req.Input {
		options := req.Options
		switch key {
		case "up", "down":
			delta := 1
			if key == "up" {
				delta = -1
			}
			dialog.index = min(max(0, dialog.index+delta), len(options)-1)
		case "enter":
			value := options[dialog.index]
			return finish(&value)
		}
		return nil
	}
	if dialog.input != nil && key == "enter" {
		value := dialog.input.Value()
		dialog.input.Reset()
		return finish(&value)
	}
	return dialog.update(msg)
}

func (d *terminalDialog) resize(width int) {
	if d.input != nil {
		d.input.SetWidth(max(1, width-3))
	}
}

func (d *terminalDialog) hint() string {
	if d.call.Input {
		return "Enter submit  Esc cancel"
	}
	return "↑/↓ choose  Enter confirm  Esc cancel"
}

func (d *terminalDialog) render(width, height int, colors palette) string {
	req := d.call
	lines := []string{clipLine(colors.heading.Render(singleLine(req.Title)), width)}
	switch {
	case d.input != nil:
		lines = append(lines, clipLine(d.input.View(), width))
	default:
		options := req.Options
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
