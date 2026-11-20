package tui

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
)

type debugLine struct {
	Cells int    `json:"cells"`
	ANSI  string `json:"ansi"`
}

type terminalDiagnostics struct {
	Width       int         `json:"width"`
	Height      int         `json:"height"`
	Mode        string      `json:"mode"`
	Theme       string      `json:"theme"`
	Model       string      `json:"model"`
	SessionPath string      `json:"sessionPath,omitempty"`
	Offset      int         `json:"scrollOffset"`
	Following   bool        `json:"following"`
	Messages    int         `json:"activeMessages"`
	Viewport    []debugLine `json:"viewport"`
}

func (m *model) debug() tea.Cmd {
	if m.hostCancel != nil {
		m.notice = "A command is already running"
		return nil
	}
	mode := "fullscreen"
	if m.regularScreen {
		mode = "regular"
	}
	d := terminalDiagnostics{
		Width: m.width, Height: m.height, Mode: mode, Theme: m.theme,
		Model: m.currentModel, SessionPath: m.conversationPath(), Offset: m.viewport.YOffset(),
		Following: m.following, Messages: len(m.convo.Messages()),
	}
	for line := range strings.SplitSeq(m.viewport.View(), "\n") {
		d.Viewport = append(d.Viewport, debugLine{Cells: ansi.StringWidth(line), ANSI: line})
	}
	return m.runHostOperation("debug", "", func(ctx context.Context) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return d.write()
	})
}

func (d terminalDiagnostics) write() (string, error) {
	file, err := os.CreateTemp("", "gopi-debug-*.json")
	if err != nil {
		return "", err
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := errors.Join(encoder.Encode(d), file.Close()); err != nil {
		os.Remove(file.Name())
		return "", err
	}
	return file.Name(), nil
}
