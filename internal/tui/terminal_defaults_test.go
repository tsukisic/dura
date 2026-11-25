package tui

import (
	"image/color"
	"testing"

	tea "charm.land/bubbletea/v2"
)

func TestTerminalMouseMode(t *testing.T) {
	m := newModel(t.Context(), idleConversation{}, nil, nil, nil)
	if view := m.View(); !view.AltScreen || view.MouseMode != tea.MouseModeCellMotion {
		t.Fatal("fullscreen must receive wheel and selection gestures by default")
	}
	m.regularScreen = true
	if view := m.View(); view.AltScreen || view.MouseMode != tea.MouseModeNone {
		t.Fatal("regular mode must leave scrolling and selection to the terminal")
	}
}

func TestTerminalControlsBackground(t *testing.T) {
	m := newModel(t.Context(), idleConversation{}, nil, nil, nil)
	darkBand := m.colors.user.GetBackground()
	darkStatus := m.colors.success.GetForeground()
	m.Update(tea.BackgroundColorMsg{Color: color.White})
	if m.colors.user.GetBackground() == darkBand || m.colors.success.GetForeground() == darkStatus {
		t.Fatal("light terminal did not apply the light palette")
	}
	m.Update(tea.BackgroundColorMsg{Color: color.Black})
	if m.colors.user.GetBackground() != darkBand || m.colors.success.GetForeground() != darkStatus {
		t.Fatal("dark terminal did not restore the dark palette")
	}
}
