package tui

import (
	"image/color"
	"testing"

	tea "charm.land/bubbletea/v2"
)

func TestTerminalControlsSelectionAndBackground(t *testing.T) {
	m := newModel(t.Context(), idleConversation{}, nil, nil, nil)
	for _, regular := range []bool{false, true} {
		m.regularScreen = regular
		if mode := m.View().MouseMode; mode != tea.MouseModeNone {
			t.Fatalf("regular=%v, app captured mouse in mode %d", regular, mode)
		}
	}
	m.defaultColors["success"] = "#005533"
	m.applyTheme()
	darkBand := m.resolvedColors["userMessageBg"]
	m.Update(tea.BackgroundColorMsg{Color: color.White})
	if m.resolvedColors["userMessageBg"] == darkBand || m.resolvedColors["success"] != "#005533" {
		t.Fatalf("light terminal with custom success color: %v", m.resolvedColors)
	}
	m.Update(tea.BackgroundColorMsg{Color: color.Black})
	if m.resolvedColors["userMessageBg"] != darkBand {
		t.Fatalf("dark terminal used %q for user input", m.resolvedColors["userMessageBg"])
	}
}
