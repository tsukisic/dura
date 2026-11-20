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
