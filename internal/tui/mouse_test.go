package tui

import (
	"fmt"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	uv "github.com/charmbracelet/ultraviolet"
	"github.com/charmbracelet/x/ansi"
)

func TestFullscreenMouseWheelAndSelection(t *testing.T) {
	m := newModel(t.Context(), idleConversation{}, nil, nil, nil)
	lines := make([]string, 50)
	for i := range lines {
		lines[i] = fmt.Sprintf("line %02d", i)
	}
	const uri = "https://example.com/proof"
	lines[44] = "• \x1b[31m中文\x1b[0m " + ansi.SetHyperlink(uri) + "guide.md" + ansi.ResetHyperlink()
	lines[45] = "  second line"
	m.viewport.SetContentLines(lines)
	m.viewport.GotoBottom()
	offset := m.viewport.YOffset()
	m.Update(tea.MouseWheelMsg{Button: tea.MouseWheelUp})
	if got := m.viewport.YOffset(); got != offset-3 || m.following {
		t.Fatalf("wheel up left offset %d, following=%v, want %d, false", got, m.following, offset-3)
	}

	row := 44 - m.viewport.YOffset()
	first := tea.Mouse{X: 3, Y: row, Button: tea.MouseLeft} // Second cell of 中.
	last := tea.Mouse{X: 7, Y: row + 1, Button: tea.MouseLeft}
	m.Update(tea.MouseClickMsg(first))
	m.Update(tea.MouseMotionMsg(last))
	view := uv.NewStyledString(m.View().Content).Lines(ansi.WcWidth)
	if cell := view[row][2]; cell.Content != "中" || cell.Style.Attrs&uv.AttrReverse == 0 {
		t.Fatalf("wide character was not highlighted as one cell: %+v", cell)
	}
	if got := linkAt(view[row], 9); got != uri {
		t.Fatalf("highlighting changed the rendered OSC 8 link to %q", got)
	}
	_, copyCmd := m.Update(tea.MouseReleaseMsg(last))
	if got := m.selectedText(); got != "中文 guide.md\n  second" || copyCmd == nil {
		t.Fatalf("release selected %q with copy command %v", got, copyCmd != nil)
	}

	_, copyCmd = m.Update(tea.KeyPressMsg{Code: 'c', Mod: tea.ModCtrl})
	if copyCmd == nil || m.selectedText() == "" {
		t.Fatal("Ctrl+C should recopy the active selection")
	}
	m.Update(tea.MouseWheelMsg{Button: tea.MouseWheelDown})
	if got := m.viewport.YOffset(); got != offset || !m.following || m.selectedText() != "" {
		t.Fatalf("wheel down left offset %d, following=%v, selection=%q", got, m.following, m.selectedText())
	}
}

func TestFullscreenDoubleClickCopiesWord(t *testing.T) {
	m := newModel(t.Context(), idleConversation{}, nil, nil, nil)
	m.transcript.rows = []transcriptRow{{}}
	m.viewport.SetContentLines([]string{"prefix 中文{path/to_file.go}"})
	click := tea.Mouse{X: 9, Y: 0, Button: tea.MouseLeft} // Second cell of 中.
	m.Update(tea.MouseClickMsg(click))
	_, firstCopy := m.Update(tea.MouseReleaseMsg(click))
	m.Update(tea.MouseClickMsg(click))
	_, doubleCopy := m.Update(tea.MouseReleaseMsg(click))
	if firstCopy != nil || doubleCopy == nil || m.selectedText() != "中文" {
		t.Fatalf("first copy=%v, double copy=%v, selected %q", firstCopy != nil, doubleCopy != nil, m.selectedText())
	}

	// A changed frame must not leave a stale selection or copy the new text.
	m.viewport.SetContentLines([]string{"prefix another word"})
	if text := m.selectedText(); text != "" || strings.Contains(m.View().Content, "\x1b[7m") {
		t.Fatalf("changed frame retained stale selection %q", text)
	}
}

func TestFullscreenDragWithWheelContinuesSelection(t *testing.T) {
	m := newModel(t.Context(), idleConversation{}, nil, nil, nil)
	lines := make([]string, 60)
	for i := range lines {
		lines[i] = fmt.Sprintf("line %02d payload", i)
	}
	m.viewport.SetContentLines(lines)
	m.viewport.GotoBottom()
	startOffset := m.viewport.YOffset()

	// Press near the bottom of the viewport, then scroll up while holding the mouse button.
	startRow := m.viewport.Height() - 2
	startContentLine := startOffset + startRow
	m.Update(tea.MouseClickMsg{X: 15, Y: startRow, Button: tea.MouseLeft})
	m.Update(tea.MouseWheelMsg{X: 0, Y: 0, Button: tea.MouseWheelUp})
	m.Update(tea.MouseWheelMsg{X: 0, Y: 0, Button: tea.MouseWheelUp})

	if !m.selection.pressed || !m.selection.active() {
		t.Fatalf("wheel during drag broke selection: pressed=%v active=%v", m.selection.pressed, m.selection.active())
	}
	endOffset := m.viewport.YOffset()
	if endOffset >= startOffset {
		t.Fatalf("expected viewport to scroll up: start=%d end=%d", startOffset, endOffset)
	}

	_, copyCmd := m.Update(tea.MouseReleaseMsg{X: 0, Y: 0, Button: tea.MouseLeft})
	got := m.selectedText()
	wantFirst := fmt.Sprintf("line %02d payload", endOffset)
	wantLast := fmt.Sprintf("line %02d payload", startContentLine)
	if copyCmd == nil || !strings.HasPrefix(got, wantFirst) || !strings.HasSuffix(got, wantLast) {
		t.Fatalf("drag+wheel selection = %q (copyCmd=%v), want range %q .. %q", got, copyCmd != nil, wantFirst, wantLast)
	}
}
