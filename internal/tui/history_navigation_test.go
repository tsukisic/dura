package tui

import (
	"context"
	"fmt"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/dura/agent"
)

func TestTranscriptSearchThenJumpBetweenUserMessages(t *testing.T) {
	m := newModel(context.Background(), idleConversation{}, &inbox{ready: make(chan struct{}, 1)}, nil, nil)
	m.resize(80, 12)
	text := func(role, value string) agent.Message {
		return agent.Message{Role: role, Content: []agent.Block{{Type: "text", Text: value}}}
	}
	var reply strings.Builder
	for i := range 20 {
		fmt.Fprintf(&reply, "Answer line %d.\n", i)
	}
	for i, msg := range []agent.Message{
		text("user", "First question"), text("assistant", reply.String()),
		text("user", "Second question"), text("assistant", reply.String()+"Tail marker"),
	} {
		m.transcript.complete(fmt.Sprint(i), msg)
	}
	m.refresh()
	m.editor.SetValue("draft")

	key := func(code rune, mod tea.KeyMod) {
		t.Helper()
		m.Update(tea.KeyPressMsg(tea.Key{Code: code, Mod: mod}))
	}
	visible := func(text string) {
		t.Helper()
		if body := m.viewport.View(); !strings.Contains(body, text) {
			t.Fatalf("viewport does not contain %q: %s", text, body)
		}
	}

	key('f', tea.ModCtrl|tea.ModShift)
	if m.navigation.search == nil {
		t.Fatal("ctrl+shift+f did not open search")
	}
	m.Update(tea.PasteMsg{Content: "tail MARKER"})
	visible("Tail marker")
	key(tea.KeyEscape, 0)
	key(tea.KeyUp, tea.ModCtrl)
	visible("Second question")
	key(tea.KeyUp, tea.ModCtrl)
	visible("First question")
	key(tea.KeyDown, tea.ModCtrl)
	visible("Second question")
	key(tea.KeyDown, tea.ModCtrl)
	visible("Tail marker")
	if !m.following || m.editor.Value() != "draft" {
		t.Fatal("navigation did not restore following and retain the draft")
	}
}

func TestRegularScrollbackWaitsForAnnouncedToolAndSkipsReplayedEntries(t *testing.T) {
	m := newModel(context.Background(), idleConversation{}, &inbox{ready: make(chan struct{}, 1)}, nil, nil)
	m.regularScreen = true
	m.scrollback.ready = true
	prompt := agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "First prompt"}}}
	result := agent.Message{Role: "tool", ToolCallID: "tool", Content: []agent.Block{{Type: "text", Text: "Tool output"}}}
	m.transcript.complete("first", prompt)
	m.transcript.toolEvent(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: "tool", ToolName: "test"})
	m.transcript.complete("second", agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "Later reply"}}})
	m.refresh()
	if printed := strings.Join(m.scrollback.pending, "\n"); !strings.Contains(printed, "First prompt") || strings.Contains(printed, "Later reply") {
		t.Fatalf("first output batch: %s", printed)
	}
	m.scrollback.pending = nil
	m.transcript.complete("result", result)
	m.refresh()
	if printed := ansi.Strip(strings.Join(m.scrollback.pending, "\n")); !strings.Contains(printed, "✓ test\n\n• Later reply") {
		t.Fatalf("completed output batch: %s", printed)
	}
	split := m.renderTranscriptRange(2, 3, false)
	if got := ansi.Strip(strings.Join(split, "\n")); !strings.HasPrefix(got, "\n• Later reply") {
		t.Fatalf("assistant following a printed tool: %q", got)
	}

	m.scrollback.pending = nil
	m.scrollback.next = 0
	m.transcript = newTranscript()
	m.transcript.complete("first", prompt)
	m.transcript.complete("result", result)
	m.transcript.complete("branch", agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "Branch prompt"}}})
	m.refresh()
	if printed := ansi.Strip(strings.Join(m.scrollback.pending, "\n")); !strings.Contains(printed, "Branch prompt") ||
		strings.Contains(printed, "✓ Tool") || strings.Contains(printed, "First prompt") {
		t.Fatalf("replayed output batch: %s", printed)
	}
}
