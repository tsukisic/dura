package tui

import (
	"context"
	"slices"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/gopi/sdk"
)

type slashCompletionConversation struct{ idleConversation }

func (slashCompletionConversation) SetModel(string) error { return nil }

type slashCompletionHost struct{ executed string }

func (*slashCompletionHost) Names() []string { return []string{"review", "open", "session"} }
func (*slashCompletionHost) CanRunWithoutArgs(name string) bool {
	return name != "open"
}
func (*slashCompletionHost) ExpandPromptInput(input string) (string, bool) {
	return "Review the current change", strings.TrimSpace(input) == "/review"
}
func (h *slashCompletionHost) Run(_ context.Context, name, args string) (string, error) {
	h.executed = name + ":" + args
	return "", nil
}

func TestSlashCompletionKeys(t *testing.T) {
	host := &slashCompletionHost{}
	m := newModel(t.Context(), slashCompletionConversation{}, &inbox{ready: make(chan struct{}, 1)}, nil, []sdk.Commands{host})
	key := func(code rune) tea.Cmd {
		_, cmd := m.Update(tea.KeyPressMsg(tea.Key{Code: code}))
		return cmd
	}
	paste := func(value string) {
		m.editor.Reset()
		m.Update(tea.PasteMsg{Content: value})
	}
	paste("/")
	for m.completion.index < len(m.completion.items)-1 && m.completion.items[m.completion.index].Value != "/model" {
		key(tea.KeyDown)
	}
	key(tea.KeyEnter)
	if m.panel == nil || m.panel.title != "Model" || m.editor.Value() != "" || m.op.name != "" {
		t.Fatalf("selecting /model left panel=%v draft=%q operation=%q", m.panel, m.editor.Value(), m.op.name)
	}
	key(tea.KeyEscape)

	paste("/mod")
	key(tea.KeyTab)
	if m.editor.Value() != "/model " || m.panel != nil || m.completion != nil {
		t.Fatalf("Tab left panel=%v draft=%q completion=%v", m.panel, m.editor.Value(), m.completion)
	}
	paste("/mod")
	key(tea.KeyEscape)
	if m.editor.Value() != "/mod" || m.completion != nil {
		t.Fatalf("Escape left draft=%q completion=%v", m.editor.Value(), m.completion)
	}

	for _, name := range []string{"open", "review"} {
		paste("/" + name[:2])
		key(tea.KeyEnter)
		if m.editor.Value() != "/"+name+" " || m.panel != nil || m.op.name != "" || m.hostCancel != nil {
			t.Fatalf("selecting /%s left draft=%q operation=%q host running=%t", name, m.editor.Value(), m.op.name, m.hostCancel != nil)
		}
	}

	paste("/ses")
	cmd := key(tea.KeyEnter)
	if cmd == nil || m.editor.Value() != "" || m.hostCancel == nil {
		t.Fatalf("selecting /session left draft=%q host running=%t", m.editor.Value(), m.hostCancel != nil)
	}
	cmd()
	if host.executed != "session:" {
		t.Fatalf("host ran %q", host.executed)
	}
}

func TestSlashCompletionRows(t *testing.T) {
	for _, regular := range []bool{false, true} {
		for _, height := range []int{24, 8} {
			m := newModel(t.Context(), slashCompletionConversation{}, nil, nil, nil)
			m.regularScreen = regular
			m.Update(tea.WindowSizeMsg{Width: 36, Height: height})
			m.Update(tea.PasteMsg{Content: "/"})
			var labels []string
			for line := range strings.SplitSeq(ansi.Strip(m.View().Content), "\n") {
				if strings.HasPrefix(line, "❯ /") || strings.HasPrefix(line, "  /") {
					labels = append(labels, strings.Fields(strings.TrimPrefix(line, "❯ "))[0])
				}
			}
			want := []string{"/copy", "/debug", "/fork", "/hotkeys", "/model", "/quit"}
			if height == 8 {
				want = want[:4]
				if regular {
					want = want[:3]
				}
			}
			if !slices.Equal(labels, want) {
				t.Fatalf("regular=%t height=%d: got %q, want %q", regular, height, labels, want)
			}
		}
	}
}

func TestSlashCompletionWithExtensionSuggestions(t *testing.T) {
	m := newModel(t.Context(), slashCompletionConversation{}, nil, nil, nil)
	items := []sdk.UIAutocompleteItem{{Value: "/zeta", Label: "Extension suggestion"}}
	m.extensionUI.autocompleteProviders = []*sdk.UICall{{
		Context: t.Context(),
		Request: sdk.UIRequest{Config: &sdk.UIConfig{
			Autocomplete: &sdk.UIAutocomplete{TriggerCharacters: []string{"/"}, Suggestions: &items},
		}},
	}}
	key := func(code rune) {
		m.Update(tea.KeyPressMsg(tea.Key{Code: code}))
	}
	_, pending := m.Update(tea.PasteMsg{Content: "/mo"})
	m.Update(pending())
	if m.completion.items[m.completion.index].Value != "/model" {
		t.Fatal("extension did not retain the built-in completion")
	}
	key(tea.KeyEnter)
	if m.panel == nil || m.panel.title != "Model" {
		t.Fatal("built-in completion did not open the model panel")
	}
	key(tea.KeyEscape)
	_, pending = m.Update(tea.PasteMsg{Content: "/"})
	key(tea.KeyDown)
	selected := m.completion.items[m.completion.index].Value
	m.Update(pending())
	if m.completion.items[m.completion.index].Value != selected {
		t.Fatal("extension result reset selection")
	}
	key(tea.KeyEscape)
	_, pending = m.Update(tea.PasteMsg{Content: "z"})
	m.Update(pending())
	key(tea.KeyTab)
	if m.editor.Value() != "/zeta" || m.op.name != "" {
		t.Fatalf("extension Tab left draft=%q operation=%q", m.editor.Value(), m.op.name)
	}
}
