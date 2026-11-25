package tui

import (
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
)

func TestLocalDialogsPreserveDraftAndMaskCredentials(t *testing.T) {
	m := newModel(t.Context(), idleConversation{}, &inbox{ready: make(chan struct{}, 1)}, nil, nil)
	m.editor.SetValue("saved draft")
	var response *string
	show := func(dialog Dialog) {
		response = nil
		dialog.Context = t.Context()
		dialog.Respond = func(value *string) {
			response = value
		}
		m.Update(inboxBatch{dialogRequest{dialog}})
	}
	show(Dialog{ID: "trust", Title: "Trust project?", Options: []string{"Deny", "Trust once"}})
	m.Update(tea.KeyPressMsg{Code: tea.KeyDown})
	m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	if response == nil || *response != "Trust once" {
		t.Fatal("trust selection did not reach the caller")
	}

	show(Dialog{ID: "key", Title: "API key", Input: true, Password: true})
	const secret = "fixture-key"
	m.Update(tea.PasteMsg{Content: secret})
	if view := m.View().Content; strings.Contains(view, secret) || !strings.Contains(view, strings.Repeat("•", len(secret))) {
		t.Fatal("credential input was not masked")
	}
	m.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	if response == nil || *response != secret {
		t.Fatal("credential input did not reach the caller")
	}
	if m.currentDialog() != nil || m.editor.Value() != "saved draft" {
		t.Fatal("closing dialogs did not restore the editor")
	}
}
