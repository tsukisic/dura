package tui

import (
	"context"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
)

type idleConversation struct{}

func (idleConversation) PromptMessage(context.Context, agent.Message) error { return nil }
func (idleConversation) Steer(string) error                                 { return nil }
func (idleConversation) FollowUp(string) error                              { return nil }
func (idleConversation) Abort()                                             {}
func (idleConversation) Busy() bool                                         { return false }
func (idleConversation) Messages() []agent.Message                          { return nil }
func (idleConversation) Subscribe(func(agent.Event)) func()                 { return func() {} }

func TestExtensionDialogsAndDisplay(t *testing.T) {
	ctx := context.Background()
	m := newModel(ctx, idleConversation{}, &inbox{ready: make(chan struct{}, 1)}, nil, nil)
	ui := sdk.NewUI()
	defer ui.Close()
	requests := ui.Requests()
	submit := func(ctx context.Context, req sdk.UIRequest) *sdk.UICall {
		t.Helper()
		call, err := ui.Submit(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		m.Update(inboxBatch{extensionUIRequest{<-requests}})
		return call
	}
	key := func(code rune, mod tea.KeyMod) {
		m.Update(tea.KeyPressMsg(tea.Key{Code: code, Mod: mod}))
	}
	m.editor.SetValue("saved draft")
	status := "Working"
	submit(ctx, sdk.UIRequest{Method: sdk.UIStatus, StatusKey: "activity", StatusText: &status})
	submit(ctx, sdk.UIRequest{Method: sdk.UIWidget, WidgetKey: "info", WidgetPlacement: "aboveEditor", WidgetLines: []string{"widget line"}})
	submit(ctx, sdk.UIRequest{Method: sdk.UINotify, Message: "test notice"})
	view := m.View().Content
	if !strings.Contains(view, status) || !strings.Contains(view, "test notice") ||
		strings.Index(view, "widget line") < 0 || strings.Index(view, "widget line") >= strings.Index(view, "saved draft") {
		t.Fatalf("extension display missing: %q", view)
	}
	submit(ctx, sdk.UIRequest{Method: sdk.UIStatus, StatusKey: "activity"})
	submit(ctx, sdk.UIRequest{Method: sdk.UIWidget, WidgetKey: "info"})
	view = m.View().Content
	if strings.Contains(view, status) || strings.Contains(view, "widget line") {
		t.Fatalf("clear left display state: %q", view)
	}

	confirm := submit(ctx, sdk.UIRequest{ID: "confirm", Method: sdk.UIConfirm, Title: "Confirm change"})
	if !strings.Contains(m.View().Content, "Confirm change") {
		t.Fatal("confirmation title is missing")
	}
	key(tea.KeyEnter, 0)
	if response := confirm.Wait(); response.Confirmed == nil || *response.Confirmed {
		t.Fatalf("confirmation default: %+v", response)
	}
	options := submit(ctx, sdk.UIRequest{ID: "select", Method: sdk.UISelect, Options: []string{"first", "second"}})
	key(tea.KeyDown, 0)
	key(tea.KeyEnter, 0)
	if response := options.Wait(); response.Value == nil || *response.Value != "second" {
		t.Fatalf("selection: %+v", response)
	}
	password := submit(ctx, sdk.UIRequest{ID: "password", Method: sdk.UIInput, Password: true, Title: "API key"})
	secret := "fixture-secret"
	m.Update(tea.PasteMsg{Content: secret})
	rendered := m.View().Content
	if strings.Contains(rendered, secret) || !strings.Contains(rendered, "••") {
		t.Fatal("password dialog did not mask the credential")
	}
	key(tea.KeyEnter, 0)
	if response := password.Wait(); response.Value == nil || *response.Value != secret {
		t.Fatal("password dialog did not return the entered credential")
	}
	if m.editor.Value() != "saved draft" || len(m.inputHistory) != 0 || len(m.transcript.rows) != 0 {
		t.Fatal("dialog modified chat draft, history or transcript")
	}

	editor := submit(ctx, sdk.UIRequest{ID: "editor", Method: sdk.UIEditor, Prefill: "first line"})
	key(tea.KeyEnter, 0)
	m.Update(tea.PasteMsg{Content: "second line"})
	key('s', tea.ModCtrl)
	if response := editor.Wait(); response.Value == nil || !strings.Contains(*response.Value, "\nsecond line") {
		t.Fatalf("multiline editor: %+v", response)
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	canceled := submit(canceledCtx, sdk.UIRequest{ID: "cancel", Method: sdk.UIInput})
	cancel()
	if response := canceled.Wait(); !response.Cancelled {
		t.Fatal("canceled context returned a value")
	}
	m.Update(inboxBatch{extensionUICanceled{id: "cancel"}})
	if m.extensionUI.current() != nil {
		t.Fatal("canceled dialog remained visible")
	}
}
