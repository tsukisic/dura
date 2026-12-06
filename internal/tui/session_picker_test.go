package tui

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/dura/sdk"
)

type resumePickerHost struct {
	scopes []bool
	opened string
}

func (*resumePickerHost) Names() []string { return nil }

func (*resumePickerHost) Run(context.Context, string, string) (string, error) {
	return "", errors.New("resume should use OpenSession")
}

func (h *resumePickerHost) SavedSessions(_ context.Context, all bool) ([]sdk.SavedSession, error) {
	h.scopes = append(h.scopes, all)
	items := []sdk.SavedSession{{Path: "/tmp/local.sqlite", CWD: "/projects/local", Engine: "durable"}}
	if all {
		items = append(items, sdk.SavedSession{Path: "/tmp/remote.sqlite", ID: "original-id", CWD: "/projects/remote", Engine: "durable"})
	}
	return items, nil
}

func (h *resumePickerHost) OpenSession(_ context.Context, path string) error {
	h.opened = path
	return nil
}

func TestResumePickerTogglesScopeAndUsesTypedOpen(t *testing.T) {
	host := &resumePickerHost{}
	m := newModel(t.Context(), idleConversation{}, &inbox{ready: make(chan struct{}, 1)}, nil, []sdk.Commands{host})
	m.Update(tea.WindowSizeMsg{Width: 100, Height: 20})
	m.command("resume", "list")
	if view := ansi.Strip(m.View().Content); !strings.Contains(view, "current project") || !strings.Contains(view, "local.sqlite") || strings.Contains(view, "remote.sqlite") {
		t.Fatalf("current project view: %s", view)
	}
	m.panel.update(tea.PasteMsg{Content: "original-id"})
	m.Update(tea.KeyPressMsg(tea.Key{Code: tea.KeyTab}))
	if view := ansi.Strip(m.View().Content); !strings.Contains(view, "all projects") || !strings.Contains(view, "remote.sqlite") || !strings.Contains(view, "/projects/remote") || strings.Contains(view, "local.sqlite") {
		t.Fatalf("all projects view: %s", view)
	}
	_, cmd := m.Update(tea.KeyPressMsg(tea.Key{Code: tea.KeyEnter}))
	if cmd == nil {
		t.Fatal("no open operation")
	}
	cmd()
	if host.opened != "/tmp/remote.sqlite" || !slices.Equal(host.scopes, []bool{false, true}) {
		t.Fatalf("opened=%s scopes=%v", host.opened, host.scopes)
	}
}

type pendingPickerConversation struct {
	idleConversation
	resumed bool
}

func (*pendingPickerConversation) Path() string     { return "/tmp/local.sqlite" }
func (*pendingPickerConversation) HasPending() bool { return true }
func (c *pendingPickerConversation) Resume(context.Context) error {
	c.resumed = true
	return nil
}

func TestResumePickerContinuesSelectedPendingSession(t *testing.T) {
	host := &resumePickerHost{}
	conversation := &pendingPickerConversation{}
	m := newModel(t.Context(), conversation, &inbox{ready: make(chan struct{}, 1)}, nil, []sdk.Commands{host})
	m.command("resume", "list")
	_, cmd := m.Update(tea.KeyPressMsg(tea.Key{Code: tea.KeyEnter}))
	if cmd == nil || m.op.name != "Resuming" {
		t.Fatal("selecting the pending session did not start resume")
	}
	cmd()
	if !conversation.resumed || host.opened != "" {
		t.Fatalf("resumed=%t opened=%s", conversation.resumed, host.opened)
	}
}
