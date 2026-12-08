package tui

import (
	"context"
	"strings"
	"testing"

	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

type badgeCommands struct{ badge string }

func (b badgeCommands) Names() []string                                     { return nil }
func (b badgeCommands) Run(context.Context, string, string) (string, error) { return "", nil }
func (b badgeCommands) StatusBadge() string                                 { return b.badge }

type noopConvo struct{}

func (noopConvo) PromptMessage(context.Context, agent.Message) error { return nil }
func (noopConvo) Steer(string) error                                 { return nil }
func (noopConvo) FollowUp(string) error                              { return nil }
func (noopConvo) Abort()                                             {}
func (noopConvo) Busy() bool                                         { return false }
func (noopConvo) Messages() []agent.Message                          { return nil }
func (noopConvo) Subscribe(func(agent.Event)) func()                 { return func() {} }

func TestStatusBarDisplaysModeBadge(t *testing.T) {
	m := newModel(context.Background(), noopConvo{}, nil, nil, []sdk.Commands{badgeCommands{badge: "[readonly]"}})
	m.resize(80, 24)
	view := ansi.Strip(m.View().Content)
	if !strings.Contains(view, "[readonly]") {
		t.Fatalf("expected status bar to render [readonly] badge, got:\n%s", view)
	}
}
