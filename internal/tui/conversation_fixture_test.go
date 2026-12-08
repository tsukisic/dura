package tui

import (
	"context"

	"github.com/tsukisic/dura/agent"
)

type idleConversation struct{}

func (idleConversation) PromptMessage(context.Context, agent.Message) error { return nil }
func (idleConversation) Steer(string) error                                 { return nil }
func (idleConversation) FollowUp(string) error                              { return nil }
func (idleConversation) Abort()                                             {}
func (idleConversation) Busy() bool                                         { return false }
func (idleConversation) Messages() []agent.Message                          { return nil }
func (idleConversation) Subscribe(func(agent.Event)) func()                 { return func() {} }
