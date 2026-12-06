package tui

import (
	"context"
	"strings"
	"testing"

	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/dura/agent"
)

// externalNonDurableConvo implements only the minimal sdk.Conversation contract
// (no SessionStatusProvider, no durable engine) to verify public tui.Run support
// for embedded non-durable conversations.
type externalNonDurableConvo struct{}

func (externalNonDurableConvo) PromptMessage(context.Context, agent.Message) error { return nil }
func (externalNonDurableConvo) Steer(string) error                                 { return nil }
func (externalNonDurableConvo) FollowUp(string) error                              { return nil }
func (externalNonDurableConvo) Abort()                                             {}
func (externalNonDurableConvo) Busy() bool                                         { return false }
func (externalNonDurableConvo) Messages() []agent.Message                          { return nil }
func (externalNonDurableConvo) Subscribe(func(agent.Event)) func()                 { return func() {} }

func TestNonDurableExternalConversationStreamingAndInterrupt(t *testing.T) {
	m := newModel(context.Background(), externalNonDurableConvo{}, nil, nil, nil)
	m.resize(80, 24)
	if m.durableSession() {
		t.Fatal("external sdk.Conversation without durable status must not be treated as durableSession")
	}

	// Simulate streaming partial assistant output + in-flight tool followed by an abrupt EventAgentEnd.
	m.event(agent.Event{Type: agent.EventAgentStart})
	m.event(agent.Event{Type: agent.EventMessageStart, Message: &agent.Message{Role: "assistant"}})
	m.event(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "partial reply"}})
	callBlock := agent.Block{Type: "tool_call", ID: "c1", Name: "search"}
	m.event(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: "c1", ToolName: "search", Block: &callBlock})
	if m.activity != "Running tool" {
		t.Fatalf("activity during tool = %q, want Running tool", m.activity)
	}

	// On EventAgentEnd for a non-durable conversation, partial assistant output and in-flight tool are finalized/interrupted.
	m.event(agent.Event{Type: agent.EventAgentEnd, Error: "interrupted"})
	m.refresh()
	if m.activity != "" {
		t.Fatalf("activity after EventAgentEnd = %q, want empty", m.activity)
	}
	view := ansi.Strip(m.View().Content)
	if !strings.Contains(view, "partial reply") {
		t.Fatalf("expected partial assistant output preserved in view, got:\n%s", view)
	}
	if !strings.Contains(view, "search") {
		t.Fatalf("expected interrupted tool call rendered in view, got:\n%s", view)
	}

	// Minimal sdk.Conversation mocks explicitly report unsupported /tasks and /resume without silent degradation.
	m.openTasks()
	if m.panel != nil || !strings.Contains(m.notice, "/tasks is available in durable sessions") {
		t.Fatalf("non-durable /tasks: panel=%v notice=%q", m.panel, m.notice)
	}
	m.resume()
	if !strings.Contains(m.notice, "does not support resuming") {
		t.Fatalf("non-durable /resume: notice=%q", m.notice)
	}
}
