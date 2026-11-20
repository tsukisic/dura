// Package sdk exposes the session operations used by GoPi's clients.
// Applications can implement the same contract with a different execution engine.
package sdk

import (
	"context"

	"github.com/tsukisic/gopi/agent"
)

// Conversation accepts one active prompt. Steer joins the current exchange at
// a turn boundary and FollowUp runs after it. Abort cancels active execution.
// A canceled prompt context ends the caller's wait. A durable engine can
// retain unfinished work and resume it before admitting the next prompt.
// Use Abort to request cancellation of the active exchange.
// Unsubscribing a viewer only detaches its listener.
// EventAgentAttemptStart and EventAgentAttemptEnd describe recovery runs within
// a prompt. EventAgentEnd describes completion of the session-level prompt.
type Conversation interface {
	PromptMessage(context.Context, agent.Message) error
	Steer(string) error
	FollowUp(string) error
	Abort()
	Busy() bool
	Messages() []agent.Message
	Subscribe(func(agent.Event)) func()
}

// MessageQueue accepts structured user input, including images, at the same
// turn boundaries as Conversation.Steer and Conversation.FollowUp.
type MessageQueue interface {
	SteerMessage(agent.Message) error
	FollowUpMessage(agent.Message) error
}

// Resumer continues a conversation from its saved state.
type Resumer interface {
	Resume(context.Context) error
}

// Compactor summarizes older history and keeps recent messages in context.
type Compactor interface {
	Compact(ctx context.Context, keepLast int) error
}

// InstructedCompactor accepts a focus for the generated summary.
type InstructedCompactor interface {
	CompactWithInstructions(ctx context.Context, keepLast int, instructions string) error
}

// SessionForker opens a new session before the selected user message.
type SessionForker interface {
	ForkAt(ctx context.Context, entryID string) (string, error)
}

// Commands exposes host-specific actions to frontends. Names omits the leading
// slash. Run returns text to display and may emit conversation events.
type Commands interface {
	Names() []string
	Run(ctx context.Context, name, args string) (string, error)
}
