package userinput

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	"github.com/tsukisic/gopi/agent"
)

// Transform runs the input hook on an owned copy of a validated user message.
func Transform(ctx context.Context, provider agent.Provider, input agent.Message, validate func(agent.Message) error) (agent.Message, error) {
	if err := ctx.Err(); err != nil {
		return input, err
	}
	input, err := agent.TransformInput(ctx, provider, clone(input))
	if err != nil {
		return input, fmt.Errorf("transform input: %w", err)
	}
	if err := validate(input); err != nil {
		return input, fmt.Errorf("transformed input: %w", err)
	}
	return clone(input), ctx.Err()
}

func clone(input agent.Message) agent.Message {
	input.Content = slices.Clone(input.Content)
	for i := range input.Content {
		input.Content[i].ToolState = bytes.Clone(input.Content[i].ToolState)
	}
	return input
}

// Calls tracks provider calls made by queue admission alongside model requests.
// The session mutex protects registration and snapshots together with provider selection.
type Calls map[chan struct{}]context.CancelFunc

func (calls *Calls) Start(parent context.Context) (context.Context, chan struct{}) {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	if *calls == nil {
		*calls = make(Calls)
	}
	(*calls)[done] = cancel
	return ctx, done
}

func (calls Calls) Finish(done chan struct{}) {
	calls[done]()
	delete(calls, done)
	close(done)
}

func (calls Calls) Cancel() {
	for _, cancel := range calls {
		cancel()
	}
}

// Drained waits for the calls and requests present at the time of the snapshot.
func (calls Calls) Drained(running ...<-chan struct{}) <-chan struct{} {
	for done := range calls {
		running = append(running, done)
	}
	if len(running) == 1 {
		return running[0]
	}
	done := make(chan struct{})
	if len(running) == 0 {
		close(done)
	} else {
		go func() {
			for _, operation := range running {
				<-operation
			}
			close(done)
		}()
	}
	return done
}
