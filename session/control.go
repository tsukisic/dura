package session

import (
	"context"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
)

func (s *Session) Queue(ctx context.Context, clear bool) (Queue, error) {
	if err := ctx.Err(); err != nil {
		return Queue{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil {
		return sdk.QueueText(nil, nil), nil
	}
	queue := sdk.QueueText(s.active.steer, s.active.followUp)
	if clear {
		s.active.steer, s.active.followUp = nil, nil
	}
	return queue, nil
}

func (s *Session) Controls() *Controls { return s.controls }

type controlledProvider struct {
	next     agent.Provider
	controls *Controls
	event    func(agent.Event)
	reason   string
}

func (p controlledProvider) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return p.controls.StreamWithRetry(ctx, func(ctx context.Context, emit func(agent.Block) error) (agent.Reply, error) {
		return p.next.Stream(ctx, req, emit)
	}, emit, sdk.RetryEvents{Emit: p.event, SummaryReason: p.reason})
}

// SteerMessage queues text and images for the next turn.
func (s *Session) SteerMessage(message agent.Message) error { return s.enqueueMessage(message, true) }

// FollowUpMessage queues text and images after the current exchange.
func (s *Session) FollowUpMessage(message agent.Message) error {
	return s.enqueueMessage(message, false)
}
