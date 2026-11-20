package durablesession

import (
	"context"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/session"
)

// Queue reads or clears the pending steering and follow-up inputs in one
// transaction. A paused task keeps the same queue after process restart.
func (s *Session) Queue(ctx context.Context, clear bool) (session.Queue, error) {
	var queue session.Queue
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		queue = session.QueueText(state.Steer, state.FollowUp)
		if clear && (len(state.Steer) > 0 || len(state.FollowUp) > 0) {
			state.Steer, state.FollowUp = nil, nil
			return tx.PutDocument(stateDocument, state)
		}
		return nil
	})
	return queue, err
}

func (s *Session) RecordBash(ctx context.Context, record session.BashRecord) error {
	return s.editHistory(ctx, agent.EventMessageEnd, func(ctx context.Context, history *session.Session) error {
		return history.RecordBash(ctx, record)
	})
}

func (s *Session) CompactWithInstructions(ctx context.Context, keepLast int, instructions string) error {
	return s.Compact(session.WithCompactionInstructions(ctx, instructions), keepLast)
}

func (s *Session) Controls() *session.Controls { return s.controls }

// SteerMessage queues text and images for the next turn.
func (s *Session) SteerMessage(message agent.Message) error { return s.enqueueMessage(message, true) }

// FollowUpMessage queues text and images after the current exchange.
func (s *Session) FollowUpMessage(message agent.Message) error {
	return s.enqueueMessage(message, false)
}
