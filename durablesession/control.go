package durablesession

import (
	"context"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

// Queue reads or clears the pending steering and follow-up inputs in one
// transaction. Clearing preserves inputs marked QueueOnAbortKeep.
func (s *Session) Queue(ctx context.Context, clear bool) (sdk.Queue, error) {
	var queue sdk.Queue
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := s.readStateTx(tx)
		if err != nil {
			return err
		}
		var steering, followUp []agent.Message
		for _, item := range state.Inbox {
			switch item.Mode {
			case inboxSteer:
				steering = append(steering, item.Input.Message)
			case inboxFollowUp:
				followUp = append(followUp, item.Input.Message)
			}
		}
		queue = sdk.QueueText(steering, followUp)
		if clear {
			before := len(state.Inbox)
			if err := withdrawQueuedInputs(tx, s.conversationID(), &state, "queue cleared"); err != nil {
				return err
			}
			if len(state.Inbox) != before {
				return s.putStateTx(tx, state)
			}
		}
		return nil
	})
	return queue, err
}

func (s *Session) RecordBash(ctx context.Context, record transcript.BashRecord) (err error) {
	op, _, err := s.begin(ctx, true)
	if err != nil {
		return err
	}
	end := agent.Event{Type: agent.EventMessageEnd}
	defer func() { err = s.endOperation(op, end, err) }()

	entry := transcript.BashEntry(record)
	entry.Model = s.Model()
	tree, err := s.historyTree(op.ctx)
	if err != nil {
		return err
	}
	end.EntryID, err = s.appendHistoryEntry(op.ctx, tree, entry)
	if err == nil {
		end.Message = entry.Message
	}
	return err
}

func (s *Session) CompactWithInstructions(ctx context.Context, keepLast int, instructions string) error {
	return s.Compact(transcript.WithCompactionInstructions(ctx, instructions), keepLast)
}

func (s *Session) Controls() *sdk.Controls { return s.controls }

// SteerMessage queues text and images for the next turn.
func (s *Session) SteerMessage(message agent.Message) error {
	return s.enqueueMessage(message, true, "")
}

// FollowUpMessage queues text and images after the current exchange.
func (s *Session) FollowUpMessage(message agent.Message) error {
	return s.enqueueMessage(message, false, "")
}

// SteerKeep queues a steering message with onAbort="keep" so it survives explicit Abort().
func (s *Session) SteerKeep(message agent.Message) error {
	return s.enqueueMessage(message, true, QueueOnAbortKeep)
}

// FollowUpKeep queues a follow-up message with onAbort="keep" so it survives explicit Abort().
func (s *Session) FollowUpKeep(message agent.Message) error {
	return s.enqueueMessage(message, false, QueueOnAbortKeep)
}
