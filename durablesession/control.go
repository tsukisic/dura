package durablesession

import (
	"context"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

// Queue reads or clears the pending steering and follow-up inputs in one
// transaction. A paused task keeps the same queue after process restart.
func (s *Session) Queue(ctx context.Context, clear bool) (sdk.Queue, error) {
	var queue sdk.Queue
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		queue = sdk.QueueText(queuedToMessages(state.Steer), queuedToMessages(state.FollowUp))
		if clear && (len(state.Steer) > 0 || len(state.FollowUp) > 0) {
			state.Steer, state.FollowUp = nil, nil
			return tx.PutDocument(stateDocument, state)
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

func takeQueuedMessages(queue *[]QueuedMessage, mode sdk.QueueMode) []agent.Message {
	msgs := queuedToMessages(*queue)
	taken := sdk.TakeQueued(&msgs, mode)
	if mode == sdk.QueueAll {
		*queue = nil
	} else {
		(*queue)[0] = QueuedMessage{}
		*queue = (*queue)[1:]
		if len(*queue) == 0 {
			*queue = nil
		}
	}
	return taken
}
