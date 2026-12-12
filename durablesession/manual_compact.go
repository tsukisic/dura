package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

func (s *Session) startManualCompaction(ctx context.Context, keepLast int) (err error) {
	op, _, err := s.begin(ctx, true)
	if err != nil {
		return err
	}
	reason, _ := transcript.CompactionOptions(ctx)
	end := agent.Event{Type: agent.EventCompactionEnd, Reason: reason}
	defer func() { err = s.endOperation(op, end, err) }()
	if keepLast < 0 {
		return errors.New("keepLast must be non-negative")
	}

	s.mu.Lock()
	request := s.newRequest()
	s.mu.Unlock()
	var id durable.TaskID
	err = s.rt.Transaction(op.ctx, func(tx *durable.Tx) error {
		state, err := s.readStateTx(tx)
		if err != nil {
			return err
		}
		if state.Active != 0 {
			return sdk.ErrBusy
		}
		input := newCompactionInput(ctx, request, state.head(), keepLast)
		submission := input.submission(request.ID)
		submission.ConversationID = s.conversationID()
		id, err = tx.Submit(submission)
		if err != nil {
			return err
		}
		state.Active = id
		return s.putStateTx(tx, state)
	})
	if err != nil {
		s.releasePin()
		return err
	}
	s.mu.Lock()
	s.pending = id
	s.mu.Unlock()
	err = s.drive(op, id)
	end = s.manualCompactionEvent(reason, err)
	return err
}

func (s *Session) resumeManualCompaction(op *operation, task durable.Task) (agent.Event, error) {
	var input compactionInput
	if err := json.Unmarshal(task.Input, &input); err != nil {
		return agent.Event{}, fmt.Errorf("decode compaction input: %w", err)
	}
	err := s.drive(op, task.ID)
	return s.manualCompactionEvent(input.Reason, err), err
}

func (s *Session) manualCompactionEvent(reason string, err error) agent.Event {
	end := agent.Event{Type: agent.EventCompactionEnd, Reason: reason}
	if err != nil {
		end.Error = err.Error()
		return end
	}
	s.mu.Lock()
	entry := s.entries[len(s.entries)-1]
	message := s.messages[0]
	s.mu.Unlock()
	end.EntryID, end.StopReason, end.Usage = entry.ID, entry.StopReason, entry.Usage
	end.Message = &message
	return end
}

func readCompactionResult(task durable.Task) (compactionResult, error) {
	var result compactionResult
	switch {
	case task.Status == durable.Completed:
		if err := json.Unmarshal(task.Result, &result); err != nil {
			return result, fmt.Errorf("decode compaction result: %w", err)
		}
	case task.Status == durable.Canceled && task.Error != "" && task.Error != context.Canceled.Error():
		return result, errors.New(task.Error)
	case task.Status == durable.Canceled || task.Error == context.Canceled.Error():
		return result, context.Canceled
	case task.Error == transcript.ErrStoreConflict.Error():
		return result, transcript.ErrStoreConflict
	default:
		return result, fmt.Errorf("durable compaction %d %s: %s", task.ID, task.Status, task.Error)
	}
	return result, nil
}
