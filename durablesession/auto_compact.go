package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/transcript"
)

const phaseCompaction = "compaction"

type compactionWait struct {
	Request       requestState   `json:"request"`
	TaskID        durable.TaskID `json:"taskId"`
	OverflowError string         `json:"overflowError,omitempty"`
}

func (s *Session) startModelCompaction(
	ctx context.Context, task *durable.TaskContext, request requestState, reason string, keepLast int, overflow error,
) error {
	wait := compactionWait{Request: request}
	if overflow != nil {
		wait.Request.OverflowRetried = true
		wait.OverflowError = overflow.Error()
	} else {
		wait.Request.PreflightDone = true
	}
	ctx = transcript.WithCompactionReason(ctx, reason)
	return task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		input := newCompactionInput(ctx, request, state.head(), keepLast)
		// A generation task can prepare multiple model requests after tool use.
		wait.TaskID, err = tx.Child(input.submission(request.ID + ":compaction:" + reason))
		if err != nil {
			return err
		}
		return tx.Wait(phaseCompaction, wait, wait.TaskID)
	})
}

func (s *Session) afterModelCompaction(ctx context.Context, task *durable.TaskContext) error {
	state, err := s.readTaskState(ctx)
	if err != nil {
		return err
	}
	if state.Aborted {
		err := task.Commit(ctx, func(tx *durable.Tx) error {
			return finishTask(tx, &state, context.Canceled.Error())
		})
		if err == nil {
			s.notifyTurnEnd(task.Task().ID, "canceled", context.Canceled.Error())
		}
		return err
	}
	wait, err := readCompactionWait(task.Task())
	if err != nil {
		return err
	}
	child, err := task.GetTask(ctx, wait.TaskID)
	if err != nil {
		return err
	}
	if wait.OverflowError != "" {
		result, err := readCompactionResult(child)
		if err != nil {
			reason := errors.Join(errors.New(wait.OverflowError), err)
			return s.failModel(ctx, task, fmt.Errorf("stream assistant response: %w", reason))
		}
		if result.EntryID == "" {
			reason := errors.Join(errors.New(wait.OverflowError), transcript.ErrNothingToCompact)
			return s.failModel(ctx, task, fmt.Errorf("stream assistant response: %w", reason))
		}
	}
	err = task.Commit(ctx, func(tx *durable.Tx) error {
		return tx.Checkpoint(phaseModel, wait.Request)
	})
	if err == nil && wait.OverflowError != "" && s.setModelAttemptEnded(false) {
		s.emit(agent.Event{Type: agent.EventAgentAttemptStart})
	}
	return err
}

func cancelModelCompaction(tx *durable.Tx, task durable.Task) error {
	if task.Phase != phaseCompaction {
		return nil
	}
	wait, err := readCompactionWait(task)
	if err != nil {
		return err
	}
	return tx.Cancel(wait.TaskID, context.Canceled.Error())
}

func readCompactionWait(task durable.Task) (compactionWait, error) {
	var wait compactionWait
	if err := json.Unmarshal(task.Checkpoint, &wait); err != nil {
		return wait, fmt.Errorf("decode compaction wait: %w", err)
	}
	return wait, nil
}
