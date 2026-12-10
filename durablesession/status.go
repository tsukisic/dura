package durablesession

import (
	"context"
	"errors"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
)

var _ sdk.SessionStatusProvider = (*Session)(nil)
var _ sdk.DirectTaskController = (*Session)(nil)

func (s *Session) SessionStatus(ctx context.Context) (sdk.SessionStatus, error) {
	status := sdk.SessionStatus{Engine: "durable"}
	var progress Progress
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil || state.Active == 0 {
			return err
		}
		status.HasPending = true
		task, err := tx.GetTask(state.Active)
		if err != nil || task.Kind != generationKind || task.Status.Terminal() {
			return err
		}
		status.GenerationID = int64(state.Active)
		if !s.Busy() {
			runnable, err := tx.HasRunnableForeground()
			if err != nil {
				return err
			}
			status.Parked = !runnable
		}
		doc, err := tx.Document(liveDocument)
		if errors.Is(err, durable.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		progress, err = decodeProgress(doc)
		return err
	})
	if err != nil {
		return sdk.SessionStatus{}, err
	}
	if status.HasPending {
		if live, ok := s.liveActiveSnapshot(); ok {
			progress = live
		}
	}
	status.Progress = sessionProgress(progress)
	return status, nil
}

func sessionProgress(progress Progress) *sdk.SessionProgress {
	if progress.Assistant == nil && len(progress.Tools) == 0 {
		return nil
	}
	// decodeProgress unmarshals a fresh message, including nested blocks and
	// raw JSON. The caller owns that message and the projected tool slice.
	snapshot := &sdk.SessionProgress{}
	if assistant := progress.Assistant; assistant != nil {
		snapshot.Assistant = &sdk.AssistantProgress{
			RequestID: assistant.RequestID, Attempt: assistant.Attempt,
			Interrupted: assistant.Interrupted, Message: assistant.Message,
		}
	}
	if len(progress.Tools) > 0 {
		snapshot.Tools = make([]sdk.ToolProgress, len(progress.Tools))
		for i, tool := range progress.Tools {
			snapshot.Tools[i] = sdk.ToolProgress{
				RequestID: tool.RequestID, CallID: tool.CallID, Name: tool.Name, Index: tool.Index,
				TaskID: int64(tool.TaskID), Status: string(tool.Status), Output: tool.Output,
				DroppedBytes: tool.DroppedBytes, DroppedLines: tool.DroppedLines,
			}
		}
	}
	return snapshot
}
