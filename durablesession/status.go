package durablesession

import (
	"context"
	"errors"

	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/sdk"
)

const selectionID uint64 = 1

var _ sdk.SessionStatusProvider = (*Session)(nil)
var _ sdk.SelectionResumer = (*Session)(nil)
var _ sdk.TaskController = (*Session)(nil)

func (s *Session) ResumeSelection(ctx context.Context, selected uint64) error {
	if selected != selectionID {
		return sdk.ErrSelectionChanged
	}
	return s.Resume(ctx)
}

func (s *Session) SessionStatus(ctx context.Context) (sdk.SessionStatus, error) {
	status := sdk.SessionStatus{SelectionID: selectionID, Engine: "durable"}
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
