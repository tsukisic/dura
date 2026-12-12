package durablesession

import (
	"context"
	"log/slog"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
)

var _ sdk.SessionStatusProvider = (*Session)(nil)
var _ sdk.DirectTaskController = (*Session)(nil)

func (s *Session) SessionStatus(ctx context.Context) (sdk.SessionStatus, error) {
	status := sdk.SessionStatus{Engine: "durable"}
	var progress Progress
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		task, err := s.activeProgressTask(tx)
		if err != nil {
			return err
		}
		status.HasPending = task.ID != 0
		if task.Kind == generationKind && !task.Status.Terminal() {
			status.GenerationID = int64(task.ID)
			if !s.Busy() {
				reason, err := tx.GenerationStop(task.ID)
				if err != nil {
					return err
				}
				status.Parked = reason == durable.ForegroundExternal || reason == durable.ForegroundTimed
			}
		}
		progress, err = s.progressTx(tx, task)
		return err
	})
	if err != nil {
		return sdk.SessionStatus{}, err
	}
	status.Progress = sessionProgress(progress)
	return status, nil
}

func sessionProgress(progress Progress) *sdk.SessionProgress {
	if progress.Assistant == nil && len(progress.Tools) == 0 && progress.Retry == nil && progress.RunFailure == nil {
		return nil
	}
	// The caller owns the detached assistant message and projected tools.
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
	if retry := progress.Retry; retry != nil {
		snapshot.Retry = &sdk.RetryProgress{
			RequestID: retry.RequestID, Attempt: retry.Attempt, RetryAt: retry.RetryAt, Error: retry.Error,
		}
	}
	if failure := progress.RunFailure; failure != nil {
		snapshot.RunFailure = &sdk.RunFailure{
			Code: failure.Code, Category: failure.Category,
			Recoverable: failure.Recoverable, Message: failure.Message,
		}
	}
	return snapshot
}

// ReadRunFailureFromRaw projects the persisted run failure of a session from a
// read-only inspection, without opening SQLite.
func ReadRunFailureFromRaw(raw durable.RawInspection) *RunFailure {
	doc, ok := raw.Document(liveDocument.Key)
	if !ok {
		return nil
	}
	progress, err := decodeProgress(doc)
	if err != nil {
		slog.Warn("durablesession: decode run failure", "error", err)
	}
	if progress.RunFailure == nil {
		return nil
	}
	failure := *progress.RunFailure
	return &failure
}
