package durablesession

import (
	"context"
	"crypto/rand"
	"fmt"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/transcript"
)

type admission struct {
	submission durable.TurnSubmission
	start      generationStart
	entries    []transcript.Entry
	queued     []inboxItem
	traceID    string
}

// admitSubmission writes the new generation and its transcript input after
// the caller has checked reentry and prepared the turn in the same transaction.
func (s *Session) admitSubmission(tx *durable.Tx, state *persistedState, in admission) (durable.TurnSubmission, error) {
	sub := in.submission
	if sub.Kind == "" {
		sub.Kind = durable.SubmissionKindInput
	}
	sub.IsPrimary = true
	convID := sub.ConversationID
	key := sub.TurnKey
	child := convID != durable.RootConversationID
	if child {
		key = convID + ":" + key
	}
	id, err := tx.Submit(durable.Submission{
		Key: key, Kind: generationKind, Version: schemaVersion, Input: in.start,
		ConversationID: convID, Background: child,
	})
	if err != nil {
		return durable.TurnSubmission{}, err
	}
	state.Active, state.Aborted, state.TurnCount = id, false, 0
	state.LastFailedToolSig, state.ConsecutiveToolFailures = "", 0
	// A retry carries the failed generation's retained BeforePrompt injection in
	// its start request, so the new generation opens with the same
	// <prompt_context>; any fresh admission drops the previous failure's residue.
	state.ActivePromptContext = in.start.Request.PromptContext
	state.PromptContextEntryID = in.start.Request.PromptContextEntryID
	state.RetainedPromptContext, state.RetainedPromptContextEntryID = "", ""
	if state.TraceID == "" || (!child && in.traceID != "") {
		state.TraceID = in.traceID
		if state.TraceID == "" {
			state.TraceID = rand.Text()
		}
	}
	if state.SessionID == "" {
		state.SessionID = rand.Text()
	}
	if err := s.clearConversationProgress(tx, convID, true); err != nil {
		return durable.TurnSubmission{}, err
	}
	for i := range in.entries {
		entry := &in.entries[i]
		entry.ParentID = state.head()
		if err := appendEntryConv(tx, convID, state, entry); err != nil {
			return durable.TurnSubmission{}, err
		}
	}
	if len(in.queued) > 0 {
		inputs := in.entries[len(in.entries)-len(in.queued):]
		// Keep the final user entry as the turn anchor, including for a retry.
		for i, item := range in.queued {
			primary := i == len(inputs)-1
			receipt, err := attachQueuedInput(tx, convID, item, id, inputs[i].ID, primary)
			if err != nil {
				return durable.TurnSubmission{}, err
			}
			if primary {
				sub = receipt
			}
		}
		return sub, nil
	}
	if len(in.entries) == 0 {
		if err := putStateConv(tx, convID, *state); err != nil {
			return durable.TurnSubmission{}, err
		}
	} else if sub.Kind == durable.SubmissionKindInput {
		if sub.UserEntryID == "" {
			sub.UserEntryID = in.entries[len(in.entries)-1].ID
		}
		sub.PlacedEntryID = sub.UserEntryID
	}
	sub.GenerationID, sub.Status = id, durable.SubmissionRunning
	return tx.PutSubmission(sub)
}

// validateSubmission checks that a replay can use the existing receipt without
// repairing state or installing a new request pin.
func validateSubmission(task durable.Task, state persistedState, sub durable.TurnSubmission, convID string) error {
	// The idle document no longer carries the local abort flag. A Failed
	// receipt with context.Canceled can represent either submission outcome.
	expected := generationSubmissionStatus(task, false)
	if task.Status == durable.Failed && task.Error == context.Canceled.Error() && sub.Status == durable.SubmissionCanceled {
		expected = durable.SubmissionCanceled
	}
	if !sub.IsPrimary || task.Kind != generationKind || task.ConversationID != convID || sub.ConversationID != convID ||
		sub.Status != expected || task.Status.Terminal() == (state.Active == task.ID) ||
		(task.Status.Terminal() && sub.Error != task.Error) {
		return fmt.Errorf("durablesession: inconsistent submission %q for generation %d: task=%s submission=%s active=%d",
			sub.TurnKey, task.ID, task.Status, sub.Status, state.Active)
	}
	return nil
}

func validateSubmissionReplay(tx *durable.Tx, state persistedState, sub durable.TurnSubmission) error {
	task, err := tx.GetTask(sub.GenerationID)
	if err != nil {
		return err
	}
	return validateSubmission(task, state, sub, sub.ConversationID)
}
