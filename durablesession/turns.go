package durablesession

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/transcript"
)

func hashTurnPrompt(prompt string) string {
	sum := sha256.Sum256([]byte(prompt))
	return hex.EncodeToString(sum[:])
}

func hashTurnMessage(msg agent.Message) (string, error) {
	raw, err := json.Marshal(msg)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func turnStatusFromTask(task durable.Task) string {
	switch task.Status {
	case durable.Completed:
		return "completed"
	case durable.Canceled:
		return "canceled"
	case durable.Failed, durable.Faulted, durable.Orphaned:
		return "failed"
	default:
		return "running"
	}
}

// turnRecordOf projects a durable submission plus its answer entry into the
// stable TurnRecord shape external callers already depend on.
func turnRecordOf(sub durable.TurnSubmission, summary string) TurnRecord {
	return TurnRecord{
		GenerationID: sub.GenerationID,
		UserEntryID:  sub.UserEntryID,
		InputHash:    sub.InputHash,
		Status:       string(sub.Status),
		Summary:      summary,
		Error:        sub.Error,
	}
}

// ReadTurn reads one keyed turn and the conversation's active generation
// from the same committed snapshot.
func ReadTurn(ctx context.Context, path, convID, key string) (rec TurnRecord, active durable.TaskID, found bool, err error) {
	err = durable.ReadSubmissionSnapshot(ctx, path, convID, key, func(view durable.SubmissionSnapshot) error {
		state, err := transcriptState(view.Document)
		if err != nil {
			return err
		}
		active, found = state.Active, view.Found
		if !found {
			return nil
		}
		var summary string
		if view.Answer.ID != "" {
			entry, err := decodeEntry(view.Answer)
			if err != nil {
				return err
			}
			summary = assistantText(entry)
		}
		rec = turnRecordOf(view.Submission, summary)
		return nil
	})
	return rec, active, found, err
}

func turnOutcomeWithSummary(sub durable.TurnSubmission, summary string) TurnOutcome {
	return TurnOutcome{
		GenerationID: sub.GenerationID,
		UserEntryID:  sub.UserEntryID,
		Status:       string(sub.Status),
		Summary:      summary,
		Error:        sub.Error,
	}
}

// hasTurnSubmission reports whether a turn key already has a durable row.
func (s *Session) hasTurnSubmission(ctx context.Context, turnKey string) (bool, error) {
	var found bool
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		_, err := tx.SubmissionByKey(durable.RootConversationID, turnKey)
		if errors.Is(err, durable.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		found = true
		return nil
	})
	return found, err
}

// readTurnSubmission reads one submission and materializes its answer summary
// via a single indexed entry lookup.
func (s *Session) readTurnSubmission(ctx context.Context, turnKey string) (durable.TurnSubmission, string, bool, error) {
	var sub durable.TurnSubmission
	var summary string
	var found bool
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		stored, err := tx.SubmissionByKey(durable.RootConversationID, turnKey)
		if errors.Is(err, durable.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		sub = stored
		found = true
		summary, err = submissionSummaryTx(tx, stored)
		return err
	})
	return sub, summary, found, err
}

// PromptWithKey atomically admits or resumes a keyed user turn.
//
// In a single SQLite transaction it checks the durable submissions row for
// turnKey:
//   - If already recorded with a different prompt hash, returns durable.ErrConflict.
//   - If already terminal (completed/failed/canceled), immediately returns the stored
//     TurnOutcome with zero transcript appends and zero model calls.
//   - If already admitted and still running, resumes driving the original generation
//     without appending a duplicate user entry.
//   - Otherwise admits a deterministic generation (Key=turnKey, RequestID=turnKey+":req:0"),
//     appends exactly one user entry, records the submission, and drives it.
//
// Terminal outcomes ("completed", "failed", "canceled") are returned in TurnOutcome
// with a nil error; parked generations return durabletool.ErrSessionParked; context
// cancellation or storage/admission failures return a non-nil error.
func (s *Session) PromptWithKey(ctx context.Context, turnKey string, prompt string) (outcome TurnOutcome, retErr error) {
	outcome, _, err := s.promptKeyedMessage(ctx, turnKey, textMessage("user", prompt), hashTurnPrompt(prompt))
	return outcome, err
}

// PromptMessageWithKey atomically admits or resumes a keyed user turn while
// preserving all agent.Message content blocks (text, images, etc.) and
// recording an auditable TurnOutcome on the durable submissions row.
// Unlike PromptWithKey, failed or canceled outcomes return a non-nil error so
// supervised ACP and queue callers observe provider/cancellation failures.
func (s *Session) PromptMessageWithKey(ctx context.Context, turnKey string, msg agent.Message) error {
	if err := validatePrompt(msg); err != nil {
		return err
	}
	cloned := transcript.CloneMessage(msg)
	inputHash, err := hashTurnMessage(cloned)
	if err != nil {
		return err
	}
	outcome, driveErr, err := s.promptKeyedMessage(ctx, turnKey, cloned, inputHash)
	if err != nil {
		return err
	}
	switch outcome.Status {
	case "completed":
		return nil
	case "canceled":
		if driveErr != nil {
			return driveErr
		}
		return context.Canceled
	case "failed":
		if driveErr != nil {
			return driveErr
		}
		if outcome.Error != "" {
			return errors.New(outcome.Error)
		}
		return fmt.Errorf("durable turn %q failed", turnKey)
	default:
		return driveErr
	}
}

func (s *Session) promptKeyedMessage(ctx context.Context, turnKey string, message agent.Message, inputHash string) (outcome TurnOutcome, driveErr error, retErr error) {
	turnKey = strings.TrimSpace(turnKey)
	if turnKey == "" {
		return TurnOutcome{}, nil, errors.New("durable session requires a non-empty turn key")
	}
	if err := validatePrompt(message); err != nil {
		return TurnOutcome{}, nil, err
	}
	message = transcript.CloneMessage(message)

	op, pending, err := s.begin(ctx, false)
	if err != nil {
		return TurnOutcome{}, nil, err
	}
	var end agent.Event
	defer func() {
		retErr = s.endOperation(op, end, retErr)
	}()

	// If a previous parked generation was already canceled via parked Abort()
	// and this turnKey is for a brand-new turn, settle the canceled generation
	// first so the new PromptWithKey succeeds on the first call.
	if pending != 0 {
		preTask, taskErr := s.rt.GetTask(op.ctx, pending)
		if taskErr != nil {
			return TurnOutcome{}, nil, taskErr
		}
		if preTask.Kind == generationKind {
			preState, stateErr := s.readTaskState(op.ctx)
			if stateErr != nil {
				return TurnOutcome{}, nil, stateErr
			}
			sameKey, keyErr := s.hasTurnSubmission(op.ctx, turnKey)
			if keyErr != nil {
				return TurnOutcome{}, nil, keyErr
			}
			if !sameKey && isSessionAbortCancel(preState, preTask) {
				settledEnd := agent.Event{Type: agent.EventAgentEnd}
				s.emit(agent.Event{Type: agent.EventAgentStart})
				settleErr := s.drive(op, pending)
				s.mu.Lock()
				abortedDuringRun := op.aborted
				s.mu.Unlock()
				if settleErr != nil && (abortedDuringRun || op.life.Err() != nil || !isPlainCanceledErr(settleErr)) {
					end = settledEnd
					return TurnOutcome{}, settleErr, settleErr
				}
				if settleErr != nil {
					settledEnd.Error = settleErr.Error()
				}
				s.emit(settledEnd)
			}
		}
	}

	if err := s.ensureSessionStartHook(op.ctx); err != nil {
		return TurnOutcome{}, nil, err
	}

	var (
		admittedID      durable.TaskID
		userEntryID     string
		existingOutcome *TurnOutcome
		newEntries      []transcript.Entry
		placements      []compactionPlacement
		traceID         string
		sessionID       string
	)

	// Build candidate request and pin WITHOUT installing s.pin yet so dedup
	// lookups, conflicts, or ErrBusy never clobber an existing parked s.pin.
	s.mu.Lock()
	request, candidatePin := s.buildRequestWithID(turnKey + ":req:0")
	lastSelection := transcript.BranchModel(s.entries, s.head())
	s.mu.Unlock()

	incomplete := incompleteToolResults(s.Messages())
	userEntry := transcript.MessageEntry(message)
	userEntry.ID = turnKey + ":user"
	userEntry.Time = s.rt.Now()
	if lastSelection != request.Model {
		userEntry.Model = request.Model
	}

	txErr := s.rt.Transaction(op.ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		sub, subErr := tx.SubmissionByKey(durable.RootConversationID, turnKey)
		switch {
		case subErr == nil:
			if sub.InputHash != inputHash {
				return fmt.Errorf("%w: turn key %q input mismatch", durable.ErrConflict, turnKey)
			}
			if isTerminalTurnStatus(string(sub.Status)) {
				summary, err := submissionSummaryTx(tx, sub)
				if err != nil {
					return err
				}
				out := turnOutcomeWithSummary(sub, summary)
				existingOutcome = &out
				return nil
			}
			task, err := tx.GetTask(sub.GenerationID)
			if err != nil {
				return err
			}
			if task.Status.Terminal() {
				if err := settleTurnSubmission(tx, sub.GenerationID, turnStatusFromTask(task), task.Error); err != nil {
					return err
				}
				settled, err := tx.SubmissionByKey(durable.RootConversationID, turnKey)
				if err != nil {
					return err
				}
				if state.Active == sub.GenerationID {
					if task.Status == durable.Canceled || state.Aborted {
						state.Steer = pruneAbortedQueue(state.Steer)
						state.FollowUp = pruneAbortedQueue(state.FollowUp)
					}
					state = state.idle()
				}
				if err := tx.PutDocument(stateDocument, state); err != nil {
					return err
				}
				summary, err := submissionSummaryTx(tx, settled)
				if err != nil {
					return err
				}
				out := turnOutcomeWithSummary(settled, summary)
				existingOutcome = &out
				return nil
			}
			if state.Active != 0 && state.Active != sub.GenerationID {
				return sdk.ErrBusy
			}
			if state.Active == 0 {
				state.Active = sub.GenerationID
				if err := tx.PutDocument(stateDocument, state); err != nil {
					return err
				}
			}
			admittedID = sub.GenerationID
			userEntryID = sub.UserEntryID
			traceID = state.TraceID
			return nil
		case !errors.Is(subErr, durable.ErrNotFound):
			return subErr
		}

		if state.Active != 0 {
			return sdk.ErrBusy
		}
		placements, err = s.placeCompactionWrites(op.ctx, tx, &state, nil)
		if err != nil {
			return err
		}
		id, err := tx.Submit(durable.Submission{
			Key:     turnKey,
			Kind:    generationKind,
			Version: schemaVersion,
			Input:   generationStart{Request: request},
		})
		if err != nil {
			return err
		}
		state.Active = id
		if err := s.clearProgress(tx); err != nil {
			return err
		}
		if reqTrace := agent.IdentityFromContext(ctx).TraceID; reqTrace != "" {
			state.TraceID = reqTrace
		} else if state.TraceID == "" {
			state.TraceID = rand.Text()
		}
		if state.SessionID == "" {
			state.SessionID = rand.Text()
		}
		traceID = state.TraceID
		sessionID = state.SessionID

		toAppend := make([]transcript.Entry, 0, len(incomplete)+1)
		toAppend = append(toAppend, incomplete...)
		entry := userEntry
		entry.ParentID = state.head()
		toAppend = append(toAppend, entry)
		for i := range toAppend {
			if i == len(toAppend)-1 {
				toAppend[i].ParentID = state.head()
			}
			if err := appendEntry(tx, &state, &toAppend[i]); err != nil {
				return err
			}
		}
		if _, err := tx.PutSubmission(durable.TurnSubmission{
			ConversationID: durable.RootConversationID,
			TurnKey:        turnKey,
			InputHash:      inputHash,
			GenerationID:   id,
			UserEntryID:    toAppend[len(toAppend)-1].ID,
			Status:         durable.SubmissionRunning,
		}); err != nil {
			return err
		}
		if err := tx.PutDocument(stateDocument, state); err != nil {
			return err
		}
		admittedID = id
		userEntryID = toAppend[len(toAppend)-1].ID
		newEntries = toAppend
		return nil
	})
	if txErr != nil {
		return TurnOutcome{}, nil, txErr
	}

	if existingOutcome != nil {
		s.mu.Lock()
		if s.pending == existingOutcome.GenerationID {
			s.pending = 0
		}
		s.mu.Unlock()
		return *existingOutcome, nil, nil
	}

	s.mu.Lock()
	if len(newEntries) > 0 {
		if s.pin != nil {
			close(s.pin.done)
		}
		s.pin = candidatePin
	}
	s.pending = admittedID
	if traceID != "" {
		s.traceID = traceID
	}
	if sessionID != "" {
		s.sessionID = sessionID
	}
	s.mu.Unlock()

	if len(newEntries) > 0 {
		s.publishCompactionPlacements(placements)
	}

	end.Type = agent.EventAgentEnd
	s.emit(agent.Event{Type: agent.EventAgentStart})
	for _, entry := range newEntries {
		s.publishMessage(entry, entry.Message != nil && entry.Message.Role == "user")
	}

	driveErr = s.drive(op, admittedID)
	if errors.Is(driveErr, durabletool.ErrSessionParked) {
		return TurnOutcome{
			GenerationID: admittedID,
			UserEntryID:  userEntryID,
			Status:       "parked",
		}, driveErr, driveErr
	}
	if op.life.Err() != nil {
		return TurnOutcome{}, driveErr, driveErr
	}

	// Read back the committed terminal submission from SQLite.
	sub, summary, found, readErr := s.readTurnSubmission(op.life, turnKey)
	if readErr != nil {
		return TurnOutcome{}, driveErr, errors.Join(driveErr, readErr)
	}
	if found && isTerminalTurnStatus(string(sub.Status)) {
		return turnOutcomeWithSummary(sub, summary), driveErr, nil
	}
	if driveErr != nil {
		return TurnOutcome{}, driveErr, driveErr
	}
	return TurnOutcome{
		GenerationID: admittedID,
		UserEntryID:  userEntryID,
		Status:       "completed",
	}, nil, nil
}

// RetryFailedTurn preserves the original failed turn record and any committed
// tool receipts while submitting a real next generation attempt under
// nextAttemptKey against the preserved original user message in the transcript.
func (s *Session) RetryFailedTurn(ctx context.Context, baseTurnKey, nextAttemptKey string) (retErr error) {
	baseTurnKey = strings.TrimSpace(baseTurnKey)
	nextAttemptKey = strings.TrimSpace(nextAttemptKey)
	if baseTurnKey == "" || nextAttemptKey == "" {
		return errors.New("durable session retry requires non-empty baseTurnKey and nextAttemptKey")
	}
	if baseTurnKey == nextAttemptKey {
		return fmt.Errorf("%w: nextAttemptKey must differ from baseTurnKey %q", durable.ErrConflict, baseTurnKey)
	}

	op, _, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	var end agent.Event
	defer func() {
		retErr = s.endOperation(op, end, retErr)
	}()

	if err := s.ensureSessionStartHook(op.ctx); err != nil {
		return err
	}

	var (
		admittedID      durable.TaskID
		existingOutcome *TurnOutcome
		newEntries      []transcript.Entry
		placements      []compactionPlacement
		traceID         string
		sessionID       string
	)

	s.mu.Lock()
	request, candidatePin := s.buildRequestWithID(nextAttemptKey + ":req:0")
	s.mu.Unlock()

	incomplete := incompleteToolResults(s.Messages())

	txErr := s.rt.Transaction(op.ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		baseRec, err := tx.SubmissionByKey(durable.RootConversationID, baseTurnKey)
		if errors.Is(err, durable.ErrNotFound) {
			return fmt.Errorf("%w: base turn %q", durable.ErrNotFound, baseTurnKey)
		}
		if err != nil {
			return err
		}

		// Idempotent replay of an already-admitted retry attempt.
		nextRec, nextErr := tx.SubmissionByKey(durable.RootConversationID, nextAttemptKey)
		switch {
		case nextErr == nil:
			if nextRec.InputHash != baseRec.InputHash {
				return fmt.Errorf("%w: retry key %q input mismatch", durable.ErrConflict, nextAttemptKey)
			}
			if isTerminalTurnStatus(string(nextRec.Status)) {
				summary, err := submissionSummaryTx(tx, nextRec)
				if err != nil {
					return err
				}
				out := turnOutcomeWithSummary(nextRec, summary)
				existingOutcome = &out
				return nil
			}
			task, err := tx.GetTask(nextRec.GenerationID)
			if err != nil {
				return err
			}
			if task.Status.Terminal() {
				if err := settleTurnSubmission(tx, nextRec.GenerationID, turnStatusFromTask(task), task.Error); err != nil {
					return err
				}
				settled, err := tx.SubmissionByKey(durable.RootConversationID, nextAttemptKey)
				if err != nil {
					return err
				}
				if state.Active == nextRec.GenerationID {
					if task.Status == durable.Canceled || state.Aborted {
						state.Steer = pruneAbortedQueue(state.Steer)
						state.FollowUp = pruneAbortedQueue(state.FollowUp)
					}
					state = state.idle()
				}
				if err := tx.PutDocument(stateDocument, state); err != nil {
					return err
				}
				summary, err := submissionSummaryTx(tx, settled)
				if err != nil {
					return err
				}
				out := turnOutcomeWithSummary(settled, summary)
				existingOutcome = &out
				return nil
			}
			if state.Active != 0 && state.Active != nextRec.GenerationID {
				return sdk.ErrBusy
			}
			if state.Active == 0 {
				state.Active = nextRec.GenerationID
				if err := tx.PutDocument(stateDocument, state); err != nil {
					return err
				}
			}
			admittedID = nextRec.GenerationID
			traceID = state.TraceID
			return nil
		case !errors.Is(nextErr, durable.ErrNotFound):
			return nextErr
		}

		if state.Active != 0 {
			return sdk.ErrBusy
		}
		if string(baseRec.Status) != "failed" {
			return fmt.Errorf("durable session: base turn %q is in status %q, not failed", baseTurnKey, baseRec.Status)
		}

		// Verify the original user message entry exists in the transcript via point lookup.
		userRecord, err := tx.EntryByID(durable.RootConversationID, baseRec.UserEntryID)
		if errors.Is(err, durable.ErrNotFound) {
			return fmt.Errorf("durable session: original user entry %q for turn %q not found", baseRec.UserEntryID, baseTurnKey)
		}
		if err != nil {
			return err
		}
		userEntry, err := decodeEntry(userRecord)
		if err != nil {
			return err
		}
		if userEntry.Message == nil || userEntry.Message.Role != "user" {
			return fmt.Errorf("durable session: original user entry %q for turn %q not found", baseRec.UserEntryID, baseTurnKey)
		}

		placements, err = s.placeCompactionWrites(op.ctx, tx, &state, nil)
		if err != nil {
			return err
		}
		id, err := tx.Submit(durable.Submission{
			Key:     nextAttemptKey,
			Kind:    generationKind,
			Version: schemaVersion,
			Input:   generationStart{Request: request},
		})
		if err != nil {
			return err
		}
		state.Active = id
		if err := s.clearProgress(tx); err != nil {
			return err
		}
		if reqTrace := agent.IdentityFromContext(ctx).TraceID; reqTrace != "" {
			state.TraceID = reqTrace
		} else if state.TraceID == "" {
			state.TraceID = rand.Text()
		}
		if state.SessionID == "" {
			state.SessionID = rand.Text()
		}
		traceID = state.TraceID
		sessionID = state.SessionID

		// Only close incomplete tool calls if any; NEVER append a duplicate user entry.
		for i := range incomplete {
			if err := appendEntry(tx, &state, &incomplete[i]); err != nil {
				return err
			}
		}
		if _, err := tx.PutSubmission(durable.TurnSubmission{
			ConversationID: durable.RootConversationID,
			TurnKey:        nextAttemptKey,
			InputHash:      baseRec.InputHash,
			GenerationID:   id,
			UserEntryID:    baseRec.UserEntryID,
			Status:         durable.SubmissionRunning,
		}); err != nil {
			return err
		}
		if err := tx.PutDocument(stateDocument, state); err != nil {
			return err
		}
		admittedID = id
		newEntries = incomplete
		return nil
	})
	if txErr != nil {
		return txErr
	}

	if existingOutcome != nil {
		s.mu.Lock()
		if s.pending == existingOutcome.GenerationID {
			s.pending = 0
		}
		s.mu.Unlock()
		switch existingOutcome.Status {
		case "completed":
			return nil
		case "canceled":
			return context.Canceled
		default:
			if existingOutcome.Error != "" {
				return errors.New(existingOutcome.Error)
			}
			return fmt.Errorf("durable retry %q failed", nextAttemptKey)
		}
	}

	s.mu.Lock()
	if s.pin != nil {
		close(s.pin.done)
	}
	s.pin = candidatePin
	s.pending = admittedID
	if traceID != "" {
		s.traceID = traceID
	}
	if sessionID != "" {
		s.sessionID = sessionID
	}
	s.mu.Unlock()

	s.publishCompactionPlacements(placements)
	end.Type = agent.EventAgentEnd
	s.emit(agent.Event{Type: agent.EventAgentStart})
	for _, entry := range newEntries {
		s.publishMessage(entry, false)
	}

	driveErr := s.drive(op, admittedID)
	if driveErr != nil {
		return driveErr
	}
	if op.life.Err() != nil {
		return op.life.Err()
	}
	sub, summary, found, readErr := s.readTurnSubmission(op.life, nextAttemptKey)
	if readErr != nil {
		return readErr
	}
	if found {
		outcome := turnOutcomeWithSummary(sub, summary)
		switch outcome.Status {
		case "completed":
			return nil
		case "canceled":
			return context.Canceled
		case "failed":
			if outcome.Error != "" {
				return errors.New(outcome.Error)
			}
			return fmt.Errorf("durable retry %q failed", nextAttemptKey)
		}
	}
	return nil
}

// ConversationSummary is a read-only decoded view of the persisted
// dura.conversation document and native submissions extracted from a
// durable.RawInspection.
type ConversationSummary struct {
	Active    durable.TaskID
	SessionID string
	TraceID   string
	NextModel string
	Count     int
	Head      string
	Aborted   bool
	Turns     map[string]TurnRecord
}

// ParseRawConversation decodes dura.conversation and the root conversation's
// submissions from a durable.RawInspection without opening SQLite again.
func ParseRawConversation(raw durable.RawInspection) (ConversationSummary, error) {
	state, found, err := readRawState(raw)
	if err != nil || !found {
		return ConversationSummary{}, err
	}
	summary := ConversationSummary{
		Active:    state.Active,
		SessionID: state.SessionID,
		TraceID:   state.TraceID,
		NextModel: state.NextModel,
		Count:     state.Count,
		Head:      state.head(),
		Aborted:   state.Aborted,
	}
	submissions := raw.ConversationSubmissions(durable.RootConversationID)
	if len(submissions) == 0 {
		return summary, nil
	}
	entries, err := decodeEntries(raw.ConversationEntries(durable.RootConversationID))
	if err != nil {
		return ConversationSummary{}, err
	}
	entriesByID := indexEntriesByID(entries)
	summary.Turns = make(map[string]TurnRecord, len(submissions))
	for _, sub := range submissions {
		summary.Turns[sub.TurnKey] = turnRecordOf(sub, submissionSummary(entriesByID, sub))
	}
	return summary, nil
}

func readRawState(raw durable.RawInspection) (persistedState, bool, error) {
	var state persistedState
	doc, found := raw.Document(stateDocument.Key)
	if !found {
		return state, false, nil
	}
	err := json.Unmarshal(doc.Value, &state)
	return state, true, err
}

// ReadGenerationStateFromRaw reads the root conversation's active generation
// and abort flag without decoding the transcript.
func ReadGenerationStateFromRaw(raw durable.RawInspection) (durable.TaskID, bool, error) {
	state, _, err := readRawState(raw)
	return state.Active, state.Aborted, err
}

// ReadSavedModelFromRaw extracts the authoritative model selector from a
// durable.RawInspection (NextModel -> active branch model -> pending task model).
func ReadSavedModelFromRaw(raw durable.RawInspection) string {
	conv, _, err := readRawState(raw)
	if err != nil {
		return ""
	}
	if strings.TrimSpace(conv.NextModel) != "" {
		return strings.TrimSpace(conv.NextModel)
	}
	entries, err := decodeEntries(raw.ConversationEntries(durable.RootConversationID))
	if err == nil && len(entries) > 0 {
		if m := strings.TrimSpace(transcript.BranchModel(entries, conv.Head)); m != "" {
			return m
		}
	}
	if conv.Active != 0 {
		for _, t := range raw.Tasks {
			if t.ID == conv.Active {
				if m, err := pendingTaskModel(t); err == nil && strings.TrimSpace(m) != "" {
					return strings.TrimSpace(m)
				}
			}
		}
	}
	return ""
}

// SessionSnapshot is a lock-free read-only WAL snapshot of a persisted durable session.
type SessionSnapshot struct {
	ActiveTaskID durable.TaskID
	ActiveStatus durable.TaskStatus
	ActivePhase  string
	EntryCount   int
	ToolCalls    int
	ActiveTools  []string
	Turns        map[string]TurnRecord
	Progress     Progress
}

// InspectSnapshot reads committed state, recovery progress, and tool statistics from a
// durable session database without acquiring the exclusive .dura-owner.lock.
func InspectSnapshot(ctx context.Context, path string) (SessionSnapshot, error) {
	return InspectConversationSnapshot(ctx, path, durable.RootConversationID)
}

// InspectConversationSnapshot reads committed state, recovery progress, and tool
// statistics for one conversation (root or subagent) in the session database
// without acquiring the exclusive .dura-owner.lock.
func InspectConversationSnapshot(ctx context.Context, path, convID string) (SessionSnapshot, error) {
	if convID == "" {
		convID = durable.RootConversationID
	}
	var snap SessionSnapshot
	err := durable.ReadConversationSnapshot(ctx, path, convID, func(view durable.ConversationSnapshot) error {
		if view.Meta.Uninitialized {
			return nil
		}
		state, err := transcriptState(view.Document)
		if err != nil {
			return err
		}
		entries, err := decodeEntries(view.Entries)
		if err != nil {
			return err
		}
		snap.ActiveTaskID = state.Active
		snap.EntryCount = state.Count
		if len(view.Submissions) > 0 {
			entriesByID := indexEntriesByID(entries)
			snap.Turns = make(map[string]TurnRecord, len(view.Submissions))
			for _, sub := range view.Submissions {
				snap.Turns[sub.TurnKey] = turnRecordOf(sub, submissionSummary(entriesByID, sub))
			}
		}
		snap.Progress, err = readProgress(view.Document)
		if err != nil {
			return err
		}
		if state.Active != 0 {
			task, err := view.Task(state.Active)
			if err != nil && !errors.Is(err, durable.ErrNotFound) {
				return err
			}
			snap.ActiveStatus, snap.ActivePhase = task.Status, task.Phase
			if task.Kind == generationKind && !task.Status.Terminal() && task.Phase == phaseToolTasks {
				tools, err := toolRoundProgress(task, view.Task)
				if err != nil {
					return err
				}
				for _, tool := range tools {
					if tool.Status != ToolDone {
						snap.ActiveTools = append(snap.ActiveTools, tool.Name)
					}
				}
			}
		}
		for _, entry := range entries {
			if entry.Message != nil && entry.Message.Role == "assistant" {
				for _, blk := range entry.Message.Content {
					if blk.Type == "tool_call" {
						snap.ToolCalls++
					}
				}
			}
		}
		return nil
	})
	return snap, err
}
