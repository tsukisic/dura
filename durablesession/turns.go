package durablesession

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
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

// PromptWithKey atomically admits or resumes a keyed user turn.
//
// In a single SQLite transaction it checks persistedState.Turns[turnKey]:
//   - If already recorded with a different prompt hash, returns durable.ErrConflict.
//   - If already terminal (completed/failed/canceled), immediately returns the stored
//     TurnOutcome with zero transcript appends and zero model calls.
//   - If already admitted and still running, resumes driving the original generation
//     without appending a duplicate user entry.
//   - Otherwise admits a deterministic generation (Key=turnKey, RequestID=turnKey+":req:0"),
//     appends exactly one user entry, records Turns[turnKey], and drives it.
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
// recording an auditable TurnOutcome in persistedState.Turns.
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
			_, sameKey := preState.Turns[turnKey]
			preAborted := preState.Aborted && (preTask.Error == "" || preTask.Error == context.Canceled.Error())
			if !sameKey && preAborted {
				settledEnd := agent.Event{Type: agent.EventAgentEnd}
				s.emit(agent.Event{Type: agent.EventAgentStart})
				settleErr := s.drive(op, pending)
				s.mu.Lock()
				abortedDuringRun := op.aborted
				s.mu.Unlock()
				if settleErr != nil && (abortedDuringRun || op.life.Err() != nil || !errors.Is(settleErr, context.Canceled)) {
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
		if rec, exists := state.Turns[turnKey]; exists {
			if rec.InputHash != inputHash {
				return fmt.Errorf("%w: turn key %q input mismatch", durable.ErrConflict, turnKey)
			}
			if isTerminalTurnStatus(rec.Status) {
				out := TurnOutcome{
					GenerationID: rec.GenerationID,
					UserEntryID:  rec.UserEntryID,
					Status:       rec.Status,
					Summary:      rec.Summary,
					Error:        rec.Error,
				}
				existingOutcome = &out
				return nil
			}
			task, err := tx.GetTask(rec.GenerationID)
			if err != nil {
				return err
			}
			if task.Status.Terminal() {
				status := turnStatusFromTask(task)
				if err := recordTurnOutcome(tx, &state, rec.GenerationID, status, task.Error); err != nil {
					return err
				}
				updated := state.Turns[turnKey]
				if state.Active == rec.GenerationID {
					if task.Status == durable.Canceled || state.Aborted {
						state.Steer = pruneAbortedQueue(state.Steer)
						state.FollowUp = pruneAbortedQueue(state.FollowUp)
					}
					state = state.idle()
				}
				if err := tx.PutDocument(stateDocument, state); err != nil {
					return err
				}
				out := TurnOutcome{
					GenerationID: updated.GenerationID,
					UserEntryID:  updated.UserEntryID,
					Status:       updated.Status,
					Summary:      updated.Summary,
					Error:        updated.Error,
				}
				existingOutcome = &out
				return nil
			}
			if state.Active != 0 && state.Active != rec.GenerationID {
				return sdk.ErrBusy
			}
			if state.Active == 0 {
				state.Active = rec.GenerationID
				if err := tx.PutDocument(stateDocument, state); err != nil {
					return err
				}
			}
			admittedID = rec.GenerationID
			userEntryID = rec.UserEntryID
			traceID = state.TraceID
			return nil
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
		if state.Turns == nil {
			state.Turns = make(map[string]TurnRecord)
		}
		state.Turns[turnKey] = TurnRecord{
			GenerationID: id,
			UserEntryID:  toAppend[len(toAppend)-1].ID,
			InputHash:    inputHash,
			Status:       "running",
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

	// Read back the committed terminal TurnRecord from SQLite.
	state, readErr := s.readTaskState(op.life)
	if readErr != nil {
		return TurnOutcome{}, driveErr, errors.Join(driveErr, readErr)
	}
	rec, ok := state.Turns[turnKey]
	if ok && isTerminalTurnStatus(rec.Status) {
		return TurnOutcome{
			GenerationID: rec.GenerationID,
			UserEntryID:  rec.UserEntryID,
			Status:       rec.Status,
			Summary:      rec.Summary,
			Error:        rec.Error,
		}, driveErr, nil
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
		baseRec, ok := state.Turns[baseTurnKey]
		if !ok {
			return fmt.Errorf("%w: base turn %q", durable.ErrNotFound, baseTurnKey)
		}

		// Idempotent replay of an already-admitted retry attempt.
		if nextRec, exists := state.Turns[nextAttemptKey]; exists {
			if nextRec.InputHash != baseRec.InputHash {
				return fmt.Errorf("%w: retry key %q input mismatch", durable.ErrConflict, nextAttemptKey)
			}
			if isTerminalTurnStatus(nextRec.Status) {
				out := TurnOutcome{
					GenerationID: nextRec.GenerationID,
					UserEntryID:  nextRec.UserEntryID,
					Status:       nextRec.Status,
					Summary:      nextRec.Summary,
					Error:        nextRec.Error,
				}
				existingOutcome = &out
				return nil
			}
			task, err := tx.GetTask(nextRec.GenerationID)
			if err != nil {
				return err
			}
			if task.Status.Terminal() {
				status := turnStatusFromTask(task)
				if err := recordTurnOutcome(tx, &state, nextRec.GenerationID, status, task.Error); err != nil {
					return err
				}
				updated := state.Turns[nextAttemptKey]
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
				out := TurnOutcome{
					GenerationID: updated.GenerationID,
					UserEntryID:  updated.UserEntryID,
					Status:       updated.Status,
					Summary:      updated.Summary,
					Error:        updated.Error,
				}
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
		}

		if state.Active != 0 {
			return sdk.ErrBusy
		}
		if baseRec.Status != "failed" {
			return fmt.Errorf("durable session: base turn %q is in status %q, not failed", baseTurnKey, baseRec.Status)
		}

		// Verify the original user message entry exists in the transcript.
		foundUser := false
		for i := state.Count; i >= 1; i-- {
			entry, err := readMessageEntry(tx.Document, i)
			if err != nil {
				return err
			}
			if entry.ID == baseRec.UserEntryID && entry.Message != nil && entry.Message.Role == "user" {
				foundUser = true
				break
			}
		}
		if !foundUser {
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
		state.Turns[nextAttemptKey] = TurnRecord{
			GenerationID: id,
			UserEntryID:  baseRec.UserEntryID,
			InputHash:    baseRec.InputHash,
			Status:       "running",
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
	state, readErr := s.readTaskState(op.life)
	if readErr != nil {
		return readErr
	}
	if rec, ok := state.Turns[nextAttemptKey]; ok {
		switch rec.Status {
		case "completed":
			return nil
		case "canceled":
			return context.Canceled
		case "failed":
			if rec.Error != "" {
				return errors.New(rec.Error)
			}
			return fmt.Errorf("durable retry %q failed", nextAttemptKey)
		}
	}
	return nil
}

// ConversationSummary is a read-only decoded view of the persisted
// dura.conversation document extracted from a durable.RawInspection.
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

// ParseRawConversation decodes dura.conversation from a durable.RawInspection
// without opening SQLite again.
func ParseRawConversation(raw durable.RawInspection) (ConversationSummary, error) {
	doc, ok := raw.Document(stateDocument.Key)
	if !ok {
		return ConversationSummary{}, nil
	}
	var state persistedState
	if err := json.Unmarshal(doc.Value, &state); err != nil {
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
	if len(state.Turns) > 0 {
		summary.Turns = make(map[string]TurnRecord, len(state.Turns))
		for k, v := range state.Turns {
			summary.Turns[k] = v
		}
	}
	return summary, nil
}

// ReadSavedModelFromRaw extracts the authoritative model selector from a
// durable.RawInspection (NextModel -> active branch model -> pending task model).
func ReadSavedModelFromRaw(raw durable.RawInspection) string {
	conv, err := ParseRawConversation(raw)
	if err != nil {
		return ""
	}
	if strings.TrimSpace(conv.NextModel) != "" {
		return strings.TrimSpace(conv.NextModel)
	}
	if conv.Count > 0 {
		entries := make([]transcript.Entry, 0, conv.Count)
		var prev string
		valid := true
		for i := 1; i <= conv.Count; i++ {
			doc, ok := raw.Document("dura.conversation.message/" + strconv.Itoa(i))
			if !ok {
				valid = false
				break
			}
			var entry transcript.Entry
			if err := json.Unmarshal(doc.Value, &entry); err != nil {
				valid = false
				break
			}
			if entry.Type == "" && entry.ID == "" && entry.Message != nil {
				entry.ID = strconv.Itoa(i)
				entry.Type = transcript.EntryMessage
				entry.ParentID = prev
			}
			entries = append(entries, entry)
			prev = entry.ID
		}
		if valid {
			if m := strings.TrimSpace(transcript.BranchModel(entries, conv.Head)); m != "" {
				return m
			}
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

// InspectSnapshot reads committed state, live progress, and tool statistics from a
// durable session database without acquiring the exclusive .dura-owner.lock.
func InspectSnapshot(ctx context.Context, path string) (SessionSnapshot, error) {
	var snap SessionSnapshot
	err := durable.ReadSnapshotWithTasks(ctx, path, func(
		document func(durable.DocumentDefinition) (durable.Document, error),
		getTask func(durable.TaskID) (durable.Task, error),
	) error {
		state, err := transcriptState(document)
		if err != nil {
			return err
		}
		snap.ActiveTaskID = state.Active
		snap.EntryCount = state.Count
		if len(state.Turns) > 0 {
			snap.Turns = make(map[string]TurnRecord, len(state.Turns))
			for k, v := range state.Turns {
				snap.Turns[k] = v
			}
		}
		if state.Active != 0 {
			task, err := getTask(state.Active)
			if err == nil {
				snap.ActiveStatus = task.Status
				snap.ActivePhase = task.Phase
			} else if !errors.Is(err, durable.ErrNotFound) {
				return err
			}
		}
		if liveDoc, err := document(liveDocument); err == nil {
			if progress, decErr := decodeProgress(liveDoc); decErr == nil {
				snap.Progress = progress
				for _, t := range progress.Tools {
					if t.Status != ToolDone {
						snap.ActiveTools = append(snap.ActiveTools, t.Name)
					}
				}
			}
		} else if !errors.Is(err, durable.ErrNotFound) {
			return err
		}
		for i := 1; i <= state.Count; i++ {
			entry, err := readMessageEntry(document, i)
			if err != nil {
				return err
			}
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
