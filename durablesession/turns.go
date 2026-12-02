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

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/sdk/durabletool"
	"github.com/tsukisic/gopi/transcript"
)

func hashTurnPrompt(prompt string) string {
	sum := sha256.Sum256([]byte(prompt))
	return hex.EncodeToString(sum[:])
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
func (s *Session) PromptWithKey(ctx context.Context, turnKey string, prompt string) (TurnOutcome, error) {
	turnKey = strings.TrimSpace(turnKey)
	if turnKey == "" {
		return TurnOutcome{}, errors.New("durable session requires a non-empty turn key")
	}
	message := textMessage("user", prompt)
	if err := validatePrompt(message); err != nil {
		return TurnOutcome{}, err
	}
	inputHash := hashTurnPrompt(prompt)

	op, _, err := s.begin(ctx, false)
	if err != nil {
		return TurnOutcome{}, err
	}
	var end agent.Event
	var retErr error
	defer func() {
		retErr = s.endOperation(op, end, retErr)
	}()

	if err := s.ensureSessionStartHook(op.ctx); err != nil {
		retErr = err
		return TurnOutcome{}, err
	}

	var (
		admittedID      durable.TaskID
		userEntryID     string
		existingOutcome *TurnOutcome
		newEntries      []transcript.Entry
		placements      []compactionPlacement
		traceID         string
		sessionID       string
		needReleasePin  bool
	)

	s.mu.Lock()
	request := s.newRequestWithID(turnKey + ":req:0")
	lastSelection := transcript.BranchModel(s.entries, s.head())
	s.mu.Unlock()
	needReleasePin = true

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
		if needReleasePin {
			s.releasePin()
		}
		retErr = txErr
		return TurnOutcome{}, txErr
	}

	if existingOutcome != nil {
		s.releasePin()
		s.mu.Lock()
		if s.pending == existingOutcome.GenerationID {
			s.pending = 0
		}
		s.mu.Unlock()
		return *existingOutcome, nil
	}

	s.mu.Lock()
	s.pending = admittedID
	if traceID != "" {
		s.traceID = traceID
	}
	if sessionID != "" {
		s.sessionID = sessionID
	}
	s.mu.Unlock()

	if len(newEntries) == 0 {
		// Resuming an already-admitted generation; release the unused freshly pinned request
		// so recovery pins the checkpointed request instead.
		s.releasePin()
	} else {
		s.publishCompactionPlacements(placements)
	}

	end.Type = agent.EventAgentEnd
	s.emit(agent.Event{Type: agent.EventAgentStart})
	for _, entry := range newEntries {
		s.publishMessage(entry, entry.Message != nil && entry.Message.Role == "user")
	}

	driveErr := s.drive(op, admittedID)
	if errors.Is(driveErr, durabletool.ErrSessionParked) {
		retErr = driveErr
		return TurnOutcome{
			GenerationID: admittedID,
			UserEntryID:  userEntryID,
			Status:       "parked",
		}, driveErr
	}
	if op.life.Err() != nil {
		retErr = driveErr
		return TurnOutcome{}, driveErr
	}

	// Read back the committed terminal TurnRecord from SQLite.
	state, readErr := s.readTaskState(op.life)
	if readErr != nil {
		retErr = errors.Join(driveErr, readErr)
		return TurnOutcome{}, retErr
	}
	rec, ok := state.Turns[turnKey]
	if ok && isTerminalTurnStatus(rec.Status) {
		return TurnOutcome{
			GenerationID: rec.GenerationID,
			UserEntryID:  rec.UserEntryID,
			Status:       rec.Status,
			Summary:      rec.Summary,
			Error:        rec.Error,
		}, nil
	}
	if driveErr != nil {
		retErr = driveErr
		return TurnOutcome{}, driveErr
	}
	return TurnOutcome{
		GenerationID: admittedID,
		UserEntryID:  userEntryID,
		Status:       "completed",
	}, nil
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
// durable session database without acquiring the exclusive .gopi-owner.lock.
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
			doc, err := document(messageDocument(i))
			if err != nil {
				return err
			}
			var entry transcript.Entry
			if err := json.Unmarshal(doc.Value, &entry); err != nil {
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
