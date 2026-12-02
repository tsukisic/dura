package durablesession

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/transcript"
)

const (
	generationKind = "gopi.conversation.generate"
	schemaVersion  = 1
	phasePrepare   = "prepare"
	phaseModel     = "model"
	phaseTools     = "tools"
	phaseAdvance   = "advance"
)

var stateDocument = durable.DocumentDefinition{Key: "gopi.conversation", Version: schemaVersion}

// TurnRecord tracks the durable admission and terminal receipt of one keyed turn.
type TurnRecord struct {
	GenerationID durable.TaskID `json:"generationId"`
	UserEntryID  string         `json:"userEntryId"`
	InputHash    string         `json:"inputHash"`
	Status       string         `json:"status"` // "running" | "completed" | "failed" | "canceled"
	Summary      string         `json:"summary,omitempty"`
	Error        string         `json:"error,omitempty"`
}

// TurnOutcome is the terminal or parked outcome returned by PromptWithKey.
type TurnOutcome struct {
	GenerationID durable.TaskID `json:"generationId"`
	UserEntryID  string         `json:"userEntryId"`
	Status       string         `json:"status"` // "completed" | "failed" | "canceled" | "parked"
	Summary      string         `json:"summary,omitempty"`
	Error        string         `json:"error,omitempty"`
}

func isTerminalTurnStatus(status string) bool {
	switch status {
	case "completed", "failed", "canceled":
		return true
	default:
		return false
	}
}

type persistedState struct {
	Active             durable.TaskID        `json:"active,omitempty"`
	TraceID            string                `json:"traceId,omitempty"`
	SessionID          string                `json:"sessionId,omitempty"`
	SessionHookApplied bool                  `json:"sessionHookApplied,omitempty"`
	SessionContext     string                `json:"sessionContext,omitempty"`
	RoutedUserEntries  map[string]bool       `json:"routedUserEntries,omitempty"`
	NextModel          string                `json:"nextModel,omitempty"` // selection awaiting a transcript entry
	Count              int                   `json:"count"`
	Head               string                `json:"head,omitempty"`
	Steer              []agent.Message       `json:"steer,omitempty"`
	FollowUp           []agent.Message       `json:"followUp,omitempty"`
	LastToolTasks      []durable.TaskID      `json:"lastToolTasks,omitempty"`
	CompactionWrites   []compactionWrite     `json:"compactionWrites,omitempty"`
	Turns              map[string]TurnRecord `json:"turns,omitempty"`
	Aborted            bool                  `json:"aborted,omitempty"`
}

func (state persistedState) head() string {
	if state.Head == "" && state.Count > 0 {
		return strconv.Itoa(state.Count)
	}
	return state.Head
}

func (state persistedState) idle() persistedState {
	return persistedState{
		TraceID:            state.TraceID,
		SessionID:          state.SessionID,
		SessionHookApplied: state.SessionHookApplied,
		SessionContext:     state.SessionContext,
		RoutedUserEntries:  state.RoutedUserEntries,
		Count:              state.Count,
		Head:               state.Head,
		NextModel:          state.NextModel,
		LastToolTasks:      state.LastToolTasks,
		CompactionWrites:   state.CompactionWrites,
		Turns:              state.Turns,
	}
}

func readState(tx *durable.Tx) (persistedState, error) {
	return transcriptState(tx.Document)
}

func transcriptState(document func(durable.DocumentDefinition) (durable.Document, error)) (persistedState, error) {
	var state persistedState
	doc, err := document(stateDocument)
	if errors.Is(err, durable.ErrNotFound) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	err = json.Unmarshal(doc.Value, &state)
	return state, err
}

func messageDocument(index int) durable.DocumentDefinition {
	return durable.DocumentDefinition{
		Key: "gopi.conversation.message/" + strconv.Itoa(index), Version: schemaVersion,
	}
}

func appendEntry(tx *durable.Tx, state *persistedState, entry *transcript.Entry) error {
	if entry.ID == "" {
		entry.ID = rand.Text()
		entry.ParentID = state.head()
		entry.Time = time.Now().UTC()
	}
	state.Count++
	state.Head = entry.ID
	if err := tx.PutDocument(messageDocument(state.Count), entry); err != nil {
		return err
	}
	return tx.PutDocument(stateDocument, state)
}

func restore(ctx context.Context, rt *durable.Runtime) ([]transcript.Entry, persistedState, error) {
	var entries []transcript.Entry
	var state persistedState
	err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		entries, state, err = readTranscript(tx.Document)
		return err
	})
	return entries, state, err
}

// ReadTranscript reads the last committed history from a saved session,
// including when the runtime is open. It leaves pending operations intact.
func ReadTranscript(ctx context.Context, path string) ([]transcript.Entry, error) {
	var entries []transcript.Entry
	err := durable.ReadSnapshot(ctx, path, func(document func(durable.DocumentDefinition) (durable.Document, error)) error {
		var err error
		entries, _, err = readTranscript(document)
		return err
	})
	if err != nil {
		return nil, err
	}
	return entries, transcript.ValidateEntries(ctx, entries)
}

// ReadSavedModel reads the selection from the active branch or, when
// recovering a session, from its saved execution state.
func ReadSavedModel(ctx context.Context, path string, recoverPending bool) (model string, err error) {
	err = durable.ReadSnapshotWithTasks(ctx, path, func(document func(durable.DocumentDefinition) (durable.Document, error), getTask func(durable.TaskID) (durable.Task, error)) error {
		entries, state, err := readTranscript(document)
		if err != nil {
			return err
		}
		if err := transcript.ValidateEntries(ctx, entries); err != nil {
			return err
		}
		model = transcript.BranchModel(entries, state.head())
		if !recoverPending {
			return nil
		}
		if state.NextModel != "" {
			model = state.NextModel
		}
		if model != "" || state.Active == 0 {
			return nil
		}
		task, err := getTask(state.Active)
		if err != nil || task.Status.Terminal() {
			return err
		}
		model, err = pendingTaskModel(task)
		return err
	})
	return model, err
}

func pendingTaskModel(task durable.Task) (string, error) {
	switch task.Kind {
	case generationKind:
		// Prepare checkpoints store a boolean between turns. Other phases
		// store either the request itself or a record containing the request.
		if task.Phase != phasePrepare && len(task.Checkpoint) > 0 {
			var checkpoint struct {
				Model   string       `json:"model"`
				Request requestState `json:"request"`
			}
			if err := json.Unmarshal(task.Checkpoint, &checkpoint); err != nil {
				return "", fmt.Errorf("decode generation model checkpoint: %w", err)
			}
			if checkpoint.Request.Model != "" {
				return checkpoint.Request.Model, nil
			}
			if checkpoint.Model != "" {
				return checkpoint.Model, nil
			}
		}
		start, err := readGenerationStart(task)
		return start.Request.Model, err
	case compactionKind:
		var input compactionInput
		err := json.Unmarshal(task.Input, &input)
		return input.Model, err
	default:
		return "", nil
	}
}

func readTranscript(document func(durable.DocumentDefinition) (durable.Document, error)) ([]transcript.Entry, persistedState, error) {
	state, err := transcriptState(document)
	if err != nil {
		return nil, state, err
	}
	entries := make([]transcript.Entry, 0, state.Count)
	var previous string
	for i := 1; i <= state.Count; i++ {
		doc, err := document(messageDocument(i))
		if err != nil {
			return nil, state, fmt.Errorf("read transcript entry %d: %w", i, err)
		}
		var entry transcript.Entry
		if err := json.Unmarshal(doc.Value, &entry); err != nil {
			return nil, state, fmt.Errorf("decode transcript entry %d: %w", i, err)
		}
		// Linear records stored the message without a tree node.
		if entry.Type == "" && entry.ID == "" && entry.Message != nil {
			entry.ID = strconv.Itoa(i)
			entry.Type = transcript.EntryMessage
			entry.ParentID = previous
		}
		entries = append(entries, entry)
		previous = entry.ID
	}
	if previous != state.head() {
		return nil, state, fmt.Errorf("transcript head %q does not match last entry %q", state.head(), previous)
	}
	return entries, state, nil
}

func finishTask(tx *durable.Tx, state *persistedState, reason string) error {
	if err := clearProgress(tx); err != nil {
		return err
	}
	status := "completed"
	errMsg := reason
	if reason != "" {
		if state.Aborted && reason == context.Canceled.Error() {
			status = "canceled"
		} else {
			status = "failed"
		}
	}
	if err := recordTurnOutcome(tx, state, state.Active, status, errMsg); err != nil {
		return err
	}
	if err := tx.PutDocument(stateDocument, state.idle()); err != nil {
		return err
	}
	if reason != "" {
		return tx.Fail(reason, nil)
	}
	return tx.Complete(nil)
}

func recordTurnOutcome(tx *durable.Tx, state *persistedState, genID durable.TaskID, status, errMsg string) error {
	if genID == 0 || len(state.Turns) == 0 || !isTerminalTurnStatus(status) {
		return nil
	}
	for key, rec := range state.Turns {
		if rec.GenerationID != genID {
			continue
		}
		if isTerminalTurnStatus(rec.Status) {
			return nil
		}
		summary, err := extractLastAssistantText(tx.Document, state.Count, rec.UserEntryID)
		if err != nil {
			return err
		}
		rec.Status = status
		rec.Summary = summary
		rec.Error = errMsg
		state.Turns[key] = rec
		return nil
	}
	return nil
}

func extractLastAssistantText(document func(durable.DocumentDefinition) (durable.Document, error), count int, stopAtEntryID string) (string, error) {
	for i := count; i >= 1; i-- {
		doc, err := document(messageDocument(i))
		if err != nil {
			return "", fmt.Errorf("read transcript entry %d: %w", i, err)
		}
		var entry transcript.Entry
		if err := json.Unmarshal(doc.Value, &entry); err != nil {
			return "", fmt.Errorf("decode transcript entry %d: %w", i, err)
		}
		if entry.Message != nil && entry.Message.Role == "assistant" {
			var b strings.Builder
			for _, block := range entry.Message.Content {
				if block.Type == "text" && block.Text != "" {
					if b.Len() > 0 {
						b.WriteByte('\n')
					}
					b.WriteString(block.Text)
				}
			}
			if b.Len() > 0 {
				return b.String(), nil
			}
		}
		if stopAtEntryID != "" && entry.ID == stopAtEntryID {
			break
		}
	}
	return "", nil
}

func (s *Session) readTaskState(ctx context.Context) (persistedState, error) {
	var state persistedState
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		state, err = readState(tx)
		return err
	})
	return state, err
}
