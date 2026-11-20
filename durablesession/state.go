package durablesession

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/session"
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

type persistedState struct {
	Active           durable.TaskID    `json:"active,omitempty"`
	NextModel        string            `json:"nextModel,omitempty"` // selection awaiting a transcript entry
	Count            int               `json:"count"`
	Head             string            `json:"head,omitempty"`
	Steer            []agent.Message   `json:"steer,omitempty"`
	FollowUp         []agent.Message   `json:"followUp,omitempty"`
	LastToolTasks    []durable.TaskID  `json:"lastToolTasks,omitempty"`
	CompactionWrites []compactionWrite `json:"compactionWrites,omitempty"`
	Aborted          bool              `json:"aborted,omitempty"`
}

func (state persistedState) head() string {
	if state.Head == "" && state.Count > 0 {
		return strconv.Itoa(state.Count)
	}
	return state.Head
}

func (state persistedState) idle() persistedState {
	return persistedState{Count: state.Count, Head: state.Head, NextModel: state.NextModel, LastToolTasks: state.LastToolTasks, CompactionWrites: state.CompactionWrites}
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

func messageEntry(message agent.Message) session.Entry {
	return session.MessageEntry(message)
}

func appendEntry(tx *durable.Tx, state *persistedState, entry *session.Entry) error {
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

func restore(ctx context.Context, rt *durable.Runtime) ([]session.Entry, persistedState, error) {
	var entries []session.Entry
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
func ReadTranscript(ctx context.Context, path string) ([]session.Entry, error) {
	var entries []session.Entry
	err := durable.ReadSnapshot(ctx, path, func(document func(durable.DocumentDefinition) (durable.Document, error)) error {
		var err error
		entries, _, err = readTranscript(document)
		return err
	})
	if err != nil {
		return nil, err
	}
	return entries, session.ValidateEntries(ctx, entries)
}

func readTranscript(document func(durable.DocumentDefinition) (durable.Document, error)) ([]session.Entry, persistedState, error) {
	state, err := transcriptState(document)
	if err != nil {
		return nil, state, err
	}
	entries := make([]session.Entry, 0, state.Count)
	var previous string
	for i := 1; i <= state.Count; i++ {
		doc, err := document(messageDocument(i))
		if err != nil {
			return nil, state, fmt.Errorf("read transcript entry %d: %w", i, err)
		}
		var entry session.Entry
		if err := json.Unmarshal(doc.Value, &entry); err != nil {
			return nil, state, fmt.Errorf("decode transcript entry %d: %w", i, err)
		}
		// Linear records stored the message without a tree node.
		if entry.Type == "" && entry.ID == "" && entry.Message != nil {
			entry.ID = strconv.Itoa(i)
			entry.Type = session.EntryMessage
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
	if err := tx.PutDocument(stateDocument, state.idle()); err != nil {
		return err
	}
	if reason != "" {
		return tx.Fail(reason, nil)
	}
	return tx.Complete(nil)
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
