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

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/transcript"
)

var stateDocument = durable.DocumentDefinition{
	Key:     "dura.conversation",
	Version: schemaVersion,
	History: durable.HistorySnapshot,
}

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

// QueueOnAbortKeep marks a queued inbox message to survive explicit Abort().
const QueueOnAbortKeep = "keep"

// QueuedMessage is a persisted Steer or FollowUp entry in the durable inbox.
// It embeds agent.Message so JSON remains flat and compatible with v7
// []agent.Message readers in both upgrade and rollback directions.
type QueuedMessage struct {
	agent.Message
	OnAbort string `json:"onAbort,omitempty"`
}

func (q *QueuedMessage) UnmarshalJSON(data []byte) error {
	type flatQueuedMessage struct {
		agent.Message
		OnAbort string `json:"onAbort,omitempty"`
	}
	var flat flatQueuedMessage
	if err := json.Unmarshal(data, &flat); err != nil {
		return err
	}
	if flat.Role != "" || len(flat.Content) > 0 || flat.ToolCallID != "" {
		q.Message = flat.Message
		q.OnAbort = flat.OnAbort
		return nil
	}
	var nested struct {
		Message *agent.Message `json:"message"`
		OnAbort string         `json:"onAbort"`
	}
	if err := json.Unmarshal(data, &nested); err != nil {
		return err
	}
	if nested.Message != nil {
		q.Message = *nested.Message
		q.OnAbort = nested.OnAbort
		return nil
	}
	q.Message = flat.Message
	q.OnAbort = flat.OnAbort
	return nil
}

func pruneAbortedQueue(queue []QueuedMessage) []QueuedMessage {
	if len(queue) == 0 {
		return nil
	}
	var kept []QueuedMessage
	for _, item := range queue {
		if item.OnAbort == QueueOnAbortKeep {
			kept = append(kept, item)
		}
	}
	return kept
}

func queuedToMessages(queue []QueuedMessage) []agent.Message {
	if len(queue) == 0 {
		return nil
	}
	msgs := make([]agent.Message, len(queue))
	for i, item := range queue {
		msgs[i] = item.Message
	}
	return msgs
}

type persistedState struct {
	Active               durable.TaskID        `json:"active,omitempty"`
	TraceID              string                `json:"traceId,omitempty"`
	SessionID            string                `json:"sessionId,omitempty"`
	SessionHookApplied   bool                  `json:"sessionHookApplied,omitempty"`
	SessionContext       string                `json:"sessionContext,omitempty"`
	ActivePromptContext  string                `json:"activePromptContext,omitempty"`
	PromptContextEntryID string                `json:"promptContextEntryId,omitempty"`
	RoutedUserEntries    map[string]bool       `json:"routedUserEntries,omitempty"`
	NextModel            string                `json:"nextModel,omitempty"` // selection awaiting a transcript entry
	Count                int                   `json:"count"`
	Head                 string                `json:"head,omitempty"`
	Steer                []QueuedMessage       `json:"steer,omitempty"`
	FollowUp             []QueuedMessage       `json:"followUp,omitempty"`
	LastToolTasks        []durable.TaskID      `json:"lastToolTasks,omitempty"`
	CompactionWrites     []compactionWrite     `json:"compactionWrites,omitempty"`
	Turns                map[string]TurnRecord `json:"turns,omitempty"`
	Aborted              bool                  `json:"aborted,omitempty"`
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
		Steer:              state.Steer,
		FollowUp:           state.FollowUp,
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
		Key: "dura.conversation.message/" + strconv.Itoa(index), Version: schemaVersion,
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

// TranscriptSnapshot is an atomic read-only view of a saved Dura session
// captured within a single SQLite transaction without acquiring dura-owner.lock.
type TranscriptSnapshot struct {
	SchemaVersion  int
	WatermarkSeq   int64
	Entries        []transcript.Entry
	HeadEntryID    string
	ActiveBranchID string
	SessionID      string
	Metadata       transcript.TranscriptMetadata
	Uninitialized  bool
}

// ReadTranscriptSnapshot reads the version-projected watermark, metadata, and
// validated transcript entries in one read-only SQLite transaction without
// touching dura-owner.lock.
func ReadTranscriptSnapshot(ctx context.Context, path string) (TranscriptSnapshot, error) {
	var snap TranscriptSnapshot
	err := durable.ReadSnapshotWithMeta(ctx, path, func(meta durable.SnapshotMeta, document func(durable.DocumentDefinition) (durable.Document, error)) error {
		snap.SchemaVersion = meta.SchemaVersion
		snap.WatermarkSeq = meta.WatermarkSeq
		snap.Uninitialized = meta.Uninitialized
		if meta.Uninitialized {
			return nil
		}
		entries, state, err := readTranscript(document)
		if err != nil {
			return err
		}
		if doc, err := document(transcriptMetadataDocument); err == nil {
			if err := json.Unmarshal(doc.Value, &snap.Metadata); err != nil {
				return err
			}
		} else if !errors.Is(err, durable.ErrNotFound) {
			return err
		}
		snap.Entries = entries
		snap.HeadEntryID = state.head()
		snap.SessionID = state.SessionID
		if snap.SessionID == "" {
			snap.SessionID = snap.Metadata.ID
		}
		return nil
	})
	if err != nil {
		return TranscriptSnapshot{}, err
	}
	if snap.Uninitialized {
		return snap, nil
	}
	if err := transcript.ValidateEntries(ctx, snap.Entries); err != nil {
		return TranscriptSnapshot{}, err
	}
	snap.ActiveBranchID = activeBranchID(snap.Entries, snap.HeadEntryID)
	return snap, nil
}

func activeBranchID(entries []transcript.Entry, head string) string {
	return transcript.ActiveBranchID(entries, head)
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

func readMessageEntry(document func(durable.DocumentDefinition) (durable.Document, error), index int) (transcript.Entry, error) {
	doc, err := document(messageDocument(index))
	if err != nil {
		return transcript.Entry{}, fmt.Errorf("read transcript entry %d: %w", index, err)
	}
	var entry transcript.Entry
	if err := json.Unmarshal(doc.Value, &entry); err != nil {
		return transcript.Entry{}, fmt.Errorf("decode transcript entry %d: %w", index, err)
	}
	return entry, nil
}

func readTranscript(document func(durable.DocumentDefinition) (durable.Document, error)) ([]transcript.Entry, persistedState, error) {
	state, err := transcriptState(document)
	if err != nil {
		return nil, state, err
	}
	entries := make([]transcript.Entry, 0, state.Count)
	var previous string
	for i := 1; i <= state.Count; i++ {
		entry, err := readMessageEntry(document, i)
		if err != nil {
			return nil, state, err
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

func (s *Session) finishTask(tx *durable.Tx, state *persistedState, reason string) error {
	if err := s.clearProgress(tx); err != nil {
		return err
	}
	status := "completed"
	errMsg := reason
	if reason != "" {
		if state.Aborted && reason == context.Canceled.Error() {
			status = "canceled"
			state.Steer = pruneAbortedQueue(state.Steer)
			state.FollowUp = pruneAbortedQueue(state.FollowUp)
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
		entry, err := readMessageEntry(document, i)
		if err != nil {
			return "", err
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

func (s *Session) abortIfCanceled(ctx context.Context, task *durable.TaskContext, state persistedState) (bool, error) {
	if !state.Aborted {
		return false, nil
	}
	if s.testHook != nil {
		if err := s.testHook("abort_if_canceled_before_commit"); err != nil {
			return false, err
		}
	}
	var settled bool
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		current, err := readState(tx)
		if err != nil {
			return err
		}
		if !current.Aborted || current.Active != task.Task().ID {
			return nil
		}
		settled = true
		return s.finishTask(tx, &current, context.Canceled.Error())
	})
	if err == nil && settled {
		s.notifyTurnEnd(task.Task().ID, "canceled", context.Canceled.Error())
	}
	return settled, err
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
