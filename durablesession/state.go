package durablesession

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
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
	Active               durable.TaskID    `json:"active,omitempty"`
	TraceID              string            `json:"traceId,omitempty"`
	SessionID            string            `json:"sessionId,omitempty"`
	SessionHookApplied   bool              `json:"sessionHookApplied,omitempty"`
	SessionContext       string            `json:"sessionContext,omitempty"`
	ActivePromptContext  string            `json:"activePromptContext,omitempty"`
	PromptContextEntryID string            `json:"promptContextEntryId,omitempty"`
	RoutedUserEntries    map[string]bool   `json:"routedUserEntries,omitempty"`
	NextModel            string            `json:"nextModel,omitempty"` // selection awaiting a transcript entry
	Count                int               `json:"count"`
	Head                 string            `json:"head,omitempty"`
	Steer                []QueuedMessage   `json:"steer,omitempty"`
	FollowUp             []QueuedMessage   `json:"followUp,omitempty"`
	LastToolTasks        []durable.TaskID  `json:"lastToolTasks,omitempty"`
	CompactionWrites     []compactionWrite `json:"compactionWrites,omitempty"`
	Aborted              bool              `json:"aborted,omitempty"`
}

func (state persistedState) head() string {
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

// encodeEntry serializes one transcript entry for the native entries table.
func encodeEntry(entry transcript.Entry) ([]byte, error) {
	return json.Marshal(entry)
}

func decodeEntry(record durable.EntryRecord) (transcript.Entry, error) {
	var entry transcript.Entry
	if err := json.Unmarshal(record.Data, &entry); err != nil {
		return transcript.Entry{}, fmt.Errorf("decode transcript entry %q: %w", record.ID, err)
	}
	return entry, nil
}

// decodeEntries maps native entry records to transcript entries in append order.
func decodeEntries(records []durable.EntryRecord) ([]transcript.Entry, error) {
	entries := make([]transcript.Entry, 0, len(records))
	for _, record := range records {
		entry, err := decodeEntry(record)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// appendEntry writes one transcript entry into the native entries table and
// keeps the durable.conversation state document's count and head in step.
func appendEntry(tx *durable.Tx, state *persistedState, entry *transcript.Entry) error {
	if entry.ID == "" {
		entry.ID = rand.Text()
		entry.ParentID = state.head()
		entry.Time = time.Now().UTC()
	}
	data, err := encodeEntry(*entry)
	if err != nil {
		return err
	}
	if _, err := tx.AppendEntry(durable.RootConversationID, durable.EntryRecord{
		ID:       entry.ID,
		ParentID: entry.ParentID,
		Type:     string(entry.Type),
		Data:     data,
	}); err != nil {
		return err
	}
	state.Count++
	state.Head = entry.ID
	return tx.PutDocument(stateDocument, state)
}

func restore(ctx context.Context, rt *durable.Runtime) ([]transcript.Entry, persistedState, error) {
	var entries []transcript.Entry
	var state persistedState
	err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		entries, state, err = readTranscriptTx(tx)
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
	err := durable.ReadConversationSnapshot(ctx, path, durable.RootConversationID, func(view durable.ConversationSnapshot) error {
		snap.SchemaVersion = view.Meta.SchemaVersion
		snap.WatermarkSeq = view.Meta.WatermarkSeq
		snap.Uninitialized = view.Meta.Uninitialized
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
		if err := checkHead(state, entries); err != nil {
			return err
		}
		if doc, err := view.Document(transcriptMetadataDocument); err == nil {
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
	err := durable.ReadConversationSnapshot(ctx, path, durable.RootConversationID, func(view durable.ConversationSnapshot) error {
		if view.Meta.Uninitialized {
			return nil
		}
		state, err := transcriptState(view.Document)
		if err != nil {
			return err
		}
		entries, err = decodeEntries(view.Entries)
		if err != nil {
			return err
		}
		return checkHead(state, entries)
	})
	if err != nil {
		return nil, err
	}
	return entries, transcript.ValidateEntries(ctx, entries)
}

// ReadSavedModel reads the selection from the active branch or, when
// recovering a session, from its saved execution state.
func ReadSavedModel(ctx context.Context, path string, recoverPending bool) (model string, err error) {
	err = durable.ReadConversationSnapshot(ctx, path, durable.RootConversationID, func(view durable.ConversationSnapshot) error {
		if view.Meta.Uninitialized {
			return nil
		}
		getTask := view.Task
		state, err := transcriptState(view.Document)
		if err != nil {
			return err
		}
		entries, err := decodeEntries(view.Entries)
		if err != nil {
			return err
		}
		if err := checkHead(state, entries); err != nil {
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

// readTranscriptTx reads the committed transcript and state in one transaction.
func readTranscriptTx(tx *durable.Tx) ([]transcript.Entry, persistedState, error) {
	state, err := readState(tx)
	if err != nil {
		return nil, state, err
	}
	records, err := tx.Entries(durable.RootConversationID)
	if err != nil {
		return nil, state, err
	}
	entries, err := decodeEntries(records)
	if err != nil {
		return nil, state, err
	}
	if err := checkHead(state, entries); err != nil {
		return nil, state, err
	}
	return entries, state, nil
}

// checkHead verifies the persisted head and count still match the native entries.
func checkHead(state persistedState, entries []transcript.Entry) error {
	if len(entries) != state.Count {
		return fmt.Errorf("transcript count %d does not match stored entries %d", state.Count, len(entries))
	}
	var previous string
	if len(entries) > 0 {
		previous = entries[len(entries)-1].ID
	}
	if previous != state.head() {
		return fmt.Errorf("transcript head %q does not match last entry %q", state.head(), previous)
	}
	return nil
}

func (s *Session) finishTask(tx *durable.Tx, state *persistedState, reason string) error {
	if err := s.clearLiveProgressTx(tx); err != nil {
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
	if err := settleTurnSubmission(tx, state.Active, status, errMsg); err != nil {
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

// onGenerationFault records why a generation faulted inside the same
// transaction that settles it, and retires the generation's live state.
func (s *Session) onGenerationFault(tx *durable.Tx, task durable.Task, reason string) error {
	state, err := readState(tx)
	if err != nil || state.Active != task.ID {
		return err
	}
	code := "task_faulted"
	if reason == "restart_limit" {
		code = "restart_limit"
	}
	if err := s.setRunFailureTx(tx, RunFailure{
		// A faulted task blocks automatic recovery until a human acknowledges it.
		Code: code, Category: "runtime", Recoverable: false, Message: reason,
	}); err != nil {
		return err
	}
	if err := s.clearLiveProgressTx(tx); err != nil {
		return err
	}
	if err := settleTurnSubmission(tx, task.ID, "failed", reason); err != nil {
		return err
	}
	return tx.PutDocument(stateDocument, state.idle())
}

// settleTurnSubmission records the terminal receipt of one generation on its
// durable submission row. Only the answer entry id is persisted; the answer
// text itself stays in the native entries table.
func settleTurnSubmission(tx *durable.Tx, genID durable.TaskID, status, errMsg string) error {
	if genID == 0 || !isTerminalTurnStatus(status) {
		return nil
	}
	sub, err := tx.SubmissionByGeneration(genID)
	if errors.Is(err, durable.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if sub.Status.Terminal() {
		return nil
	}
	answerEntryID, err := findAnswerEntryID(tx, sub.UserEntryID, sub.CommitSeq)
	if err != nil {
		return err
	}
	_, _, err = tx.SettleSubmission(genID, durable.SubmissionStatus(status), answerEntryID, errMsg)
	return err
}

// findAnswerEntryID returns the id of the last non-empty assistant text entry
// appended after the turn's admission commit (and stopAtEntryID), or "" when
// the attempt produced none. It walks entries newest-first so settlement
// touches only the current attempt.
func findAnswerEntryID(tx *durable.Tx, stopAtEntryID string, admittedAt durable.CommitSeq) (string, error) {
	var answerID string
	err := tx.WalkEntriesReverse(durable.RootConversationID, func(record durable.EntryRecord) (bool, error) {
		if admittedAt > 0 && record.CommitSeq <= admittedAt {
			return true, nil
		}
		entry, err := decodeEntry(record)
		if err != nil {
			return false, err
		}
		if entry.Message != nil && entry.Message.Role == "assistant" && assistantText(entry) != "" {
			answerID = entry.ID
			return true, nil
		}
		if stopAtEntryID != "" && entry.ID == stopAtEntryID {
			return true, nil
		}
		return false, nil
	})
	return answerID, err
}

// assistantText concatenates the text blocks of an assistant entry.
func assistantText(entry transcript.Entry) string {
	if entry.Message == nil || entry.Message.Role != "assistant" {
		return ""
	}
	var b strings.Builder
	for _, block := range entry.Message.Content {
		if block.Type == "text" && block.Text != "" {
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(block.Text)
		}
	}
	return b.String()
}

func indexEntriesByID(entries []transcript.Entry) map[string]transcript.Entry {
	if len(entries) == 0 {
		return nil
	}
	byID := make(map[string]transcript.Entry, len(entries))
	for _, entry := range entries {
		byID[entry.ID] = entry
	}
	return byID
}

// submissionSummary extracts the answer text recorded for one submission from
// a pre-indexed entry map.
func submissionSummary(entriesByID map[string]transcript.Entry, sub durable.TurnSubmission) string {
	if sub.AnswerEntryID == "" || len(entriesByID) == 0 {
		return ""
	}
	entry, ok := entriesByID[sub.AnswerEntryID]
	if !ok {
		return ""
	}
	return assistantText(entry)
}

// submissionSummaryTx extracts the answer text of one submission via a single
// indexed point lookup on entries, avoiding full transcript scans.
func submissionSummaryTx(tx *durable.Tx, sub durable.TurnSubmission) (string, error) {
	if sub.AnswerEntryID == "" {
		return "", nil
	}
	record, err := tx.EntryByID(sub.ConversationID, sub.AnswerEntryID)
	if errors.Is(err, durable.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	entry, err := decodeEntry(record)
	if err != nil {
		return "", err
	}
	return assistantText(entry), nil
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
