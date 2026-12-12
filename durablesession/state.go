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

// QueueOnAbortKeep marks a queued inbox message to survive explicit Abort().
const QueueOnAbortKeep = "keep"

// QueuedMessage is a persisted Steer or FollowUp entry in the durable inbox.
// It embeds agent.Message to keep the persisted JSON flat.
type QueuedMessage struct {
	agent.Message
	OnAbort string `json:"onAbort,omitempty"`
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
	TurnCount            int               `json:"turnCount,omitempty"`
}

func (state persistedState) head() string {
	return state.Head
}

func (state persistedState) idle() persistedState {
	state.Active = 0
	state.Aborted = false
	state.TurnCount = 0
	state.ActivePromptContext, state.PromptContextEntryID = "", ""
	return state
}

func readState(tx *durable.Tx) (persistedState, error) {
	return readStateConv(tx, durable.RootConversationID)
}

func readStateConv(tx *durable.Tx, convID string) (persistedState, error) {
	if convID == "" {
		convID = durable.RootConversationID
	}
	return transcriptState(func(def durable.DocumentDefinition) (durable.Document, error) {
		return tx.ConversationDocument(convID, def)
	})
}

func putStateConv(tx *durable.Tx, convID string, state persistedState) error {
	if convID == "" {
		convID = durable.RootConversationID
	}
	return tx.PutConversationDocument(convID, stateDocument, state)
}

func (s *Session) readStateTx(tx *durable.Tx) (persistedState, error) {
	return readStateConv(tx, s.conversationID())
}

func (s *Session) putStateTx(tx *durable.Tx, state persistedState) error {
	return putStateConv(tx, s.conversationID(), state)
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
	return appendEntryConv(tx, durable.RootConversationID, state, entry)
}

func appendEntryConv(tx *durable.Tx, convID string, state *persistedState, entry *transcript.Entry) error {
	if convID == "" {
		convID = durable.RootConversationID
	}
	if entry.ID == "" {
		entry.ID = rand.Text()
		entry.ParentID = state.head()
		entry.Time = time.Now().UTC()
	}
	data, err := encodeEntry(*entry)
	if err != nil {
		return err
	}
	if _, err := tx.AppendEntry(convID, durable.EntryRecord{
		ID:       entry.ID,
		ParentID: entry.ParentID,
		Type:     string(entry.Type),
		Data:     data,
	}); err != nil {
		return err
	}
	state.Count++
	state.Head = entry.ID
	return putStateConv(tx, convID, *state)
}

func (s *Session) appendEntryTx(tx *durable.Tx, state *persistedState, entry *transcript.Entry) error {
	return appendEntryConv(tx, s.conversationID(), state, entry)
}

// restoreConversation initializes a projection before other writes to its
// conversation can publish, including when a background summary survives reopen.
func (s *Session) restoreConversation(ctx context.Context) error {
	convID := s.conversationID()
	return s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		entries, state, err := readConversationTranscriptTx(tx, convID)
		if err != nil {
			return err
		}
		if state.Active == 0 && len(state.CompactionWrites) > 0 {
			placements, err := placeCompactionWrites(ctx, tx, convID, &state)
			if err != nil {
				return err
			}
			for _, placement := range placements {
				if placement.messages != nil {
					entries = append(entries, placement.write.Entry)
				}
			}
		} else if state.Active != 0 {
			task, err := tx.GetTask(state.Active)
			if err != nil {
				return err
			}
			if task.Kind == generationKind {
				if task.Status.Terminal() || task.Version != schemaVersion {
					return fmt.Errorf("durablesession: active generation %d has status %s and version %d", task.ID, task.Status, task.Version)
				}
				sub, err := tx.SubmissionByGeneration(task.ID)
				if err != nil {
					return fmt.Errorf("durablesession: read active generation %d submission: %w", task.ID, err)
				}
				if err := validateSubmission(task, state, sub, convID); err != nil {
					return err
				}
			}
		}
		projection, err := transcript.NewTree(ctx, entries)
		if err != nil {
			return err
		}
		s.entries, s.messages, s.pending = entries, projection.Messages(), state.Active
		s.traceID, s.sessionID = state.TraceID, state.SessionID
		s.sessionContext, s.sessionHookApplied = state.SessionContext, state.SessionHookApplied
		s.model = s.branchModel()
		if state.NextModel != "" {
			s.model = state.NextModel
		}
		if s.isChild() {
			root := s.Root()
			if s.traceID == "" {
				s.traceID = root.TraceID()
			}
			tx.AfterCommit(func() {
				root.childrenMu.Lock()
				defer root.childrenMu.Unlock()
				root.children[convID] = s
			})
		}
		return nil
	})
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

func readConversationTranscriptTx(tx *durable.Tx, convID string) ([]transcript.Entry, persistedState, error) {
	if convID == "" {
		convID = durable.RootConversationID
	}
	state, err := readStateConv(tx, convID)
	if err != nil {
		return nil, state, err
	}
	records, err := tx.Entries(convID)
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
	if err := s.putStateTx(tx, *state); err != nil {
		return err
	}
	if reason != "" {
		return tx.Fail(reason, nil)
	}
	return tx.Complete(nil)
}

func generationSubmissionStatus(task durable.Task, aborted bool) durable.SubmissionStatus {
	switch task.Status {
	case durable.Completed:
		return durable.SubmissionCompleted
	case durable.Canceled:
		return durable.SubmissionCanceled
	case durable.Failed:
		if aborted && task.Error == context.Canceled.Error() {
			return durable.SubmissionCanceled
		}
		return durable.SubmissionFailed
	case durable.Faulted, durable.Orphaned:
		return durable.SubmissionFailed
	default:
		return durable.SubmissionRunning
	}
}

func (s *Session) settleGenerationTx(tx *durable.Tx, task durable.Task) error {
	convID := task.ConversationID
	state, err := readStateConv(tx, convID)
	if err != nil {
		return err
	}
	sub, err := tx.SubmissionByGeneration(task.ID)
	if err != nil {
		return fmt.Errorf("durablesession: read submission for generation %d: %w", task.ID, err)
	}
	if state.Active != task.ID || sub.ConversationID != convID || sub.Status != durable.SubmissionRunning {
		return fmt.Errorf("durablesession: cannot settle generation %d in %q: active=%d submission conversation=%q status=%s",
			task.ID, convID, state.Active, sub.ConversationID, sub.Status)
	}
	status := generationSubmissionStatus(task, state.Aborted)
	if status == durable.SubmissionCanceled {
		state.Steer = pruneAbortedQueue(state.Steer)
		state.FollowUp = pruneAbortedQueue(state.FollowUp)
	}
	if task.Status == durable.Faulted {
		code := "task_faulted"
		if task.Error == "restart_limit" {
			code = task.Error
		}
		if err := setRunFailureTx(tx, convID, RunFailure{
			Code: code, Category: "runtime", Recoverable: false, Message: task.Error,
		}); err != nil {
			return err
		}
	}

	var missing []transcript.Entry
	if status != durable.SubmissionCompleted {
		entries, _, err := readConversationTranscriptTx(tx, convID)
		if err != nil {
			return err
		}
		// The writer has accepted this commit even if the phase is canceled.
		tree, err := transcript.NewTree(context.WithoutCancel(s.lifeCtx), entries)
		if err != nil {
			return err
		}
		missing = incompleteToolResults(tree.Messages())
		for i := range missing {
			if err := appendEntryConv(tx, convID, &state, &missing[i]); err != nil {
				return err
			}
		}
	}
	answerID, err := findAnswerEntryID(tx, convID, sub.UserEntryID, sub.CommitSeq)
	if err != nil {
		return err
	}
	if err := s.clearConversationProgress(tx, convID, false); err != nil {
		return err
	}
	child := convID != durable.RootConversationID
	var placements []compactionPlacement
	if child {
		placements, err = placeCompactionWrites(context.WithoutCancel(s.lifeCtx), tx, convID, &state)
		if err != nil {
			return err
		}
	}
	if err := putStateConv(tx, convID, state.idle()); err != nil {
		return err
	}
	settled, changed, err := tx.SettleSubmission(task.ID, status, answerID, task.Error)
	if err != nil || !changed {
		return err
	}

	var summary string
	if child && (s.onChildSettleTx != nil || s.onChildSettled != nil) {
		summary, err = submissionSummaryTx(tx, settled)
		if err != nil {
			return err
		}
		if s.onChildSettleTx != nil {
			if err := s.onChildSettleTx(tx, settled, summary); err != nil {
				return err
			}
		}
	}
	tx.AfterCommit(func() {
		// The child callback may close and evict the loaded projection.
		target := s.loadedConversation(convID)
		if target != nil {
			target.cacheCommittedMessages(missing, !child)
			target.cacheCompactionPlacements(placements)
		}
		if child && s.onChildSettled != nil {
			s.onChildSettled(settled, summary)
		}
		if target != nil {
			target.notifyTurnEnd(task.ID, string(status), task.Error)
		}
	})
	return nil
}

// findAnswerEntryID returns the id of the last non-empty assistant text entry
// appended after the turn's admission commit (and stopAtEntryID), or "" when
// the attempt produced none. It walks entries newest-first so settlement
// touches only the current attempt.
func findAnswerEntryID(tx *durable.Tx, convID, stopAtEntryID string, admittedAt durable.CommitSeq) (string, error) {
	if convID == "" {
		convID = durable.RootConversationID
	}
	var answerID string
	err := tx.WalkEntriesReverse(convID, func(record durable.EntryRecord) (bool, error) {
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
	if err != nil {
		return "", fmt.Errorf("durable session: read answer entry %q for conversation %q turn %q: %w", sub.AnswerEntryID, sub.ConversationID, sub.TurnKey, err)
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
		current, err := s.readStateTx(tx)
		if err != nil {
			return err
		}
		if !current.Aborted || current.Active != task.Task().ID {
			return nil
		}
		settled = true
		return s.finishTask(tx, &current, context.Canceled.Error())
	})
	return settled, err
}

func (s *Session) readTaskState(ctx context.Context) (persistedState, error) {
	var state persistedState
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		state, err = s.readStateTx(tx)
		return err
	})
	return state, err
}
