package durable

import (
	"database/sql"
	"errors"
	"fmt"
)

// SubmissionKind distinguishes transcript inputs, continuations and standalone writes.
type SubmissionKind string

const (
	SubmissionKindInput    SubmissionKind = "input"
	SubmissionKindContinue SubmissionKind = "continue"
	SubmissionKindWrite    SubmissionKind = "write"
)

// SubmissionStatus is the durable lifecycle of one submission.
type SubmissionStatus string

const (
	SubmissionQueued    SubmissionStatus = "queued"
	SubmissionRunning   SubmissionStatus = "running"
	SubmissionCompleted SubmissionStatus = "completed"
	SubmissionFailed    SubmissionStatus = "failed"
	SubmissionCanceled  SubmissionStatus = "canceled"
	SubmissionStale     SubmissionStatus = "stale"
	SubmissionWithdrawn SubmissionStatus = "withdrawn"
)

// Terminal reports whether the submission already has a durable receipt.
func (s SubmissionStatus) Terminal() bool {
	switch s {
	case SubmissionCompleted, SubmissionFailed, SubmissionCanceled, SubmissionStale, SubmissionWithdrawn:
		return true
	default:
		return false
	}
}

// TurnTerminal reports whether the status is a valid terminal outcome for a
// generation-backed turn settlement.
func (s SubmissionStatus) TurnTerminal() bool {
	switch s {
	case SubmissionCompleted, SubmissionFailed, SubmissionCanceled:
		return true
	default:
		return false
	}
}

func validateSubmission(sub TurnSubmission) error {
	switch sub.Kind {
	case SubmissionKindInput, SubmissionKindContinue, SubmissionKindWrite:
	default:
		return fmt.Errorf("%w: invalid submission kind %q", ErrConflict, sub.Kind)
	}
	switch sub.Status {
	case SubmissionQueued, SubmissionRunning, SubmissionCompleted, SubmissionFailed,
		SubmissionCanceled, SubmissionStale, SubmissionWithdrawn:
	default:
		return fmt.Errorf("%w: invalid submission status %q", ErrConflict, sub.Status)
	}
	if sub.Kind == SubmissionKindWrite && (sub.IsPrimary || sub.GenerationID != 0) {
		return fmt.Errorf("%w: write submission %s/%s cannot be primary or attach to a generation",
			ErrConflict, sub.ConversationID, sub.TurnKey)
	}
	if sub.Kind == SubmissionKindContinue && !sub.IsPrimary {
		return fmt.Errorf("%w: continue submission %s/%s must be primary",
			ErrConflict, sub.ConversationID, sub.TurnKey)
	}
	if sub.IsPrimary && sub.Status != SubmissionRunning && !sub.Status.TurnTerminal() {
		return fmt.Errorf("%w: primary submission %s/%s cannot have status %q",
			ErrConflict, sub.ConversationID, sub.TurnKey, sub.Status)
	}
	if sub.Status == SubmissionQueued && (sub.IsPrimary || sub.GenerationID != 0) {
		return fmt.Errorf("%w: queued submission %s/%s must be non-primary and unattached",
			ErrConflict, sub.ConversationID, sub.TurnKey)
	}
	return nil
}

// TurnSubmission is one item keyed inside a conversation. A generation can
// share its primary turn receipt with additional input items.
type TurnSubmission struct {
	ID             int64
	ConversationID string
	TurnKey        string
	InputHash      string
	GenerationID   TaskID
	UserEntryID    string
	Status         SubmissionStatus
	AnswerEntryID  string
	Error          string
	NotifyTaskID   TaskID
	NotifyKey      string
	CommitSeq      CommitSeq
	Kind           SubmissionKind
	IsPrimary      bool
	PlacedEntryID  string
	SourceEntryID  string
	Routed         bool
	AdmittedSeq    CommitSeq
}

// SubmissionSettled is the signal value delivered to a waiting task when a
// submission reaches a terminal status.
type SubmissionSettled struct {
	ConversationID string           `json:"conversationId"`
	TurnKey        string           `json:"turnKey"`
	GenerationID   TaskID           `json:"generationId"`
	Status         SubmissionStatus `json:"status"`
	AnswerEntryID  string           `json:"answerEntryId,omitempty"`
	Error          string           `json:"error,omitempty"`
}

const submissionColumns = `id, conversation_id, turn_key, input_hash, generation_id, user_entry_id,
	status, answer_entry_id, error, notify_task_id, notify_key, commit_seq,
	kind, is_primary, placed_entry_id, source_entry_id, routed, admitted_seq`

const liveSubmission = "status IN ('queued', 'running')"

const submissionByKey = "SELECT " + submissionColumns + ` FROM submissions
	WHERE conversation_id = ? AND turn_key = ? AND is_primary = 1`

const submissionByGeneration = "SELECT " + submissionColumns + ` FROM submissions
	WHERE generation_id = ? AND generation_id <> 0 AND is_primary = 1`

const submissionsOfConversation = "SELECT " + submissionColumns + ` FROM submissions
	WHERE conversation_id = ? ORDER BY id ASC`

func scanSubmission(row rowScanner) (TurnSubmission, error) {
	var sub TurnSubmission
	err := row.Scan(&sub.ID, &sub.ConversationID, &sub.TurnKey, &sub.InputHash, &sub.GenerationID,
		&sub.UserEntryID, &sub.Status, &sub.AnswerEntryID, &sub.Error, &sub.NotifyTaskID,
		&sub.NotifyKey, &sub.CommitSeq, &sub.Kind, &sub.IsPrimary, &sub.PlacedEntryID,
		&sub.SourceEntryID, &sub.Routed, &sub.AdmittedSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return TurnSubmission{}, ErrNotFound
	}
	return sub, err
}

// PutSubmission creates or updates a live submission by conversation and key.
// An unspecified kind keeps the legacy default of a primary input.
func (tx *Tx) PutSubmission(sub TurnSubmission) (TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return TurnSubmission{}, err
	}
	if sub.ConversationID == "" {
		sub.ConversationID = RootConversationID
	}
	if sub.TurnKey == "" {
		return TurnSubmission{}, errors.New("durable: a submission requires a turn key")
	}
	if sub.Kind == "" {
		sub.Kind, sub.IsPrimary = SubmissionKindInput, true
	}
	if sub.Status == "" {
		sub.Status = SubmissionRunning
	}
	if err := validateSubmission(sub); err != nil {
		return TurnSubmission{}, err
	}
	if sub.GenerationID != 0 {
		var taskConv string
		err := tx.row("SELECT conversation_id FROM tasks WHERE id = ?", sub.GenerationID).Scan(&taskConv)
		if errors.Is(err, sql.ErrNoRows) {
			return TurnSubmission{}, fmt.Errorf("durable: submission generation %d: %w", sub.GenerationID, ErrNotFound)
		}
		if err != nil {
			return TurnSubmission{}, err
		}
		if taskConv != sub.ConversationID {
			return TurnSubmission{}, fmt.Errorf("%w: generation %d belongs to conversation %q, not %q",
				ErrConflict, sub.GenerationID, taskConv, sub.ConversationID)
		}
	}
	seq, err := tx.commitSequence()
	if err != nil {
		return TurnSubmission{}, err
	}
	result, err := tx.exec(`INSERT INTO submissions
		(conversation_id, turn_key, input_hash, generation_id, user_entry_id, status,
			answer_entry_id, error, notify_task_id, notify_key, commit_seq,
			kind, is_primary, placed_entry_id, source_entry_id, routed, admitted_seq)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (conversation_id, turn_key) DO UPDATE SET
			input_hash = excluded.input_hash,
			generation_id = excluded.generation_id,
			user_entry_id = excluded.user_entry_id,
			status = excluded.status,
			answer_entry_id = excluded.answer_entry_id,
			error = excluded.error,
			notify_task_id = excluded.notify_task_id,
			notify_key = excluded.notify_key,
			is_primary = excluded.is_primary,
			placed_entry_id = excluded.placed_entry_id,
			source_entry_id = excluded.source_entry_id,
			routed = excluded.routed,
			commit_seq = excluded.commit_seq
		WHERE submissions.`+liveSubmission+`
			AND submissions.kind = excluded.kind
			AND (submissions.is_primary = excluded.is_primary OR (
				submissions.kind = 'input' AND submissions.is_primary = 0 AND submissions.status = 'queued'
				AND submissions.generation_id = 0 AND submissions.placed_entry_id = ''
				AND excluded.is_primary = 1 AND excluded.status = 'running' AND excluded.generation_id <> 0
				AND excluded.placed_entry_id <> '' AND excluded.placed_entry_id = excluded.user_entry_id
			))
			AND (submissions.generation_id = 0 OR submissions.generation_id = excluded.generation_id)
			AND (submissions.status = 'queued' OR excluded.status <> 'queued')
			AND (submissions.input_hash = '' OR submissions.input_hash = excluded.input_hash)
			AND (submissions.user_entry_id = '' OR submissions.user_entry_id = excluded.user_entry_id)
			AND (submissions.placed_entry_id = '' OR submissions.placed_entry_id = excluded.placed_entry_id)
			AND (submissions.source_entry_id = '' OR submissions.source_entry_id = excluded.source_entry_id)
			AND submissions.routed <= excluded.routed`,
		sub.ConversationID, sub.TurnKey, sub.InputHash, sub.GenerationID, sub.UserEntryID, sub.Status,
		sub.AnswerEntryID, sub.Error, sub.NotifyTaskID, sub.NotifyKey, seq,
		sub.Kind, sub.IsPrimary, sub.PlacedEntryID, sub.SourceEntryID, sub.Routed, seq)
	if err != nil {
		return TurnSubmission{}, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return TurnSubmission{}, err
	}
	if count == 0 {
		return TurnSubmission{}, fmt.Errorf("%w: invalid update to submission %s/%s", ErrConflict, sub.ConversationID, sub.TurnKey)
	}
	return scanSubmission(tx.row("SELECT "+submissionColumns+` FROM submissions
		WHERE conversation_id = ? AND turn_key = ?`, sub.ConversationID, sub.TurnKey))
}

// SubmissionByID reads a submission, including items without a turn receipt.
func (tx *Tx) SubmissionByID(id int64) (TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return TurnSubmission{}, err
	}
	return scanSubmission(tx.row("SELECT "+submissionColumns+" FROM submissions WHERE id = ?", id))
}

// UpdateSubmission updates a live submission read by ID. An item changed by
// another commit must be read again before updating.
func (tx *Tx) UpdateSubmission(sub TurnSubmission) (TurnSubmission, error) {
	stored, err := tx.SubmissionByID(sub.ID)
	if err != nil {
		return TurnSubmission{}, err
	}
	if sub.ConversationID != stored.ConversationID || sub.TurnKey != stored.TurnKey ||
		sub.Kind != stored.Kind || (stored.IsPrimary && !sub.IsPrimary) {
		return TurnSubmission{}, fmt.Errorf("%w: changed identity of submission %d", ErrConflict, sub.ID)
	}
	if sub.CommitSeq != stored.CommitSeq {
		return TurnSubmission{}, fmt.Errorf("%w: submission %d changed at commit %d", ErrConflict, sub.ID, stored.CommitSeq)
	}
	return tx.PutSubmission(sub)
}

// SubmissionByKey reads the primary receipt for a conversation turn key.
func (tx *Tx) SubmissionByKey(convID, turnKey string) (TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return TurnSubmission{}, err
	}
	if convID == "" {
		convID = RootConversationID
	}
	return scanSubmission(tx.row(submissionByKey, convID, turnKey))
}

// FindSubmissionByKey includes independent inbox items and their terminal receipts.
func (tx *Tx) FindSubmissionByKey(convID, turnKey string) (TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return TurnSubmission{}, err
	}
	if convID == "" {
		convID = RootConversationID
	}
	return scanSubmission(tx.row("SELECT "+submissionColumns+` FROM submissions
  WHERE conversation_id = ? AND turn_key = ?`, convID, turnKey))
}

// SubmissionByGeneration reads the submission that owns a generation task.
func (tx *Tx) SubmissionByGeneration(genID TaskID) (TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return TurnSubmission{}, err
	}
	if genID == 0 {
		return TurnSubmission{}, ErrNotFound
	}
	return scanSubmission(tx.row(submissionByGeneration, genID))
}

// Submissions returns every submission of a conversation in admission order.
func (tx *Tx) Submissions(convID string) ([]TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	if convID == "" {
		convID = RootConversationID
	}
	return tx.querySubmissions(submissionsOfConversation, convID)
}

// QueuedSubmissions returns unplaced queued items in admission order.
func (tx *Tx) QueuedSubmissions(convID string) ([]TurnSubmission, error) {
	if convID == "" {
		convID = RootConversationID
	}
	return tx.querySubmissions("SELECT "+submissionColumns+` FROM submissions
		WHERE conversation_id = ? AND status = 'queued' AND placed_entry_id = '' ORDER BY id ASC`, convID)
}

// GenerationSubmissions returns the primary receipt and any attached items in admission order.
func (tx *Tx) GenerationSubmissions(genID TaskID) ([]TurnSubmission, error) {
	return tx.querySubmissions("SELECT "+submissionColumns+` FROM submissions
		WHERE generation_id = ? AND generation_id <> 0 ORDER BY id ASC`, genID)
}

// UnroutedGenerationInputs returns user anchors in transcript placement order.
func (tx *Tx) UnroutedGenerationInputs(genID TaskID) ([]TurnSubmission, error) {
	return tx.querySubmissions("SELECT "+submissionColumns+` FROM submissions
  WHERE generation_id = ? AND generation_id <> 0 AND status = 'running' AND routed = 0
    AND user_entry_id <> '' AND (placed_entry_id <> '' OR source_entry_id <> '')
  ORDER BY (SELECT seq FROM entries WHERE conversation_id = submissions.conversation_id
              AND id = submissions.user_entry_id), id`, genID)
}

// MarkSubmissionRouted records a successful user route for the current generation.
func (tx *Tx) MarkSubmissionRouted(genID TaskID, id int64) error {
	if err := tx.check(); err != nil {
		return err
	}
	seq, err := tx.commitSequence()
	if err != nil {
		return err
	}
	result, err := tx.exec(`UPDATE submissions SET routed = 1, commit_seq = ?
  WHERE generation_id = ? AND id = ? AND status = 'running' AND routed = 0
    AND user_entry_id <> '' AND (placed_entry_id <> '' OR source_entry_id <> '')`, seq, genID, id)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count != 1 {
		return fmt.Errorf("%w: cannot route submission %d for generation %d", ErrConflict, id, genID)
	}
	return err
}

// UserEntryRouted reports whether any attempt has already routed this user anchor.
func (tx *Tx) UserEntryRouted(convID, entryID string) (bool, error) {
	if err := tx.check(); err != nil {
		return false, err
	}
	var routed bool
	err := tx.row(`SELECT EXISTS (SELECT 1 FROM submissions
  WHERE conversation_id = ? AND user_entry_id = ? AND routed = 1)`, convID, entryID).Scan(&routed)
	return routed, err
}

func (tx *Tx) querySubmissions(query string, args ...any) ([]TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	rows, err := tx.query(query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var subs []TurnSubmission
	for rows.Next() {
		sub, scanErr := scanSubmission(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		subs = append(subs, sub)
	}
	return subs, rows.Err()
}

// SettleSubmission records the terminal receipts for a generation.
func (tx *Tx) SettleSubmission(genID TaskID, status SubmissionStatus, answerEntryID, errMsg string) (TurnSubmission, bool, error) {
	return tx.SettleGenerationSubmissions(genID, status, answerEntryID, errMsg)
}

// SettleGenerationSubmissions settles all live items together. It returns the
// primary receipt and whether that receipt changed. Only a primary transition
// delivers a signal, in the same transaction as the settlement.
func (tx *Tx) SettleGenerationSubmissions(genID TaskID, status SubmissionStatus, answerEntryID, errMsg string) (TurnSubmission, bool, error) {
	if err := tx.check(); err != nil {
		return TurnSubmission{}, false, err
	}
	if genID == 0 {
		return TurnSubmission{}, false, errors.New("durable: a submission settlement requires a generation id")
	}
	if !status.TurnTerminal() {
		return TurnSubmission{}, false, fmt.Errorf("durable: a generation settlement requires completed, failed, or canceled status, got %q", status)
	}
	sub, err := tx.SubmissionByGeneration(genID)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return TurnSubmission{}, false, err
	}
	primaryChanged := sub.ID != 0 && !sub.Status.Terminal()
	const liveGeneration = "generation_id = ? AND generation_id <> 0 AND " + liveSubmission
	if !primaryChanged {
		var hasLive bool
		if err := tx.row("SELECT EXISTS (SELECT 1 FROM submissions WHERE "+liveGeneration+")", genID).Scan(&hasLive); err != nil || !hasLive {
			return sub, false, err
		}
	}
	seq, err := tx.commitSequence()
	if err != nil {
		return TurnSubmission{}, false, err
	}
	if _, err := tx.exec(`UPDATE submissions
		SET status = ?, answer_entry_id = ?, error = ?, commit_seq = ?
		WHERE `+liveGeneration, status, answerEntryID, errMsg, seq, genID); err != nil {
		return TurnSubmission{}, false, err
	}
	if !primaryChanged {
		return sub, false, nil
	}
	settled, err := tx.SubmissionByID(sub.ID)
	if err != nil {
		return TurnSubmission{}, false, err
	}
	if settled.NotifyTaskID != 0 && settled.NotifyKey != "" {
		value := SubmissionSettled{
			ConversationID: settled.ConversationID,
			TurnKey:        settled.TurnKey,
			GenerationID:   settled.GenerationID,
			Status:         settled.Status,
			AnswerEntryID:  settled.AnswerEntryID,
			Error:          settled.Error,
		}
		if _, err := tx.Signal(settled.NotifyTaskID, settled.NotifyKey, value); err != nil {
			return TurnSubmission{}, false, err
		}
	}
	return settled, true, nil
}

// LatestSubmission reads the most recently admitted primary receipt.
func (tx *Tx) LatestSubmission(convID string) (TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return TurnSubmission{}, err
	}
	if convID == "" {
		convID = RootConversationID
	}
	return scanSubmission(tx.row("SELECT "+submissionColumns+` FROM submissions
		WHERE conversation_id = ? AND is_primary = 1 ORDER BY generation_id DESC, id DESC LIMIT 1`, convID))
}

// SubscribeSubmission binds a waiting task and signal key to a running submission.
// If the submission has already reached a terminal status, it is returned unchanged.
func (tx *Tx) SubscribeSubmission(convID, turnKey string, notifyTaskID TaskID, notifyKey string) (TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return TurnSubmission{}, err
	}
	if convID == "" {
		convID = RootConversationID
	}
	if notifyTaskID == 0 || notifyKey == "" {
		return TurnSubmission{}, errors.New("durable: subscription requires notify task id and key")
	}
	sub, err := tx.SubmissionByKey(convID, turnKey)
	if err != nil {
		return TurnSubmission{}, err
	}
	if sub.Status.Terminal() {
		return sub, nil
	}
	if sub.NotifyTaskID != 0 && sub.NotifyTaskID != notifyTaskID {
		existing, err := tx.GetTask(sub.NotifyTaskID)
		if err == nil && !existing.Status.Terminal() {
			return TurnSubmission{}, fmt.Errorf("%w: submission %s/%s already has active waiter task %d",
				ErrConflict, convID, turnKey, sub.NotifyTaskID)
		}
		if err != nil && !errors.Is(err, ErrNotFound) {
			return TurnSubmission{}, err
		}
	}
	seq, err := tx.commitSequence()
	if err != nil {
		return TurnSubmission{}, err
	}
	if _, err := tx.exec(`UPDATE submissions
		SET notify_task_id = ?, notify_key = ?, commit_seq = ?
		WHERE id = ? AND is_primary = 1 AND `+liveSubmission,
		notifyTaskID, notifyKey, seq, sub.ID); err != nil {
		return TurnSubmission{}, err
	}
	return tx.SubmissionByKey(convID, turnKey)
}

// LiveSubscribedSubmissions returns running primary receipts for the given waiting tasks.
func (tx *Tx) LiveSubscribedSubmissions(notifyTaskIDs []TaskID) ([]TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return nil, err
	}
	if len(notifyTaskIDs) == 0 {
		return nil, nil
	}
	placeholders := make([]byte, 0, len(notifyTaskIDs)*2-1)
	args := make([]any, len(notifyTaskIDs))
	for i, id := range notifyTaskIDs {
		if i > 0 {
			placeholders = append(placeholders, ',')
		}
		placeholders = append(placeholders, '?')
		args[i] = id
	}
	return tx.querySubmissions("SELECT "+submissionColumns+` FROM submissions
		WHERE is_primary = 1 AND status = 'running' AND notify_task_id IN (`+string(placeholders)+`) ORDER BY id ASC`, args...)
}
