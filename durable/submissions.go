package durable

import (
	"database/sql"
	"errors"
	"fmt"
)

// SubmissionStatus is the durable lifecycle of one admitted turn submission.
type SubmissionStatus string

const (
	SubmissionRunning   SubmissionStatus = "running"
	SubmissionCompleted SubmissionStatus = "completed"
	SubmissionFailed    SubmissionStatus = "failed"
	SubmissionCanceled  SubmissionStatus = "canceled"
)

// Terminal reports whether the submission already has a durable receipt.
func (s SubmissionStatus) Terminal() bool {
	switch s {
	case SubmissionCompleted, SubmissionFailed, SubmissionCanceled:
		return true
	default:
		return false
	}
}

// TurnSubmission is one admitted turn keyed inside a conversation. Only the
// answer entry id is stored; the answer text itself lives in entries.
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
	status, answer_entry_id, error, notify_task_id, notify_key, commit_seq`

const submissionByKey = "SELECT " + submissionColumns + ` FROM submissions
	WHERE conversation_id = ? AND turn_key = ?`

const submissionByGeneration = "SELECT " + submissionColumns + ` FROM submissions
	WHERE generation_id = ? AND generation_id <> 0`

const submissionsOfConversation = "SELECT " + submissionColumns + ` FROM submissions
	WHERE conversation_id = ? ORDER BY id ASC`

func scanSubmission(row rowScanner) (TurnSubmission, error) {
	var sub TurnSubmission
	err := row.Scan(&sub.ID, &sub.ConversationID, &sub.TurnKey, &sub.InputHash, &sub.GenerationID,
		&sub.UserEntryID, &sub.Status, &sub.AnswerEntryID, &sub.Error, &sub.NotifyTaskID,
		&sub.NotifyKey, &sub.CommitSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return TurnSubmission{}, ErrNotFound
	}
	return sub, err
}

// PutSubmission creates or updates the submission for a conversation turn key.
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
	if sub.Status == "" {
		sub.Status = SubmissionRunning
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
	if _, err := tx.exec(`INSERT INTO submissions
		(conversation_id, turn_key, input_hash, generation_id, user_entry_id, status,
			answer_entry_id, error, notify_task_id, notify_key, commit_seq)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (conversation_id, turn_key) DO UPDATE SET
			input_hash = excluded.input_hash,
			generation_id = excluded.generation_id,
			user_entry_id = excluded.user_entry_id,
			status = excluded.status,
			answer_entry_id = excluded.answer_entry_id,
			error = excluded.error,
			notify_task_id = excluded.notify_task_id,
			notify_key = excluded.notify_key,
			commit_seq = excluded.commit_seq`,
		sub.ConversationID, sub.TurnKey, sub.InputHash, sub.GenerationID, sub.UserEntryID, string(sub.Status),
		sub.AnswerEntryID, sub.Error, sub.NotifyTaskID, sub.NotifyKey, seq); err != nil {
		return TurnSubmission{}, err
	}
	return tx.SubmissionByKey(sub.ConversationID, sub.TurnKey)
}

// SubmissionByKey reads one submission by its conversation turn key.
func (tx *Tx) SubmissionByKey(convID, turnKey string) (TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return TurnSubmission{}, err
	}
	if convID == "" {
		convID = RootConversationID
	}
	return scanSubmission(tx.row(submissionByKey, convID, turnKey))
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
	rows, err := tx.query(submissionsOfConversation, convID)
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

// SettleSubmission records a terminal receipt for a generation. It reports
// false when no submission owns the generation or when the submission already
// settled, making repeated settlement idempotent. A notify signal is delivered
// in the same transaction; a signal that cannot be delivered (duplicate, closed
// or missing task) never blocks the settlement itself.
func (tx *Tx) SettleSubmission(genID TaskID, status SubmissionStatus, answerEntryID, errMsg string) (TurnSubmission, bool, error) {
	if err := tx.check(); err != nil {
		return TurnSubmission{}, false, err
	}
	if genID == 0 {
		return TurnSubmission{}, false, errors.New("durable: a submission settlement requires a generation id")
	}
	if !status.Terminal() {
		return TurnSubmission{}, false, errors.New("durable: a submission settlement requires a terminal status")
	}
	sub, err := tx.SubmissionByGeneration(genID)
	if errors.Is(err, ErrNotFound) {
		return TurnSubmission{}, false, nil
	}
	if err != nil {
		return TurnSubmission{}, false, err
	}
	if sub.Status.Terminal() {
		return sub, false, nil
	}
	seq, err := tx.commitSequence()
	if err != nil {
		return TurnSubmission{}, false, err
	}
	if _, err := tx.exec(`UPDATE submissions
		SET status = ?, answer_entry_id = ?, error = ?, commit_seq = ?
		WHERE id = ? AND status NOT IN ('completed', 'failed', 'canceled')`,
		string(status), answerEntryID, errMsg, seq, sub.ID); err != nil {
		return TurnSubmission{}, false, err
	}
	settled, err := tx.SubmissionByKey(sub.ConversationID, sub.TurnKey)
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

// LatestSubmission reads the most recently admitted submission of a conversation.
func (tx *Tx) LatestSubmission(convID string) (TurnSubmission, error) {
	if err := tx.check(); err != nil {
		return TurnSubmission{}, err
	}
	if convID == "" {
		convID = RootConversationID
	}
	return scanSubmission(tx.row("SELECT "+submissionColumns+` FROM submissions
		WHERE conversation_id = ? ORDER BY id DESC LIMIT 1`, convID))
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
		WHERE id = ? AND status NOT IN ('completed', 'failed', 'canceled')`,
		notifyTaskID, notifyKey, seq, sub.ID); err != nil {
		return TurnSubmission{}, err
	}
	return tx.SubmissionByKey(convID, turnKey)
}

// LiveSubscribedSubmissions returns all running submissions whose notify_task_id
// is in notifyTaskIDs.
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
	rows, err := tx.query("SELECT "+submissionColumns+` FROM submissions
		WHERE status = 'running' AND notify_task_id IN (`+string(placeholders)+`) ORDER BY id ASC`, args...)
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
