package pidurable

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/tsukisic/gopi/durable"
)

var historyDefinition = durable.DocumentDefinition{Key: "pidurable:history", Version: 1}

// History is the source archive in a GoPi database. All relationships use Pi IDs.
// Entries, tasks and submissions retain the original SQLite record JSON.
type History struct {
	ConversationID string                   `json:"conversationId"`
	SchemaVersion  int                      `json:"schemaVersion"`
	TablePrefix    string                   `json:"tablePrefix,omitempty"`
	Conversations  []HistoricalConversation `json:"conversations"`
	Entries        []HistoricalEntry        `json:"entries"`
	Tasks          []HistoricalTask         `json:"tasks"`
	Submissions    []HistoricalSubmission   `json:"submissions"`
}

// HistoricalConversation includes the Go transcript node selecting its context.
type HistoricalConversation struct {
	Conversation
	Head   string          `json:"head"`
	Record json.RawMessage `json:"record"`
}

// HistoricalEntry contains a source entry and its native transcript node IDs.
type HistoricalEntry struct {
	ID             string          `json:"id"`
	ConversationID string          `json:"conversationId"`
	Commit         int64           `json:"commit"`
	Head           string          `json:"head,omitempty"`
	Kind           string          `json:"kind"`
	NativeIDs      []string        `json:"nativeIds"`
	Record         json.RawMessage `json:"record"`
}

// HistoricalTask is a source receipt or unfinished task. PendingInSource marks
// any nonterminal state that remains the original runtime's responsibility.
type HistoricalTask struct {
	ID              string          `json:"id"`
	ConversationID  string          `json:"conversationId"`
	Kind            string          `json:"kind"`
	Status          string          `json:"status"`
	PendingInSource bool            `json:"pendingInSource"`
	Record          json.RawMessage `json:"record"`
}

// HistoricalSubmission includes the source admission state and receipt.
type HistoricalSubmission struct {
	ID             string          `json:"id"`
	ConversationID string          `json:"conversationId"`
	Status         string          `json:"status"`
	Record         json.RawMessage `json:"record"`
}

// ImportedHistory queries the archive through a currently open Go runtime.
func ImportedHistory(ctx context.Context, runtime *durable.Runtime) (History, error) {
	document, err := runtime.Snapshot(ctx, historyDefinition)
	if err != nil {
		return History{}, err
	}
	return decodeHistory(document.Value)
}

// ReadHistory opens an imported database read-only and queries its archive
// without a provider or scheduler. Use ImportedHistory when already holding
// the database's exclusive Go runtime handle.
func ReadHistory(ctx context.Context, destPath string) (history History, err error) {
	db, err := sqliteFile(destPath, "ro")
	if err != nil {
		return History{}, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	var raw []byte
	err = db.QueryRowContext(ctx, `SELECT d.value FROM document_records r
		JOIN documents d ON d.document_id = r.id
		WHERE r.owner IS NULL AND r.key = ? AND r.retired_at IS NULL
		ORDER BY d.revision DESC LIMIT 1`, historyDefinition.Key).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return History{}, durable.ErrNotFound
	}
	if err != nil {
		return History{}, err
	}
	return decodeHistory(raw)
}

func decodeHistory(raw []byte) (History, error) {
	var history History
	err := json.Unmarshal(raw, &history)
	return history, err
}

// historyScope follows only history parents. Ownership and producing tasks are
// retained as source references and do not expand the scope.
func historyScope(conversations []sourceConversation, selected string) ([]sourceConversation, error) {
	byID := make(map[string]sourceConversation, len(conversations))
	children := make(map[string][]string)
	for _, conversation := range conversations {
		byID[conversation.ID] = conversation
		if conversation.Parent != nil {
			parent := conversation.Parent.ConversationID
			children[parent] = append(children[parent], conversation.ID)
		}
	}
	inScope := map[string]bool{selected: true}
	for id := selected; ; {
		conversation, ok := byID[id]
		if !ok {
			return nil, fmt.Errorf("Pi Durable conversation %s was not found", id)
		}
		if conversation.Parent == nil {
			break
		}
		id = conversation.Parent.ConversationID
		if inScope[id] {
			return nil, fmt.Errorf("cycle in Pi Durable history ancestry at conversation %s", id)
		}
		inScope[id] = true
	}
	queue := []string{selected}
	for i := 0; i < len(queue); i++ {
		for _, id := range children[queue[i]] {
			if inScope[id] {
				return nil, fmt.Errorf("cycle in Pi Durable history descendants at conversation %s", id)
			}
			inScope[id] = true
			queue = append(queue, id)
		}
	}
	scope := make([]sourceConversation, 0, len(inScope))
	for _, conversation := range conversations {
		if inScope[conversation.ID] {
			scope = append(scope, conversation)
		}
	}
	return scope, nil
}

// sourceConversationScope supplies the same archive scope to document import.
func sourceConversationScope(ctx context.Context, tx *sql.Tx, conversationID string) ([]int64, error) {
	conversations, err := readConversations(ctx, tx)
	if err != nil {
		return nil, err
	}
	scope, err := historyScope(conversations, conversationID)
	if err != nil {
		return nil, err
	}
	ids := make([]int64, 0, len(scope))
	for _, conversation := range scope {
		id, err := strconv.ParseInt(conversation.ID, 10, 64)
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func (history *History) readReceipts(ctx context.Context, tx *sql.Tx, id string) error {
	tasks := `SELECT id, status, record FROM ` + sourceTable(ctx, "tasks") + ` WHERE conversation_id = ? ORDER BY id`
	if err := scanReceipts(ctx, tx, tasks, id, func(taskID string, status string, record json.RawMessage) error {
		task := HistoricalTask{ID: taskID, ConversationID: id, Status: status, PendingInSource: status != "terminal", Record: record}
		var payload struct{ Kind string }
		if err := json.Unmarshal(record, &payload); err != nil {
			return err
		}
		task.Kind = payload.Kind
		history.Tasks = append(history.Tasks, task)
		return nil
	}); err != nil {
		return fmt.Errorf("read Pi Durable tasks for %s: %w", id, err)
	}
	submissions := `SELECT id, status, record FROM ` + sourceTable(ctx, "submissions") + ` WHERE conversation_id = ? ORDER BY id`
	if err := scanReceipts(ctx, tx, submissions, id, func(submissionID string, status string, record json.RawMessage) error {
		history.Submissions = append(history.Submissions, HistoricalSubmission{
			ID: submissionID, ConversationID: id, Status: status, Record: record,
		})
		return nil
	}); err != nil {
		return fmt.Errorf("read Pi Durable submissions for %s: %w", id, err)
	}
	return nil
}

func scanReceipts(ctx context.Context, tx *sql.Tx, query, conversationID string, add func(string, string, json.RawMessage) error) error {
	rows, err := tx.QueryContext(ctx, query, conversationID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var status string
		var record []byte
		if err := rows.Scan(&id, &status, &record); err != nil {
			return err
		}
		if err := add(strconv.FormatInt(id, 10), status, json.RawMessage(record)); err != nil {
			return fmt.Errorf("decode record %d: %w", id, err)
		}
	}
	return rows.Err()
}
