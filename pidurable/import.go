package pidurable

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/session"
)

// Report counts source records archived in the newly published GoPi database.
// PendingTasks still belong to the original runtime.
type Report struct {
	ConversationID string `json:"conversationId"`
	SchemaVersion  int    `json:"schemaVersion"`
	TablePrefix    string `json:"tablePrefix,omitempty"`
	Conversations  int    `json:"conversations"`
	Entries        int    `json:"entries"`
	Tasks          int    `json:"tasks"`
	PendingTasks   int    `json:"pendingTasks"`
	Submissions    int    `json:"submissions"`
	Documents      int    `json:"documents"`
}

// Import reads one source snapshot and atomically publishes a new GoPi SQLite
// database at destPath. An empty conversationID selects the sole conversation.
// The target's directory must exist and support hard links.
func Import(ctx context.Context, sourcePath, destPath, conversationID string) (Report, error) {
	if destPath == "" || destPath == ":memory:" {
		return Report{}, errors.New("a destination database file path is required")
	}
	dest, err := filepath.Abs(destPath)
	if err != nil {
		return Report{}, err
	}
	if err := checkDestination(dest); err != nil {
		return Report{}, err
	}
	if conversationID != "" {
		id, err := strconv.ParseInt(conversationID, 10, 64)
		if err != nil || id < 1 || id > 1<<53-1 || strconv.FormatInt(id, 10) != conversationID {
			return Report{}, fmt.Errorf("invalid Pi Durable conversation ID %q", conversationID)
		}
	}
	stage, err := os.MkdirTemp(filepath.Dir(dest), ".gopi-import-*")
	if err != nil {
		return Report{}, fmt.Errorf("stage destination: %w", err)
	}
	defer os.RemoveAll(stage)
	stageDB := filepath.Join(stage, "session.sqlite")
	var report Report
	err = sourceSnapshot(ctx, sourcePath, func(ctx context.Context, src *sql.Tx, namespace sourceNamespace) error {
		conversations, err := readConversations(ctx, src)
		if err != nil {
			return err
		}
		if conversationID == "" {
			switch len(conversations) {
			case 0:
				return errors.New("Pi Durable source contains no conversations")
			case 1:
				conversationID = conversations[0].ID
			default:
				return fmt.Errorf("Pi Durable source contains %d conversations; select a conversation ID", len(conversations))
			}
		}
		scope, err := historyScope(conversations, conversationID)
		if err != nil {
			return err
		}
		history := History{
			ConversationID: conversationID, SchemaVersion: namespace.version, TablePrefix: namespace.prefix,
			Entries: []HistoricalEntry{}, Tasks: []HistoricalTask{}, Submissions: []HistoricalSubmission{},
		}
		entries, err := buildTranscript(ctx, src, scope, &history)
		if err != nil {
			return err
		}
		documents, err := writeStage(ctx, stageDB, src, entries, history)
		if err != nil {
			return err
		}
		report = Report{
			ConversationID: history.ConversationID, SchemaVersion: history.SchemaVersion, TablePrefix: history.TablePrefix,
			Conversations: len(history.Conversations), Entries: len(history.Entries), Tasks: len(history.Tasks),
			Submissions: len(history.Submissions), Documents: documents,
		}
		for _, task := range history.Tasks {
			if task.PendingInSource {
				report.PendingTasks++
			}
		}
		return nil
	})
	if err != nil {
		return Report{}, err
	}
	if err := publish(ctx, stageDB, dest); err != nil {
		return Report{}, err
	}
	return report, nil
}

func writeStage(ctx context.Context, path string, src *sql.Tx, entries []session.Entry, history History) (documents int, err error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return 0, err
	}
	if err := file.Close(); err != nil {
		return 0, err
	}
	runtime, err := durable.Open(path)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, runtime.Close()) }()
	if err := durablesession.SeedTranscriptInto(ctx, runtime, entries); err != nil {
		return 0, fmt.Errorf("seed GoPi transcript: %w", err)
	}
	if err := runtime.Transaction(ctx, func(tx *durable.Tx) error {
		return tx.PutDocument(historyDefinition, history)
	}); err != nil {
		return 0, fmt.Errorf("store Pi Durable history: %w", err)
	}
	return importDocuments(ctx, src, runtime, history.ConversationID)
}

func checkDestination(path string) error {
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(path + suffix); err == nil {
			return fmt.Errorf("destination path %q already exists: %w", path+suffix, os.ErrExist)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func publish(ctx context.Context, stage, dest string) error {
	// Last connection close must have checkpointed the private staged WAL.
	// Linking the main file alone is safe only after WAL and journal cleanup.
	for _, suffix := range []string{"-wal", "-journal"} {
		if _, err := os.Stat(stage + suffix); err == nil {
			return fmt.Errorf("staged database still has SQLite sidecar %q", suffix)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := checkDestination(dest); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// A same-filesystem hard link publishes the complete file and fails
	// atomically if another process has already created dest.
	if err := os.Link(stage, dest); err != nil {
		return fmt.Errorf("publish imported GoPi database: %w", err)
	}
	return nil
}
