package pidurable

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/session"
)

type testProvider func(agent.Request) (agent.Reply, error)

func (call testProvider) Stream(_ context.Context, request agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	return call(request)
}

func TestImportAndContinueUpstreamSQLite(t *testing.T) {
	ctx := t.Context()
	source, fixture := documentFixture(t)
	root := strconv.FormatInt(fixture.RootConversationID, 10)
	fork := strconv.FormatInt(fixture.ForkConversationID, 10)
	sourceBefore, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	conversations, err := List(ctx, source)
	if err != nil || len(conversations) != 2 || conversations[0].ID != root || conversations[1].ID != fork || conversations[1].Parent == nil || conversations[1].Parent.ConversationID != root {
		t.Fatalf("source conversations = %+v, err = %v", conversations, err)
	}
	for _, tc := range []struct {
		name string
		id   string
		want string
	}{
		{"fork", fork, "Fork resumed from the tool result."},
		{"root", root, "The durable history contains a successful read."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := filepath.Join(t.TempDir(), "imported.sqlite")
			report, err := Import(ctx, source, dest, tc.id)
			if err != nil || report.ConversationID != tc.id || report.SchemaVersion != 2 || report.Conversations != 2 || report.Entries != 7 || report.Tasks != 2 || report.PendingTasks != 1 || report.Submissions != 1 || report.Documents == 0 {
				t.Fatalf("import report = %+v, err = %v", report, err)
			}
			history, err := ReadHistory(ctx, dest)
			if err != nil || len(history.Entries) != 7 || len(history.Tasks) != 2 || len(history.Submissions) != 1 {
				t.Fatalf("archive: entries = %d, tasks = %d, submissions = %d, err = %v", len(history.Entries), len(history.Tasks), len(history.Submissions), err)
			}
			if history.Tasks[0].PendingInSource || !history.Tasks[1].PendingInSource || history.Tasks[1].Status != "sleeping" || !json.Valid(history.Tasks[1].Record) || !strings.Contains(string(history.Tasks[0].Record), `"value":"fixture receipt"`) || !strings.Contains(string(history.Submissions[0].Record), `"status":"queued"`) {
				t.Fatalf("tasks = %+v, submissions = %+v", history.Tasks, history.Submissions)
			}
			db, err := sqliteFile(dest, "ro")
			if err != nil {
				t.Fatal(err)
			}
			var taskCount int
			err = db.QueryRowContext(ctx, "SELECT count(*) FROM tasks").Scan(&taskCount)
			if closeErr := db.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
			if err != nil || taskCount != 0 {
				t.Fatalf("Go scheduler tasks = %d, err = %v", taskCount, err)
			}
			var requests []agent.Request
			provider := testProvider(func(request agent.Request) (agent.Reply, error) {
				requests = append(requests, request)
				return agent.Reply{Content: []agent.Block{{Type: "text", Text: "Go continuation"}}, StopReason: "stop"}, nil
			})
			conversation, err := durablesession.Open(ctx, dest, session.Config{Model: "fixture", Provider: provider})
			if err != nil {
				t.Fatal(err)
			}
			defer conversation.Close()
			if got := conversation.Head(); got != "pi-conversation/"+tc.id {
				t.Fatalf("head = %s", got)
			}
			if err := conversation.Resume(ctx); err != nil || len(requests) != 0 {
				t.Fatalf("resume of historical tasks sent %d requests, err = %v", len(requests), err)
			}
			if err := conversation.Prompt(ctx, "Continue in Go"); err != nil {
				t.Fatal(err)
			}
			if len(requests) != 1 {
				t.Fatalf("expected one new request, got %d", len(requests))
			}
			messages := requests[0].Messages
			want := []string{"system", "user", "assistant", "tool", "assistant", "user"}
			if tc.name == "root" {
				want = []string{"system", "user", "user", "assistant", "tool", "assistant", "user"}
			}
			roles := make([]string, 0, len(messages))
			for _, message := range messages {
				roles = append(roles, message.Role)
			}
			if !slices.Equal(roles, want) {
				t.Fatalf("continuation roles = %v, want %v", roles, want)
			}
			tool := messages[len(messages)-3]
			call := messages[len(messages)-4].Content[0]
			if call.Name != "read" || call.ID != tool.ToolCallID || tool.ToolCallID != "call-read-1" || messages[len(messages)-2].Content[0].Text != tc.want {
				t.Fatalf("tool/branch continuation messages = %+v", messages)
			}
			compaction := slices.ContainsFunc(conversation.Entries(), func(entry session.Entry) bool {
				return entry.Compaction != nil && entry.Compaction.FirstKeptID != "" && entry.Compaction.Summary == "Compacted summary: successful read."
			})
			if !compaction {
				t.Fatal("source compaction missing from Go transcript")
			}
		})
	}
	sourceAfter, err := os.ReadFile(source)
	if err != nil || !bytes.Equal(sourceBefore, sourceAfter) {
		t.Fatalf("source SQLite data changed, err = %v", err)
	}
}

func TestImportPrefixAndDestinationSafety(t *testing.T) {
	ctx := t.Context()
	source, fixture := documentFixture(t)
	fork := strconv.FormatInt(fixture.ForkConversationID, 10)
	db, err := sqliteFile(source, "rw")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"durable_schema", "durable_metadata", "record_ids", "conversations", "entries", "tasks", "submissions", "documents", "document_revisions"} {
		if _, err := db.ExecContext(ctx, `ALTER TABLE `+name+` RENAME TO Pi1_`+name); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	dest := filepath.Join(dir, "new.sqlite")
	report, err := Import(ctx, source, dest, fork)
	if err != nil || report.TablePrefix != "Pi1_" || report.Documents == 0 {
		t.Fatalf("prefixed report = %+v, err = %v", report, err)
	}
	original, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Import(ctx, source, dest, fork); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected existing destination error, got %v", err)
	}
	after, err := os.ReadFile(dest)
	if err != nil || !bytes.Equal(original, after) {
		t.Fatalf("existing destination changed, err = %v", err)
	}
	if _, err := Import(ctx, source, filepath.Join(dir, "unknown.sqlite"), "9999"); err == nil {
		t.Fatal("import selected an unknown conversation")
	}
	if _, err := Import(ctx, source, filepath.Join(dir, "ambiguous.sqlite"), ""); err == nil {
		t.Fatal("import silently selected one of multiple conversations")
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 1 || files[0].Name() != filepath.Base(dest) {
		t.Fatalf("destination directory after rejected imports = %v, err = %v", files, err)
	}
}

func TestHistoryScopeFollowsForksNotTaskOwnership(t *testing.T) {
	makeConversation := func(id string, parent *Parent, owner string) sourceConversation {
		return sourceConversation{Conversation: Conversation{ID: id, Parent: parent, OwnerConversationID: owner}}
	}
	all := []sourceConversation{
		makeConversation("2", nil, ""),
		makeConversation("3", &Parent{ConversationID: "2", At: "12"}, ""),
		makeConversation("4", &Parent{ConversationID: "2", At: "12"}, "3"),
		makeConversation("5", nil, "3"),
		makeConversation("6", &Parent{ConversationID: "3", At: "13"}, "4"),
	}
	scope, err := historyScope(all, "3")
	if err != nil || !reflect.DeepEqual(scope, []sourceConversation{all[0], all[1], all[4]}) {
		t.Fatalf("scope = %+v, err = %v", scope, err)
	}
}

func TestSourceSnapshotStaysReadOnlyAndConsistentUnderWAL(t *testing.T) {
	ctx := t.Context()
	source, fixture := documentFixture(t)
	writer, err := sqliteFile(source, "rw")
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	var journal string
	if err := writer.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&journal); err != nil || journal != "wal" {
		t.Fatalf("fixture journal mode = %q, err = %v", journal, err)
	}
	const read = `SELECT record FROM conversations WHERE id = ?`
	const write = `UPDATE conversations SET record = json_set(record, '$.afterSnapshot', true) WHERE id = ?`
	id := fixture.RootConversationID
	var before string
	err = sourceSnapshot(ctx, source, func(ctx context.Context, snapshot *sql.Tx, _ sourceNamespace) error {
		if err := snapshot.QueryRowContext(ctx, read, id).Scan(&before); err != nil {
			return err
		}
		if _, err := writer.ExecContext(ctx, write, id); err != nil {
			return err
		}
		var during string
		if err := snapshot.QueryRowContext(ctx, read, id).Scan(&during); err != nil {
			return err
		}
		if during != before {
			t.Fatalf("source snapshot observed a later write: %s", during)
		}
		if _, err := snapshot.ExecContext(ctx, write, id); err == nil {
			t.Fatal("source snapshot allowed writing")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var after string
	if err := writer.QueryRowContext(ctx, read, id).Scan(&after); err != nil || !strings.Contains(after, `"afterSnapshot":1`) {
		t.Fatalf("new snapshot got %s, err = %v", after, err)
	}
}
