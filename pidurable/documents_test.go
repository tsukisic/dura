package pidurable

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/durable"
)

func TestImportedDocumentRevisionsFromPiSQLite(t *testing.T) {
	ctx := t.Context()
	source, fixture := documentFixture(t)
	path := filepath.Join(t.TempDir(), "target.sqlite")
	report, err := Import(ctx, source, path, strconv.FormatInt(fixture.ForkConversationID, 10))
	if err != nil {
		t.Fatal(err)
	}
	rt, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	documents, err := ImportedDocuments(ctx, rt)
	if err != nil || len(documents) != report.Documents {
		t.Fatalf("list returned %d documents after importing %d, err = %v", len(documents), report.Documents, err)
	}

	root, fork := 0, 0
	retired, task := false, false
	for _, doc := range documents {
		revisions, err := ImportedDocumentRevisions(ctx, rt, doc.SourceID)
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case doc.Kind == fixture.Expected.DeletedDocumentKind:
			if len(revisions) != 0 || doc.RetiredAt <= doc.CreatedAt || doc.DurableKey != "" {
				t.Fatalf("retired doc = %+v, revisions = %d", doc, len(revisions))
			}
			retired = true
		case doc.Kind == "fixture.notes" && doc.Scope.OwnerID == fixture.RootConversationID:
			root++
			if len(revisions) != fixture.Expected.NotesRevisions.Root || len(revisions) < 2 ||
				revisions[0].Kind != "base" || revisions[1].Kind != "delta" {
				t.Fatalf("root notes revisions = %+v", revisions)
			}
			if got := revisions[1].Content; got != `[["s",["body"],"revision two"]]` {
				t.Fatalf("stored operation = %s", got)
			}
			for i, want := range []string{"revision one", "revision two", fixture.Expected.NotesCurrentBody} {
				var note struct{ Body string }
				if err := json.Unmarshal(revisions[i].Document.Value, &note); err != nil || note.Body != want {
					t.Fatalf("root revision %d body = %q, err = %v", i+1, note.Body, err)
				}
			}
		case doc.Kind == "fixture.notes" && doc.Scope.OwnerID == fixture.ForkConversationID:
			fork++
			if len(revisions) != fixture.Expected.NotesRevisions.Fork || len(revisions) == 0 ||
				revisions[0].Kind != "base" || !strings.Contains(revisions[0].Content, fixture.Expected.ForkCurrentBody) {
				t.Fatalf("fork notes revisions = %+v", revisions)
			}
		case doc.Kind == fixture.Expected.TaskOwnedDocument.Kind:
			expected := fixture.Expected.TaskOwnedDocument
			if doc.Scope.Kind != "task" || doc.Scope.OwnerID != expected.TaskID || len(revisions) == 0 {
				t.Fatalf("task document = %+v, revisions = %d", doc, len(revisions))
			}
			var progress struct{ Steps []string }
			last := revisions[len(revisions)-1]
			if err := json.Unmarshal(last.Document.Value, &progress); err != nil || !slices.Equal(progress.Steps, expected.Steps) {
				t.Fatalf("task document steps = %v, err = %v", progress.Steps, err)
			}
			task = true
		}
	}
	if root != 1 || fork != 1 || !retired || !task {
		t.Fatalf("found root/fork/retired/task = %d/%d/%t/%t", root, fork, retired, task)
	}
	commits, err := ImportedDocumentCommits(ctx, rt)
	if err != nil {
		t.Fatal(err)
	}
	var lastSource int64
	var lastNative durable.CommitSeq
	for _, commit := range commits {
		if commit.SourceCommit <= lastSource || commit.Commit != 0 && commit.Commit <= lastNative {
			t.Fatalf("source/native commit order = %+v", commits)
		}
		lastSource = commit.SourceCommit
		if commit.Commit != 0 {
			lastNative = commit.Commit
		}
	}
	if lastNative == 0 {
		t.Fatal("no native commit mapping")
	}
	if _, err := ImportedDocumentRevisions(ctx, rt, 999999); !errors.Is(err, durable.ErrNotFound) {
		t.Fatalf("unknown source document error = %v", err)
	}
}

func TestDocumentImportScopeCheckpointAndRetirement(t *testing.T) {
	ctx := t.Context()
	source, fixture := documentFixture(t)
	db, err := sqliteFile(source, "rw")
	if err != nil {
		t.Fatal(err)
	}
	var startSeq int64
	if err := db.QueryRowContext(ctx, "SELECT next_seq FROM durable_metadata WHERE singleton = 1").Scan(&startSeq); err != nil {
		db.Close()
		t.Fatal(err)
	}
	// A descendant follows the selected fork's history edge even though its
	// independent task owner refers to the sibling. An owned conversation
	// without a history parent does not enter the archive.
	_, err = db.ExecContext(ctx, `
		INSERT INTO conversations VALUES
			(9001, NULL, NULL, json_object('id',9001,'parent',json_object('conversationId',?1,'at',?3))),
			(9002, 9001, 9012, json_object('id',9002,'parent',json_object('conversationId',?2,'at',?4),
				'owner',json_object('conversationId',9001,'taskId',9012))),
			(9003, ?2, 9013, json_object('id',9003,'owner',json_object('conversationId',?2,'taskId',9013)));
		INSERT INTO tasks VALUES
			(9012, 9001, '"fixture.task"', 'waiting', 0, 0, '{}'),
			(9013, ?2, '"fixture.task"', 'waiting', 0, 0, '{}');
		INSERT INTO documents VALUES
			(9021,'"scope.sibling"',0,'""','conversation',9001,?5,NULL,
				json_set('{"id":9021,"kind":"scope.sibling","scope":{"kind":"conversation","conversationId":9001},"history":"latest","fork":"initial"}','$.createdAt',?5)),
			(9022,'"scope.descendant"',0,'""','conversation',9002,?5,NULL,
				json_set('{"id":9022,"kind":"scope.descendant","scope":{"kind":"conversation","conversationId":9002},"history":"latest","fork":"initial"}','$.createdAt',?5)),
			(9023,'"scope.owned"',0,'""','conversation',9003,?5,NULL,
				json_set('{"id":9023,"kind":"scope.owned","scope":{"kind":"conversation","conversationId":9003},"history":"latest","fork":"initial"}','$.createdAt',?5)),
			(9024,'"scope.task"',1,'""','task',9013,?5,NULL,
				json_set('{"id":9024,"kind":"scope.task","key":"","scope":{"kind":"task","taskId":9013}}','$.createdAt',?5)),
			(9025,'"scope.task"',0,'""','task',9012,?5,NULL,
				json_set('{"id":9025,"kind":"scope.task","scope":{"kind":"task","taskId":9012}}','$.createdAt',?5)),
			(9026,'"scope.session"',0,'""','session',0,?5,NULL,
				json_set('{"id":9026,"kind":"scope.session","scope":{"kind":"session"}}','$.createdAt',?5)),
			(9027,'"scope.retired"',0,'""','conversation',9002,?5,?5+4,
				json_set('{"id":9027,"kind":"scope.retired","scope":{"kind":"conversation","conversationId":9002},"history":"rewindable","fork":"initial"}',
					'$.createdAt',?5,'$.retiredAt',?5+4));
		INSERT INTO document_revisions VALUES
			(9021,?5,'base',1,'{}'), (9022,?5,'base',1,'{}'), (9023,?5,'base',1,'{}'),
			(9024,?5+1,'base',2,'{"x":[1,2]}'), (9024,?5+2,'delta',2,' [ ["p", ["x"], 1, 1, [3,4]] ] '),
			(9025,?5,'base',1,'{}'), (9026,?5,'base',1,'{}'),
			(9027,?5,'base',2,'{"value":0}'), (9027,?5+2,'base',1,'{"value":2}'),
			(9027,?5+4,'delta',1,'[["s",["value"],3]]');
		UPDATE durable_metadata SET next_seq=?5+5 WHERE singleton=1;
	`, fixture.RootConversationID, fixture.ForkConversationID, fixture.EntryIDs.ToolResult, fixture.EntryIDs.ForkAnswer, startSeq)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	rt, err := durable.Open(filepath.Join(t.TempDir(), "target.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	if _, err := importDocumentFixture(ctx, source, rt, strconv.FormatInt(fixture.ForkConversationID, 10)); err != nil {
		t.Fatal(err)
	}
	docs, err := ImportedDocuments(ctx, rt)
	if err != nil {
		t.Fatal(err)
	}
	var scoped []int64
	for _, doc := range docs {
		if doc.SourceID >= 9000 {
			scoped = append(scoped, doc.SourceID)
		}
		if doc.SourceID == 9024 {
			if doc.Scope.Kind != "task" || doc.Scope.OwnerID != 9013 || doc.Key == nil || *doc.Key != "" {
				t.Fatalf("task scope = %+v", doc)
			}
		}
	}
	if !slices.Equal(scoped, []int64{9022, 9024, 9026, 9027}) {
		t.Fatalf("scoped source docs = %v", scoped)
	}

	task, err := ImportedDocumentRevisions(ctx, rt, 9024)
	if err != nil || len(task) != 2 || task[0].SourceCommit != startSeq+1 {
		t.Fatalf("task revisions = %+v, err = %v", task, err)
	}
	if got := task[1]; string(got.Document.Value) != `{"x":[1,3,4]}` || got.Document.StoredVersion != 2 ||
		got.Content != ` [ ["p", ["x"], 1, 1, [3,4]] ] ` {
		t.Fatalf("task delta = %+v", got)
	}
	retired, err := ImportedDocumentRevisions(ctx, rt, 9027)
	if err != nil || len(retired) != 3 || retired[1].Document.StoredVersion != 1 {
		t.Fatalf("retired revisions = %+v, err = %v", retired, err)
	}
	last := retired[2].Document
	if retired[1].Document.Commit != task[1].Document.Commit || last.Commit != last.Record.RetiredAt ||
		string(last.Value) != `{"value":3}` {
		t.Fatalf("last revision = %+v; shared commit = %d", last, task[1].Document.Commit)
	}
	if _, err := rt.Snapshot(ctx, durable.DocumentDefinition{Key: last.Key, Version: 1}); !errors.Is(err, durable.ErrNotFound) {
		t.Fatalf("snapshot after retirement error = %v", err)
	}
}

func TestDocumentImportRejectsInvalidPiRevisions(t *testing.T) {
	for _, tc := range []struct {
		change string
		want   string
	}{
		{`UPDATE document_revisions SET content='[["x",["body"]]]' WHERE kind='delta'`, "unsupported operation"},
		{`UPDATE document_revisions SET version=77 WHERE kind='delta'`, "without a base"},
		{`DELETE FROM document_revisions WHERE document_id IN
			(SELECT document_id FROM document_revisions WHERE kind='delta') AND kind='base'`, "missing creation revision"},
		{`DELETE FROM document_revisions WHERE document_id IN
			(SELECT id FROM documents WHERE kind='"fixture.task-progress"')`, "missing required base"},
		{`UPDATE document_revisions SET content='[]' WHERE kind='base'`, "must materialize to a JSON object"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			ctx := t.Context()
			source, fixture := documentFixture(t)
			db, err := sqliteFile(source, "rw")
			if err != nil {
				t.Fatal(err)
			}
			_, err = db.ExecContext(ctx, tc.change)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			rt, err := durable.Open(filepath.Join(t.TempDir(), "invalid.sqlite"))
			if err != nil {
				t.Fatal(err)
			}
			defer rt.Close()
			_, err = importDocumentFixture(ctx, source, rt, strconv.FormatInt(fixture.RootConversationID, 10))
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "source document") {
				t.Fatalf("import error = %v, want %q", err, tc.want)
			}
			if commit, err := rt.LatestCommit(ctx); commit != 0 || err != nil {
				t.Fatalf("destination commit = %d after rejected source, err = %v", commit, err)
			}
		})
	}
}

type documentFixtureMetadata struct {
	Database                               string
	SHA256                                 string `json:"sha256"`
	RootConversationID, ForkConversationID int64
	EntryIDs                               struct {
		ToolResult, ForkAnswer int64
	}
	Expected struct {
		NotesRevisions                                         struct{ Root, Fork int }
		NotesCurrentBody, ForkCurrentBody, DeletedDocumentKind string
		TaskOwnedDocument                                      struct {
			Kind   string
			TaskID int64
			Steps  []string
		}
	}
}

func documentFixture(t *testing.T) (string, documentFixtureMetadata) {
	t.Helper()
	const manifest = "testdata/pi-durable-history.expected.json"
	raw, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var fixture documentFixtureMetadata
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	database := filepath.Join("testdata", fixture.Database)
	data, err := os.ReadFile(database)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(data)
	if actual := hex.EncodeToString(digest[:]); actual != fixture.SHA256 {
		t.Fatalf("Pi Durable fixture mismatch between %s and %s: database SHA-256 %s, manifest SHA-256 %q", manifest, database, actual, fixture.SHA256)
	}
	path := filepath.Join(t.TempDir(), fixture.Database)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path, fixture
}

func importDocumentFixture(ctx context.Context, source string, rt *durable.Runtime, conversation string) (count int, err error) {
	err = sourceSnapshot(ctx, source, func(ctx context.Context, tx *sql.Tx, _ sourceNamespace) error {
		count, err = importDocuments(ctx, tx, rt, conversation)
		return err
	})
	return count, err
}
