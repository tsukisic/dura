package durable

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
)

func TestV1AndV2DocumentsUpgradeToCommitBaseline(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "legacy.sqlite")
			createLegacyDatabase(t, path, version)
			ctx := context.Background()
			r, err := Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			def := DocumentDefinition{Key: "legacy", Version: 1}
			baseline, err := r.Snapshot(ctx, def)
			if err != nil || baseline.Revision != 2 || baseline.Commit != 0 || string(baseline.Value) != `"baseline"` {
				t.Fatalf("baseline document: %+v, %v", baseline, err)
			}
			var rev1Val string
			if err := r.db.QueryRowContext(ctx, `SELECT value FROM documents WHERE document_id = ? AND revision = 1`, baseline.Record.ID).Scan(&rev1Val); err != nil || rev1Val != `"before"` {
				t.Fatalf("legacy revision 1: %q, %v", rev1Val, err)
			}
			if err := r.Transaction(ctx, func(tx *Tx) error { return tx.PutDocument(def, "new") }); err != nil {
				t.Fatal(err)
			}
			current, err := r.Snapshot(ctx, def)
			if err != nil || current.Record.ID != baseline.Record.ID || current.Revision != 3 || current.Commit != 1 {
				t.Fatalf("first post-upgrade revision: %+v, %v", current, err)
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			var reopened Document
			if err := ReadSnapshot(ctx, path, func(document func(DocumentDefinition) (Document, error)) error {
				var err error
				reopened, err = document(def)
				return err
			}); err != nil || reopened.Revision != 3 || string(reopened.Value) != `"new"` {
				t.Fatalf("reopened migrated document: %+v, %v", reopened, err)
			}
		})
	}
}

func createLegacyDatabase(t *testing.T, path string, version int) {
	t.Helper()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	base := legacyTaskSchema()
	if version == 1 {
		base = strings.Replace(base, ",\n\tcancel_requested INTEGER NOT NULL DEFAULT 0,\n\tcancel_reason TEXT NOT NULL DEFAULT ''", "", 1)
	}
	if _, err := db.Exec(fmt.Sprintf(`%s
		CREATE TABLE documents (
			key TEXT NOT NULL,
			revision INTEGER NOT NULL,
			version INTEGER NOT NULL,
			value BLOB NOT NULL,
			PRIMARY KEY (key, revision)
		);
		INSERT INTO documents (key, revision, version, value) VALUES
			('legacy', 1, 1, '"before"'), ('legacy', 2, 1, '"baseline"');
		PRAGMA user_version = %d;
	`, base, version)); err != nil {
		t.Fatal(err)
	}
}

func legacyTaskSchema() string {
	base, _, _ := strings.Cut(schema, "CREATE TABLE commits")
	base = strings.Replace(base, liveTask, "status NOT IN ('completed', 'failed', 'canceled')", 1)
	base = strings.Replace(base, "\tsnapshot_ref TEXT NOT NULL DEFAULT '',\n", "", 1)
	return strings.Replace(base, ",\n\tbackground INTEGER NOT NULL DEFAULT 0,\n\trestarts INTEGER NOT NULL DEFAULT 0,\n\tabort_running INTEGER NOT NULL DEFAULT 0", "", 1)
}

func TestV4RunningTaskUpgradePreservesCheckpoint(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "v4.sqlite")
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(legacyTaskSchema() + documentSchema + `
		INSERT INTO tasks (id, request_key, kind, version, input, status, phase, checkpoint)
		VALUES (1, 'request', 'legacy-task', 1, '{"input":1}', 'running', 'resume', '42');
		PRAGMA user_version = 4;
	`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	task, err := r.GetTask(ctx, 1)
	if err != nil || task.Status != Pending || task.Restarts != 1 || task.Background ||
		task.Phase != "resume" || string(task.Checkpoint) != "42" {
		t.Fatalf("migrated task: %+v, %v", task, err)
	}
}

func TestV5ChildWaitUpgradesWithoutChangingWake(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "v5.sqlite")
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	v5Schema := strings.Replace(schema, "\tsnapshot_ref TEXT NOT NULL DEFAULT '',\n", "", 1)
	if _, err := db.Exec(v5Schema + `
		INSERT INTO tasks (id, request_key, kind, version, input, status, phase, park)
		VALUES (1, 'request', 'legacy-wait', 1, 'null', 'waiting', 'resume', '{"children":[2]}');
		INSERT INTO tasks (id, owner, request_key, kind, version, input, status, phase)
		VALUES (2, 1, 'child', 'legacy-wait', 1, 'null', 'completed', '');
		PRAGMA user_version = 5;
	`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	err = r.Register(TaskDefinition{Kind: "legacy-wait", Version: 1, InitialPhase: "resume",
		Phases: map[string]PhaseFunc{"resume": func(ctx context.Context, task *TaskContext) error {
			wake := task.Task().Wake
			if wake == nil || wake.Reason != WakeChildren || len(wake.Children) != 1 || wake.Children[0] != 2 {
				return fmt.Errorf("legacy wait wake: %+v", wake)
			}
			return task.Commit(ctx, func(tx *Tx) error { return tx.Complete(nil) })
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	task, err := r.GetTask(ctx, 1)
	if err != nil || task.Status != Completed {
		t.Fatalf("migrated waiter: %+v, %v", task, err)
	}
}
