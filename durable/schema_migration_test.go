package durable

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"testing"
)

// createVersionedDatabase writes a minimal SQLite file stamped with version so
// the runtime's rejection of every non-terminal schema can be exercised.
func createVersionedDatabase(t *testing.T, path string, version int) {
	t.Helper()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(fmt.Sprintf(`
		CREATE TABLE tasks (id INTEGER PRIMARY KEY, request_key TEXT NOT NULL);
		PRAGMA user_version = %d;
	`, version)); err != nil {
		t.Fatal(err)
	}
}

func readUserVersion(t *testing.T, path string) int {
	t.Helper()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var version int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	return version
}

func TestOpenRejectsEveryNonTerminalSchemaVersion(t *testing.T) {
	t.Parallel()
	for _, version := range []int{1, 2, 3, 4, 5, 6, 7, 8, 11, 42} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "legacy.sqlite")
			createVersionedDatabase(t, path, version)
			r, err := Open(path)
			if err == nil {
				if closeErr := r.Close(); closeErr != nil {
					t.Errorf("close unexpected runtime v%d: %v", version, closeErr)
				}
				t.Fatalf("Open v%d succeeded, want ErrUnsupportedSchema", version)
			}
			if !errors.Is(err, ErrUnsupportedSchema) {
				t.Fatalf("Open v%d error = %v, want ErrUnsupportedSchema", version, err)
			}
			if got := readUserVersion(t, path); got != version {
				t.Fatalf("Open v%d mutated user_version to %d", version, got)
			}
		})
	}
}

func TestReadPathsRejectEveryNonTerminalSchemaVersion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, version := range []int{1, 2, 3, 4, 5, 6, 7, 8, 11, 42} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "legacy.sqlite")
			createVersionedDatabase(t, path, version)

			err := ReadSnapshotWithMeta(ctx, path, func(SnapshotMeta, func(DocumentDefinition) (Document, error)) error {
				t.Fatal("read callback must not run on an unsupported schema")
				return nil
			})
			if !errors.Is(err, ErrUnsupportedSchema) {
				t.Fatalf("ReadSnapshotWithMeta v%d error = %v, want ErrUnsupportedSchema", version, err)
			}

			err = ReadConversationSnapshot(ctx, path, RootConversationID, func(ConversationSnapshot) error {
				t.Fatal("read callback must not run on an unsupported schema")
				return nil
			})
			if !errors.Is(err, ErrUnsupportedSchema) {
				t.Fatalf("ReadConversationSnapshot v%d error = %v, want ErrUnsupportedSchema", version, err)
			}

			err = ReadSnapshotWithTasks(ctx, path, func(func(DocumentDefinition) (Document, error), func(TaskID) (Task, error)) error {
				t.Fatal("read callback must not run on an unsupported schema")
				return nil
			})
			if !errors.Is(err, ErrUnsupportedSchema) {
				t.Fatalf("ReadSnapshotWithTasks v%d error = %v, want ErrUnsupportedSchema", version, err)
			}

			owner, err := AcquireOwnership(path)
			if err != nil {
				t.Fatal(err)
			}
			_, inspectErr := owner.InspectRaw(ctx)
			if closeErr := owner.Close(); closeErr != nil {
				t.Fatalf("owner.Close v%d: %v", version, closeErr)
			}
			if !errors.Is(inspectErr, ErrUnsupportedSchema) {
				t.Fatalf("InspectRaw v%d error = %v, want ErrUnsupportedSchema", version, inspectErr)
			}
			if got := readUserVersion(t, path); got != version {
				t.Fatalf("read paths mutated user_version to %d", got)
			}
		})
	}
}

func TestVersionZeroStaysUninitializedAndInitializesOnOpen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "empty.sqlite")
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE dummy (x INT)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	var meta SnapshotMeta
	if err := ReadSnapshotWithMeta(ctx, path, func(m SnapshotMeta, _ func(DocumentDefinition) (Document, error)) error {
		meta = m
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !meta.Uninitialized || meta.SchemaVersion != 0 {
		t.Fatalf("v0 ReadSnapshotWithMeta meta = %+v, want Uninitialized", meta)
	}

	var view ConversationSnapshot
	if err := ReadConversationSnapshot(ctx, path, RootConversationID, func(s ConversationSnapshot) error {
		view = s
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !view.Meta.Uninitialized {
		t.Fatalf("v0 ReadConversationSnapshot meta = %+v, want Uninitialized", view.Meta)
	}

	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if got := readUserVersion(t, path); got != schemaVersion {
		t.Fatalf("Open v0 user_version = %d, want %d", got, schemaVersion)
	}
	if err := ReadConversationSnapshot(ctx, path, RootConversationID, func(s ConversationSnapshot) error {
		if s.Meta.Uninitialized || s.Meta.SchemaVersion != schemaVersion {
			t.Fatalf("initialized snapshot meta = %+v", s.Meta)
		}
		if s.Conversation.ID != RootConversationID {
			t.Fatalf("root conversation = %+v", s.Conversation)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// createV9Database constructs a genuine v9 durable database (tools table
// without partial_output) containing one live task and one in-flight tool intent.
func createV9Database(t *testing.T, path string) {
	t.Helper()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("close v9 db: %v", err)
		}
	}()
	const v9Schema = `
PRAGMA journal_mode=wal;
PRAGMA foreign_keys=ON;
CREATE TABLE conversations (
	id TEXT PRIMARY KEY,
	parent_id TEXT REFERENCES conversations(id),
	owner_task_id INTEGER REFERENCES tasks(id),
	kind TEXT NOT NULL DEFAULT 'root',
	status TEXT NOT NULL DEFAULT 'active',
	head_entry_id TEXT NOT NULL DEFAULT '',
	entry_count INTEGER NOT NULL DEFAULT 0,
	metadata BLOB,
	created_at INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE tasks (
	id INTEGER PRIMARY KEY,
	owner INTEGER REFERENCES tasks(id),
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	request_key TEXT NOT NULL,
	kind TEXT NOT NULL,
	version INTEGER NOT NULL,
	input BLOB NOT NULL,
	status TEXT NOT NULL,
	phase TEXT NOT NULL,
	checkpoint BLOB,
	park BLOB,
	wake BLOB,
	result BLOB,
	error TEXT NOT NULL DEFAULT '',
	held_status TEXT NOT NULL DEFAULT '',
	cancel_requested INTEGER NOT NULL DEFAULT 0,
	cancel_reason TEXT NOT NULL DEFAULT '',
	background INTEGER NOT NULL DEFAULT 0,
	restarts INTEGER NOT NULL DEFAULT 0,
	abort_running INTEGER NOT NULL DEFAULT 0,
	UNIQUE (id, conversation_id)
);
CREATE TABLE signals (
	task_id INTEGER NOT NULL REFERENCES tasks(id),
	key TEXT NOT NULL,
	value BLOB,
	state TEXT NOT NULL,
	PRIMARY KEY (task_id, key)
);
CREATE TABLE tools (
	task_id INTEGER NOT NULL REFERENCES tasks(id),
	key TEXT NOT NULL,
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	intent_id TEXT NOT NULL UNIQUE,
	name TEXT NOT NULL,
	arguments BLOB NOT NULL,
	replay TEXT NOT NULL,
	status TEXT NOT NULL,
	result BLOB,
	error TEXT NOT NULL DEFAULT '',
	snapshot_ref TEXT NOT NULL DEFAULT '',
	canonical_path TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (task_id, key),
	FOREIGN KEY (task_id, conversation_id) REFERENCES tasks(id, conversation_id)
);
CREATE TABLE entries (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	id TEXT NOT NULL,
	parent_id TEXT NOT NULL DEFAULT '',
	type TEXT NOT NULL,
	data BLOB NOT NULL,
	commit_seq INTEGER NOT NULL,
	UNIQUE (conversation_id, id)
);
CREATE TABLE submissions (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	turn_key TEXT NOT NULL,
	input_hash TEXT NOT NULL DEFAULT '',
	generation_id INTEGER NOT NULL DEFAULT 0,
	user_entry_id TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT 'running',
	answer_entry_id TEXT NOT NULL DEFAULT '',
	error TEXT NOT NULL DEFAULT '',
	notify_task_id INTEGER NOT NULL DEFAULT 0,
	notify_key TEXT NOT NULL DEFAULT '',
	commit_seq INTEGER NOT NULL DEFAULT 0,
	kind TEXT NOT NULL DEFAULT 'input',
	is_primary INTEGER NOT NULL DEFAULT 1,
	placed_entry_id TEXT NOT NULL DEFAULT '',
	source_entry_id TEXT NOT NULL DEFAULT '',
	routed INTEGER NOT NULL DEFAULT 0,
	admitted_seq INTEGER NOT NULL DEFAULT 0,
	UNIQUE (conversation_id, turn_key)
);
CREATE TABLE write_leases (
	lease_key TEXT PRIMARY KEY,
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	task_id INTEGER NOT NULL DEFAULT 0,
	scope TEXT NOT NULL,
	path TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE commits (
	seq INTEGER PRIMARY KEY,
	changes BLOB NOT NULL DEFAULT '{}'
);
CREATE TABLE document_records (
	id INTEGER PRIMARY KEY,
	owner INTEGER REFERENCES tasks(id),
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	key TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	retired_at INTEGER
);
CREATE TABLE documents (
	document_id INTEGER NOT NULL REFERENCES document_records(id),
	revision INTEGER NOT NULL,
	version INTEGER NOT NULL,
	value BLOB NOT NULL,
	commit_seq INTEGER NOT NULL,
	PRIMARY KEY (document_id, revision)
);
INSERT INTO conversations (id, kind, status, created_at) VALUES ('root', 'root', 'active', 0);
INSERT INTO tasks (id, conversation_id, request_key, kind, version, input, status, phase)
	VALUES (1, 'root', 'req-1', 'tool', 1, '{}', 'pending', 'exec');
INSERT INTO tools (task_id, key, conversation_id, intent_id, name, arguments, replay, status)
	VALUES (1, 'call/0', 'root', 'intent-v9', 'bash', '{"cmd":"echo hi"}', 'unsafe', 'intent');
PRAGMA user_version = 9;
`
	if _, err := db.Exec(v9Schema); err != nil {
		t.Fatal(err)
	}
}

func TestSchemaV9ToV10MigrationAndReadCompatibility(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "v9-to-v10.sqlite")
	createV9Database(t, path)

	// 1. Read-only inspection on v9 succeeds without mutating user_version.
	rawV9, err := ReadRawSnapshot(ctx, path)
	if err != nil {
		t.Fatalf("ReadRawSnapshot v9: %v", err)
	}
	if rawV9.SchemaVersion != 9 || len(rawV9.Tools) != 1 || rawV9.Tools[0].IntentID != "intent-v9" || rawV9.Tools[0].PartialOutput != "" {
		t.Fatalf("unexpected v9 ReadRawSnapshot: %+v", rawV9)
	}
	owner, err := AcquireOwnership(path)
	if err != nil {
		t.Fatal(err)
	}
	inspV9, err := owner.InspectRaw(ctx)
	if closeErr := owner.Close(); closeErr != nil {
		t.Fatalf("owner.Close: %v", closeErr)
	}
	if err != nil {
		t.Fatalf("InspectRaw v9: %v", err)
	}
	if inspV9.SchemaVersion != 9 || len(inspV9.Tools) != 1 || inspV9.Tools[0].PartialOutput != "" {
		t.Fatalf("unexpected v9 InspectRaw: %+v", inspV9)
	}
	if err := ReadSnapshotWithMeta(ctx, path, func(m SnapshotMeta, _ func(DocumentDefinition) (Document, error)) error {
		if m.SchemaVersion != 9 || m.Uninitialized {
			t.Fatalf("ReadSnapshotWithMeta v9 meta = %+v", m)
		}
		return nil
	}); err != nil {
		t.Fatalf("ReadSnapshotWithMeta v9: %v", err)
	}
	if got := readUserVersion(t, path); got != 9 {
		t.Fatalf("read-only inspection mutated v9 user_version to %d", got)
	}

	// 2. Open migrates v9 -> v10 in place and enables partial_output writes.
	rt, err := Open(path)
	if err != nil {
		t.Fatalf("Open v9 migration: %v", err)
	}
	if got := readUserVersion(t, path); got != schemaVersion {
		_ = rt.Close()
		t.Fatalf("migrated user_version = %d, want %d", got, schemaVersion)
	}
	if err := rt.Transaction(ctx, func(tx *Tx) error {
		rec, err := tx.GetToolRecord(1, "call/0")
		if err != nil {
			return err
		}
		if rec.Intent.ID != "intent-v9" || rec.PartialOutput != "" {
			t.Fatalf("migrated tool record = %+v", rec)
		}
		return tx.UpdateToolPartialOutput(1, "call/0", "migrated-partial")
	}); err != nil {
		_ = rt.Close()
		t.Fatalf("UpdateToolPartialOutput after v9->v10 migration: %v", err)
	}
	if err := rt.Close(); err != nil {
		t.Fatalf("Close migrated runtime: %v", err)
	}

	// 3. ReadRawSnapshot on v10 reads the persisted partial_output.
	rawV10, err := ReadRawSnapshot(ctx, path)
	if err != nil {
		t.Fatalf("ReadRawSnapshot v10: %v", err)
	}
	if rawV10.SchemaVersion != 10 || len(rawV10.Tools) != 1 || rawV10.Tools[0].PartialOutput != "migrated-partial" {
		t.Fatalf("unexpected v10 ReadRawSnapshot: %+v", rawV10)
	}
}
