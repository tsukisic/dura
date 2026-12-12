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
	t.Setenv("HOME", t.TempDir())
	for _, version := range []int{1, 2, 3, 4, 5, 6, 7, 8, 10, 42} {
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
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	for _, version := range []int{1, 2, 3, 4, 5, 6, 7, 8, 10, 42} {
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
	t.Setenv("HOME", t.TempDir())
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
