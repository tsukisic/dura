package durable_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/tsukisic/dura/durable"
	_ "modernc.org/sqlite"
)

func TestOwnerHandleAcquireInspectConsumeAndRetain(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "session.sqlite")

	// 1. Acquire ownership before DB exists; InspectRaw reports Exists=false.
	owner, err := durable.AcquireOwnership(dbPath)
	if err != nil {
		t.Fatalf("AcquireOwnership: %v", err)
	}
	if _, err := durable.AcquireOwnership(dbPath); !errors.Is(err, durable.ErrOwnerLocked) {
		t.Fatalf("second AcquireOwnership err = %v, want ErrOwnerLocked", err)
	} else if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("second AcquireOwnership err = %v, want wrapped EWOULDBLOCK/EAGAIN", err)
	}

	raw, err := owner.InspectRaw(ctx)
	if err != nil {
		t.Fatalf("InspectRaw missing DB: %v", err)
	}
	if raw.Exists || !raw.Uninitialized {
		t.Fatalf("InspectRaw missing DB = %+v, want Exists=false Uninitialized=true", raw)
	}

	// 2. Failed OpenWithOwner must NOT consume owner.
	if _, err := durable.OpenWithOwner(owner, durable.Options{RestartLimit: -99}); err == nil {
		t.Fatal("expected OpenWithOwner with invalid RestartLimit to fail")
	}
	if _, err := owner.InspectRaw(ctx); err != nil {
		t.Fatalf("owner should still be unconsumed after failed OpenWithOwner: %v", err)
	}

	// 3. Concurrent OpenWithOwner must serialize and allow exactly one winner.
	var (
		wg      sync.WaitGroup
		winners atomic.Int32
		rtMu    sync.Mutex
		winner  *durable.Runtime
	)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rt, openErr := durable.OpenWithOwner(owner, durable.Options{})
			if openErr == nil {
				winners.Add(1)
				rtMu.Lock()
				winner = rt
				rtMu.Unlock()
			}
		}()
	}
	wg.Wait()
	if got := winners.Load(); got != 1 {
		t.Fatalf("concurrent OpenWithOwner winners = %d, want 1", got)
	}
	// Closing a consumed owner is a safe no-op and must NOT drop Runtime's lock.
	if err := owner.Close(); err != nil {
		t.Fatalf("Close consumed owner: %v", err)
	}
	if _, err := durable.AcquireOwnership(dbPath); !errors.Is(err, durable.ErrOwnerLocked) {
		t.Fatalf("lock lost after closing consumed owner: %v", err)
	}

	// Write a document so DB is non-empty.
	docDef := durable.DocumentDefinition{Key: "test.doc", Version: 1}
	if err := winner.Transaction(ctx, func(tx *durable.Tx) error {
		return tx.PutDocument(docDef, map[string]string{"hello": "world"})
	}); err != nil {
		t.Fatalf("PutDocument: %v", err)
	}

	// 4. CloseRetainingOwnership closes SQLite while keeping the exact cross-process lock FD.
	retained, err := winner.CloseRetainingOwnership()
	if err != nil {
		t.Fatalf("CloseRetainingOwnership: %v", err)
	}
	if retained == nil {
		t.Fatal("CloseRetainingOwnership returned nil owner")
	}
	// Lock must STILL be held (zero unlock gap).
	if _, err := durable.AcquireOwnership(dbPath); !errors.Is(err, durable.ErrOwnerLocked) {
		t.Fatalf("AcquireOwnership during retained ownership = %v, want ErrOwnerLocked", err)
	}
	// Second CloseRetainingOwnership returns ErrClosed; Close() is idempotent.
	if _, err := winner.CloseRetainingOwnership(); !errors.Is(err, durable.ErrClosed) {
		t.Fatalf("second CloseRetainingOwnership = %v, want ErrClosed", err)
	}
	if err := winner.Close(); err != nil {
		t.Fatalf("Close after CloseRetainingOwnership: %v", err)
	}

	// Retained owner can inspect and delete files safely under the lock.
	raw2, err := retained.InspectRaw(ctx)
	if err != nil {
		t.Fatalf("retained.InspectRaw: %v", err)
	}
	if !raw2.Exists || raw2.SchemaVersion != 7 {
		t.Fatalf("retained.InspectRaw = %+v, want Exists=true SchemaVersion=7", raw2)
	}
	if _, ok := raw2.Document("test.doc"); !ok {
		t.Fatal("expected test.doc in InspectRaw documents")
	}
	if err := retained.Close(); err != nil {
		t.Fatalf("retained.Close: %v", err)
	}

	// After releasing retained owner, a fresh AcquireOwnership succeeds.
	reacquired, err := durable.AcquireOwnership(dbPath)
	if err != nil {
		t.Fatalf("AcquireOwnership after release: %v", err)
	}
	_ = reacquired.Close()
}

func TestReleaseOwnerSameFileGuard(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "samefile.sqlite")
	owner, err := durable.AcquireOwnership(dbPath)
	if err != nil {
		t.Fatalf("AcquireOwnership: %v", err)
	}
	lockPath := owner.LockPath()
	// Simulate an external unlink + replacement file at lockPath with a different inode.
	if err := os.Remove(lockPath); err != nil {
		t.Fatalf("Remove lockPath: %v", err)
	}
	if err := os.WriteFile(lockPath, []byte("replacement"), 0o600); err != nil {
		t.Fatalf("WriteFile replacement: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("owner.Close: %v", err)
	}
	data, err := os.ReadFile(lockPath)
	if err != nil {
		t.Fatalf("replacement lock file was wrongly unlinked: %v", err)
	}
	if string(data) != "replacement" {
		t.Fatalf("replacement lock file content = %q", data)
	}
}

func TestInspectRawLegacySchemasAndNoMutation(t *testing.T) {
	ctx := context.Background()

	// v0: empty uninitialized SQLite file
	t.Run("v0_uninitialized", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "v0.sqlite")
		db, err := sql.Open("sqlite", p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE TABLE dummy (x INT)`); err != nil {
			t.Fatal(err)
		}
		_ = db.Close()
		owner, err := durable.AcquireOwnership(p)
		if err != nil {
			t.Fatal(err)
		}
		defer owner.Close()
		raw, err := owner.InspectRaw(ctx)
		if err != nil {
			t.Fatalf("InspectRaw v0: %v", err)
		}
		if !raw.Exists || !raw.Uninitialized || raw.SchemaVersion != 0 {
			t.Fatalf("unexpected v0 raw: %+v", raw)
		}
	})

	// v1: legacy documents table, no cancel_requested/background/restarts/snapshot_ref
	t.Run("v1_legacy", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "v1.sqlite")
		db, err := sql.Open("sqlite", p)
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec(`
			PRAGMA user_version = 1;
			CREATE TABLE tasks (
				id INTEGER PRIMARY KEY, owner INTEGER, request_key TEXT NOT NULL,
				kind TEXT NOT NULL, version INTEGER NOT NULL, input BLOB NOT NULL,
				status TEXT NOT NULL, phase TEXT NOT NULL, checkpoint BLOB, park BLOB,
				wake BLOB, result BLOB, error TEXT NOT NULL DEFAULT '', held_status TEXT NOT NULL DEFAULT ''
			);
			CREATE TABLE tools (
				task_id INTEGER NOT NULL, key TEXT NOT NULL, intent_id TEXT NOT NULL UNIQUE,
				name TEXT NOT NULL, arguments BLOB NOT NULL, replay TEXT NOT NULL,
				status TEXT NOT NULL, result BLOB, error TEXT NOT NULL DEFAULT '',
				PRIMARY KEY (task_id, key)
			);
			CREATE TABLE documents (
				key TEXT NOT NULL, revision INTEGER NOT NULL, version INTEGER NOT NULL, value BLOB NOT NULL,
				PRIMARY KEY (key, revision)
			);
			INSERT INTO tasks (id, request_key, kind, version, input, status, phase)
				VALUES (1, 'k1', 'demo', 1, '{}', 'running', 'p1');
			INSERT INTO tools (task_id, key, intent_id, name, arguments, replay, status)
				VALUES (1, 't1', 'intent-v1', 'bash', '{}', 'unsafe', 'intent');
			INSERT INTO documents (key, revision, version, value) VALUES ('dura.conversation', 1, 1, '{"count":0}');
		`)
		if err != nil {
			t.Fatal(err)
		}
		_ = db.Close()

		owner, err := durable.AcquireOwnership(p)
		if err != nil {
			t.Fatal(err)
		}
		defer owner.Close()
		raw, err := owner.InspectRaw(ctx)
		if err != nil {
			t.Fatalf("InspectRaw v1: %v", err)
		}
		if raw.SchemaVersion != 1 || len(raw.LiveTasks) != 1 || raw.LiveTasks[0].Status != durable.Running {
			t.Fatalf("unexpected v1 tasks: %+v", raw)
		}
		inFlight := raw.InFlightTools()
		if len(inFlight) != 1 || inFlight[0].IntentID != "intent-v1" || inFlight[0].ReplayPolicy != durable.ReplayUnsafe {
			t.Fatalf("unexpected v1 tools: %+v", inFlight)
		}
		if _, ok := raw.Document("dura.conversation"); !ok {
			t.Fatal("missing v1 dura.conversation document")
		}
		// Verify InspectRaw did NOT mutate user_version or reset running task.
		db2, err := sql.Open("sqlite", p)
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
		var uv int
		var st string
		_ = db2.QueryRow("PRAGMA user_version").Scan(&uv)
		_ = db2.QueryRow("SELECT status FROM tasks WHERE id = 1").Scan(&st)
		if uv != 1 || st != "running" {
			t.Fatalf("InspectRaw mutated DB: user_version=%d status=%q", uv, st)
		}
	})

	// v4 and v6: document_records + documents, v4 lacks background/restarts, v6 lacks tools.snapshot_ref
	for _, ver := range []int{4, 6} {
		t.Run("v"+string(rune('0'+ver))+"_legacy", func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "legacy.sqlite")
			db, err := sql.Open("sqlite", p)
			if err != nil {
				t.Fatal(err)
			}
			extraTaskCols := ""
			if ver >= 5 {
				extraTaskCols = ", background INTEGER NOT NULL DEFAULT 0, restarts INTEGER NOT NULL DEFAULT 0, abort_running INTEGER NOT NULL DEFAULT 0"
			}
			_, err = db.Exec(`
				CREATE TABLE tasks (
					id INTEGER PRIMARY KEY, owner INTEGER, request_key TEXT NOT NULL,
					kind TEXT NOT NULL, version INTEGER NOT NULL, input BLOB NOT NULL,
					status TEXT NOT NULL, phase TEXT NOT NULL, checkpoint BLOB, park BLOB,
					wake BLOB, result BLOB, error TEXT NOT NULL DEFAULT '', held_status TEXT NOT NULL DEFAULT '',
					cancel_requested INTEGER NOT NULL DEFAULT 0, cancel_reason TEXT NOT NULL DEFAULT ''` + extraTaskCols + `
				);
				CREATE TABLE tools (
					task_id INTEGER NOT NULL, key TEXT NOT NULL, intent_id TEXT NOT NULL UNIQUE,
					name TEXT NOT NULL, arguments BLOB NOT NULL, replay TEXT NOT NULL,
					status TEXT NOT NULL, result BLOB, error TEXT NOT NULL DEFAULT '',
					PRIMARY KEY (task_id, key)
				);
				CREATE TABLE commits (seq INTEGER PRIMARY KEY, changes BLOB NOT NULL DEFAULT '{}');
				CREATE TABLE document_records (id INTEGER PRIMARY KEY, owner INTEGER, key TEXT NOT NULL, created_at INTEGER NOT NULL, retired_at INTEGER);
				CREATE TABLE documents (document_id INTEGER NOT NULL, revision INTEGER NOT NULL, version INTEGER NOT NULL, value BLOB NOT NULL, commit_seq INTEGER NOT NULL, PRIMARY KEY (document_id, revision));
				INSERT INTO tasks (id, request_key, kind, version, input, status, phase) VALUES (1, 'k', 'demo', 1, '{}', 'running', 'p');
				INSERT INTO tools (task_id, key, intent_id, name, arguments, replay, status) VALUES (1, 't1', 'int-legacy', 'write', '{}', 'unsafe', 'intent');
				INSERT INTO document_records (id, key, created_at) VALUES (1, 'dura.conversation', 1);
				INSERT INTO documents (document_id, revision, version, value, commit_seq) VALUES (1, 1, 1, '{"count":0}', 1);
			`)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("PRAGMA user_version = " + string(rune('0'+ver))); err != nil {
				t.Fatal(err)
			}
			_ = db.Close()

			owner, err := durable.AcquireOwnership(p)
			if err != nil {
				t.Fatal(err)
			}
			defer owner.Close()
			raw, err := owner.InspectRaw(ctx)
			if err != nil {
				t.Fatalf("InspectRaw v%d: %v", ver, err)
			}
			if raw.SchemaVersion != ver || len(raw.LiveTasks) != 1 || len(raw.Tools) != 1 {
				t.Fatalf("unexpected v%d raw: %+v", ver, raw)
			}
			if _, ok := raw.Document("dura.conversation"); !ok {
				t.Fatalf("missing v%d dura.conversation doc", ver)
			}
		})
	}
}
