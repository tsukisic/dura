package durable_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strconv"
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
	if !raw2.Exists || raw2.SchemaVersion != 9 {
		t.Fatalf("retained.InspectRaw = %+v, want Exists=true SchemaVersion=9", raw2)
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

func TestInspectRawTerminalSchemaAndNoMutation(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()

	t.Run("v0_uninitialized", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "v0.sqlite")
		db, err := sql.Open("sqlite", p)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE TABLE dummy (x INT)`); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		owner, err := durable.AcquireOwnership(p)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := owner.Close(); err != nil {
				t.Errorf("owner.Close v0: %v", err)
			}
		})
		raw, err := owner.InspectRaw(ctx)
		if err != nil {
			t.Fatalf("InspectRaw v0: %v", err)
		}
		if !raw.Exists || !raw.Uninitialized || raw.SchemaVersion != 0 {
			t.Fatalf("unexpected v0 raw: %+v", raw)
		}
	})

	t.Run("v9_full_read", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "v9.sqlite")
		r, err := durable.Open(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Register(durable.TaskDefinition{
			Kind: "demo", Version: 1, InitialPhase: "p1",
			Phases: map[string]durable.PhaseFunc{
				"p1": func(ctx context.Context, task *durable.TaskContext) error {
					return task.Commit(ctx, func(tx *durable.Tx) error {
						return tx.Checkpoint("p2", nil)
					})
				},
				"p2": func(context.Context, *durable.TaskContext) error { return nil },
			},
		}); err != nil {
			t.Fatal(err)
		}
		var taskID durable.TaskID
		if err := r.Transaction(ctx, func(tx *durable.Tx) error {
			var err error
			taskID, err = tx.Submit(durable.Submission{Key: "k1", Kind: "demo", Version: 1})
			if err != nil {
				return err
			}
			if err := tx.PutDocument(durable.DocumentDefinition{Key: "dura.conversation", Version: 1}, map[string]int{"count": 0}); err != nil {
				return err
			}
			if err := tx.EnsureConversation(durable.Conversation{ID: "child-1", ParentID: durable.RootConversationID, Kind: "child"}); err != nil {
				return err
			}
			if _, err := tx.AppendEntry(durable.RootConversationID, durable.EntryRecord{ID: "e1", Type: "message", Data: []byte(`{"n":1}`)}); err != nil {
				return err
			}
			if _, err := tx.AppendEntry("child-1", durable.EntryRecord{ID: "c1", Type: "message", Data: []byte(`{"n":2}`)}); err != nil {
				return err
			}
			if _, err := tx.PutSubmission(durable.TurnSubmission{
				ConversationID: durable.RootConversationID,
				TurnKey:        "turn-1",
				InputHash:      "hash",
				GenerationID:   taskID,
				UserEntryID:    "e1",
			}); err != nil {
				return err
			}
			_, err = tx.PutSubmission(durable.TurnSubmission{
				ConversationID: "child-1",
				TurnKey:        "child-turn",
				GenerationID:   0,
			})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := r.Transaction(ctx, func(tx *durable.Tx) error {
			return tx.Cancel(taskID, "stop")
		}); err != nil {
			t.Fatal(err)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}

		owner, err := durable.AcquireOwnership(p)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := owner.Close(); err != nil {
				t.Errorf("owner.Close v9: %v", err)
			}
		})
		raw, err := owner.InspectRaw(ctx)
		if err != nil {
			t.Fatalf("InspectRaw v9: %v", err)
		}
		if raw.SchemaVersion != 9 || raw.Uninitialized {
			t.Fatalf("unexpected v9 header: %+v", raw)
		}
		if len(raw.Tasks) != 1 || raw.Tasks[0].ConversationID != durable.RootConversationID {
			t.Fatalf("unexpected v9 tasks: %+v", raw.Tasks)
		}
		if len(raw.Conversations) != 2 {
			t.Fatalf("unexpected v9 conversations: %+v", raw.Conversations)
		}
		rootEntries := raw.ConversationEntries(durable.RootConversationID)
		if len(rootEntries) != 1 || rootEntries[0].ID != "e1" {
			t.Fatalf("unexpected root entries: %+v", rootEntries)
		}
		childEntries := raw.ConversationEntries("child-1")
		if len(childEntries) != 1 || childEntries[0].ID != "c1" {
			t.Fatalf("unexpected child entries: %+v", childEntries)
		}
		rootSubs := raw.ConversationSubmissions(durable.RootConversationID)
		if len(rootSubs) != 1 || rootSubs[0].TurnKey != "turn-1" || rootSubs[0].GenerationID != taskID {
			t.Fatalf("unexpected root submissions: %+v", rootSubs)
		}
		childSubs := raw.ConversationSubmissions("child-1")
		if len(childSubs) != 1 || childSubs[0].TurnKey != "child-turn" {
			t.Fatalf("unexpected child submissions: %+v", childSubs)
		}
		if _, ok := raw.Document("dura.conversation"); !ok {
			t.Fatal("missing dura.conversation document")
		}

		// InspectRaw must stay read-only: user_version and the live task survive.
		db2, err := sql.Open("sqlite", p)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := db2.Close(); err != nil {
				t.Errorf("db2.Close: %v", err)
			}
		})
		var uv int
		var status string
		if err := db2.QueryRow("PRAGMA user_version").Scan(&uv); err != nil {
			t.Fatal(err)
		}
		if err := db2.QueryRow("SELECT status FROM tasks WHERE id = ?", int64(taskID)).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if uv != 9 || status == "running" {
			t.Fatalf("InspectRaw mutated DB: user_version=%d status=%q", uv, status)
		}
	})

	t.Run("unsupported_versions_rejected", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		for _, version := range []int{1, 4, 6, 7, 8, 10} {
			p := filepath.Join(t.TempDir(), "legacy.sqlite")
			db, err := sql.Open("sqlite", p)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("CREATE TABLE tasks (id INTEGER PRIMARY KEY, request_key TEXT NOT NULL)"); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("PRAGMA user_version = " + strconv.Itoa(version)); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			owner, err := durable.AcquireOwnership(p)
			if err != nil {
				t.Fatal(err)
			}
			_, err = owner.InspectRaw(ctx)
			if closeErr := owner.Close(); closeErr != nil {
				t.Fatalf("owner.Close v%d: %v", version, closeErr)
			}
			if !errors.Is(err, durable.ErrUnsupportedSchema) {
				t.Fatalf("InspectRaw v%d error = %v, want ErrUnsupportedSchema", version, err)
			}
			db2, err := sql.Open("sqlite", p)
			if err != nil {
				t.Fatal(err)
			}
			var uv int
			if scanErr := db2.QueryRow("PRAGMA user_version").Scan(&uv); scanErr != nil {
				t.Fatal(scanErr)
			}
			if closeErr := db2.Close(); closeErr != nil {
				t.Fatal(closeErr)
			}
			if uv != version {
				t.Fatalf("InspectRaw v%d mutated user_version to %d", version, uv)
			}
		}
	})
}
