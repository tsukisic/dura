package memory

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// testStore opens a store and a safe filesystem in temporary directories, and
// points the memory root at a temporary one too: no test may touch the real
// ~/.agents/memory.
func testStore(t *testing.T) (*Store, *SafeFS, string) {
	t.Helper()
	root := t.TempDir()
	t.Setenv("HOME", filepath.Join(root, "home"))
	t.Setenv(dataDirEnv, filepath.Join(root, "data"))
	t.Setenv(duraMemoryEnv, filepath.Join(root, "memory"))
	memRoot, err := memoryRoot()
	if err != nil {
		t.Fatal(err)
	}
	if err := ensureMemoryDirs(memRoot); err != nil {
		t.Fatal(err)
	}
	store, err := openStore(filepath.Join(root, "control.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.close() })
	files, err := newSafeFS(store, memRoot)
	if err != nil {
		t.Fatal(err)
	}
	return store, files, memRoot
}

func TestMemoryDirsNeverCreateNestedRepository(t *testing.T) {
	_, _, root := testStore(t)
	for _, dir := range []string{"daily", "summaries", "core/topics"} {
		info, err := os.Stat(filepath.Join(root, dir))
		if err != nil || !info.IsDir() {
			t.Fatalf("missing %s: %v", dir, err)
		}
	}
	if _, err := os.Lstat(filepath.Join(root, ".git")); !os.IsNotExist(err) {
		t.Fatal("memory root must not hold a nested repository")
	}
}

func TestStoreCreatesOnlyMemoryTables(t *testing.T) {
	store, _, _ := testStore(t)
	rows, err := store.db.QueryContext(t.Context(), "SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(names, ","); got != "events,file_ownership,route_events,route_state,watermarks" {
		t.Fatalf("unexpected schema: %s", got)
	}
}

func TestStoreUpgradePreservesPendingRouteResult(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	path := filepath.Join(home, "memory.db")
	ctx := t.Context()
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = old.Close() })
	if _, err := old.ExecContext(ctx, `
  CREATE TABLE route_state (
   session_id TEXT NOT NULL PRIMARY KEY, scope TEXT NOT NULL, injected_json TEXT NOT NULL,
   last_prompt_hash TEXT NOT NULL, degraded_noticed INTEGER NOT NULL,
   last_event_id TEXT NOT NULL DEFAULT '', last_result_json TEXT NOT NULL DEFAULT '{}',
   updated_at TEXT NOT NULL
  );
  INSERT INTO route_state VALUES
   ('pending', 'dir:/later-scope', '["runtime"]', '', 0, 'entry-1',
    '{"sessionId":"pending","scope":"global","shouldInject":true,"additionalContext":"original card body"}', ''),
   ('never-routed', 'global', '[]', '', 0, '', '{}', '');
 `); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.close() })
	engine := newMemoryEngine(store, nil, home, Config{})
	result, err := engine.RouteTopics(ctx, TopicRouteInput{
		Host: hookHostDura, SessionID: "pending", Scope: memoryGlobalScope, EventID: "entry-1", Prompt: "replayed input",
	})
	if err != nil || !result.ShouldInject || result.AdditionalContext != "original card body" {
		t.Fatalf("upgrade lost the previous hook result: %+v, %v", result, err)
	}
	var eventCount int
	if err := store.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM route_events").Scan(&eventCount); err != nil || eventCount != 1 {
		t.Fatalf("upgraded route events = %d, err=%v", eventCount, err)
	}
	if _, err := store.db.ExecContext(ctx, "DELETE FROM route_events WHERE session_id = 'pending' AND event_id = 'entry-1'"); err != nil {
		t.Fatal(err)
	}
	if err := store.close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.close() })
	cached, err := readRouteEvent(ctx, reopened.db, "pending", memoryGlobalScope, "entry-1")
	if err != nil || cached != nil {
		t.Fatalf("reopen restored an acknowledged result: %+v, %v", cached, err)
	}
}

func TestStorePragmasAndTransactions(t *testing.T) {
	store, _, _ := testStore(t)
	var mode string
	if err := store.db.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil || !strings.EqualFold(mode, "wal") {
		t.Fatalf("journal mode %q err %v", mode, err)
	}
	var timeout int
	if err := store.db.QueryRow(`PRAGMA busy_timeout`).Scan(&timeout); err != nil || timeout != 5000 {
		t.Fatalf("busy timeout %d err %v", timeout, err)
	}
	var foreign int
	if err := store.db.QueryRow(`PRAGMA foreign_keys`).Scan(&foreign); err != nil || foreign != 1 {
		t.Fatalf("foreign keys %d err %v", foreign, err)
	}
	tx, err := store.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO events (id, source, kind, scope, ts, body) VALUES ('e1','agent','decision','scope','2026-11-27T00:00:00Z','body')`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var body string
	if err := store.db.QueryRow(`SELECT body FROM events WHERE id = 'e1'`).Scan(&body); err != nil || body != "body" {
		t.Fatalf("event body %q err %v", body, err)
	}
	// The primary keys of the bookkeeping tables must reject duplicates.
	if _, err := store.db.Exec(`INSERT INTO watermarks (job_id, key, status) VALUES ('j','k','ok')`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`INSERT INTO watermarks (job_id, key, status) VALUES ('j','k','ok')`); err == nil {
		t.Fatal("duplicate watermark accepted")
	}
}

func TestSafeFSWritesRecordOwnershipAndRefusesForeignDeletes(t *testing.T) {
	_, files, root := testStore(t)
	daily := filepath.Join(root, "daily", "2026-11-27.md")
	if err := files.WriteMarkdown(daily, "# 2026-11-27\n\n- 一条记忆\n", "dura"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(daily)
	if err != nil || string(data) != "# 2026-11-27\n\n- 一条记忆\n" {
		t.Fatalf("write: %q %v", data, err)
	}
	var recordedPath, sha, owner string
	if err := files.store.db.QueryRow(`SELECT path, sha256, created_by FROM file_ownership`).Scan(&recordedPath, &sha, &owner); err != nil {
		t.Fatal(err)
	}
	// The recorded path is the resolved one, since /var is a symlink to
	// /private/var on macOS; it must still be the file that was written.
	if resolvedDaily, err := filepath.EvalSymlinks(filepath.Dir(daily)); err != nil ||
		recordedPath != filepath.Join(resolvedDaily, filepath.Base(daily)) {
		t.Fatalf("recorded path %q, wrote %q (%v)", recordedPath, daily, err)
	}
	if sha != hashOf(data) || owner != "dura" {
		t.Fatalf("ownership sha=%q owner=%q", sha, owner)
	}
	// A file the user edits is no longer the file Dura wrote, and the
	// refusal says so rather than reporting a missing record.
	if err := os.WriteFile(daily, []byte("手工修改\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := files.DeleteFile(daily); !errors.Is(err, errModified) {
		t.Fatalf("edited file: %v", err)
	}
	// Rewriting it brings the record back in line with the disk.
	if err := files.WriteMarkdown(daily, "Dura 重写\n", "dura"); err != nil {
		t.Fatal(err)
	}
	if err := files.DeleteFile(daily); err != nil {
		t.Fatalf("refused to delete its own file: %v", err)
	}
	// A file Dura never wrote, even empty, is not its to remove…
	foreign := filepath.Join(root, "core", "profile.md")
	if err := os.WriteFile(foreign, []byte("用户手写\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := files.DeleteFile(foreign); !errors.Is(err, errNotOwned) {
		t.Fatalf("foreign file: %v", err)
	}
	// …unless it is empty.
	empty := filepath.Join(root, "summaries", "empty.md")
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := files.DeleteFile(empty); err != nil {
		t.Fatalf("empty file: %v", err)
	}
}

func TestSafeFSLegacyControlOwnershipRowRemainsOwned(t *testing.T) {
	ctx := t.Context()
	t.Setenv("HOME", t.TempDir())
	_, files, root := testStore(t)
	legacyFile := filepath.Join(root, "core", "projects", "legacy.md")
	if err := os.MkdirAll(filepath.Dir(legacyFile), 0o700); err != nil {
		t.Fatal(err)
	}
	legacyBody := []byte("# legacy projection\n")
	if err := os.WriteFile(legacyFile, legacyBody, 0o600); err != nil {
		t.Fatal(err)
	}
	resolvedPath, err := files.resolve(legacyFile, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := files.store.db.ExecContext(ctx, `INSERT INTO file_ownership (path, sha256, created_by, created_at, updated_at)
		VALUES (?, ?, 'control', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`,
		resolvedPath, hashOf(legacyBody)); err != nil {
		t.Fatal(err)
	}
	sha, owned, err := files.ownedHash(legacyFile)
	if err != nil || !owned || sha != hashOf(legacyBody) {
		t.Fatalf("ownedHash for legacy control row: sha=%q owned=%v err=%v", sha, owned, err)
	}
	// Dura can cleanly update a legacy control-owned file and later delete it.
	if err := files.WriteMarkdown(legacyFile, "# updated by dura\n", "dura"); err != nil {
		t.Fatalf("update legacy control-owned file: %v", err)
	}
	if err := files.DeleteFile(legacyFile); err != nil {
		t.Fatalf("delete updated legacy control-owned file: %v", err)
	}

	// Direct delete of an unmodified legacy control-owned file also succeeds.
	legacyDeleteOnly := filepath.Join(root, "core", "projects", "legacy-delete.md")
	if err := os.WriteFile(legacyDeleteOnly, legacyBody, 0o600); err != nil {
		t.Fatal(err)
	}
	resolvedDeleteOnly, err := files.resolve(legacyDeleteOnly, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := files.store.db.ExecContext(ctx, `INSERT INTO file_ownership (path, sha256, created_by, created_at, updated_at)
		VALUES (?, ?, 'control', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`,
		resolvedDeleteOnly, hashOf(legacyBody)); err != nil {
		t.Fatal(err)
	}
	if err := files.DeleteFile(legacyDeleteOnly); err != nil {
		t.Fatalf("delete unmodified legacy control-owned file: %v", err)
	}
}

func TestSafeFSRefusesEscapeByDotDotAndSymlink(t *testing.T) {
	_, files, root := testStore(t)
	outside := filepath.Join(filepath.Dir(root), "outside.md")
	if err := files.WriteMarkdown(filepath.Join(root, "..", filepath.Base(filepath.Dir(root)), "outside.md"), "x", "dura"); err == nil {
		t.Fatalf("wrote outside the root: %s", outside)
	}
	if _, err := os.Stat(outside); !os.IsNotExist(err) {
		t.Fatal("escape file was created")
	}
	if err := files.WriteMarkdown(filepath.Join(root, "daily", "..", "..", "escape.md"), "x", "dura"); err == nil {
		t.Fatal("dot-dot escaped the root")
	}
	// A symlink inside the root pointing out of it must not be followed.
	link := filepath.Join(root, "daily", "link")
	if err := os.Symlink(filepath.Dir(root), link); err != nil {
		t.Fatal(err)
	}
	if err := files.WriteMarkdown(filepath.Join(link, "escape.md"), "x", "dura"); err == nil {
		t.Fatal("symlink escaped the root")
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(root), "escape.md")); !os.IsNotExist(err) {
		t.Fatal("symlink target was written")
	}
	// A blank path is refused rather than resolving to the root itself.
	if err := files.WriteMarkdown("  ", "x", "dura"); err == nil {
		t.Fatal("blank path accepted")
	}
}

func TestOpenMemoryPathFromRoot(t *testing.T) {
	root := t.TempDir()
	t.Setenv(duraMemoryEnv, filepath.Join(root, "mem"))
	memRoot, err := memoryRoot()
	if err != nil || memRoot != filepath.Join(root, "mem") {
		t.Fatalf("root %q err %v", memRoot, err)
	}
	store, files, err := openMemory(memRoot, filepath.Join(root, "data", "memory.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	if _, err := os.Stat(filepath.Join(root, "data", "memory.db")); err != nil {
		t.Fatalf("database file: %v", err)
	}
	if err := files.WriteMarkdown(filepath.Join(memRoot, "core", "index.md"), "- 索引\n", "dura"); err != nil {
		t.Fatal(err)
	}
}

func TestEngineOpensStoreBesideItsDataAndNeverInMemoryRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "private")
	memRoot := filepath.Join(t.TempDir(), "memory")
	t.Setenv(duraMemoryEnv, memRoot)
	eng, err := Open(Config{DataDir: root, MemoryDir: memRoot})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if _, err := os.Stat(filepath.Join(root, "memory.db")); err != nil {
		t.Fatalf("store beside the data: %v", err)
	}
	if _, err := os.Stat(filepath.Join(memRoot, "memory.db")); !os.IsNotExist(err) {
		t.Fatal("database must not live in the memory repository")
	}
	var tables int
	if err := eng.store.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'`).Scan(&tables); err != nil || tables != 5 {
		t.Fatalf("tables %d err %v", tables, err)
	}
}

// The real data root may contain spaces ("Application Support"), so the DSN
// must survive a space in the path.
func TestOpenStoreHandlesSpaceInPath(t *testing.T) {
	root := filepath.Join(t.TempDir(), "Application Support", "dura")
	memRoot := filepath.Join(t.TempDir(), "memory")
	t.Setenv(duraMemoryEnv, memRoot)
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	store, files, err := openMemory(memRoot, storePath(root))
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	if _, err := store.db.Exec(`INSERT INTO watermarks (job_id, key, status) VALUES ('j1','k1','ok')`); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(memRoot, "daily", "2026-11-27.md")
	if err := files.WriteMarkdown(path, "- 记录\n", "dura"); err != nil {
		t.Fatal(err)
	}
	if err := files.DeleteFile(path); err != nil {
		t.Fatalf("delete own file: %v", err)
	}
}

func TestOpenRejectsLegacyMemoryDatabase(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HOME", root)
	dbPath := filepath.Join(root, "memory.db")
	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = raw.ExecContext(t.Context(), "CREATE TABLE revisions (id TEXT PRIMARY KEY)")
	if err := errors.Join(err, raw.Close()); err != nil {
		t.Fatal(err)
	}
	eng, err := Open(Config{DataDir: root, MemoryDir: filepath.Join(root, "markdown"), DBPath: dbPath})
	if err == nil {
		t.Cleanup(func() { _ = eng.Close() })
		t.Fatal("legacy schema accepted")
	}
	if !strings.Contains(err.Error(), "请先移走 memory.db") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSocketCallTimeoutCoversConsolidateRun(t *testing.T) {
	if got := socketCallTimeout("/memory/consolidate"); got != 35*time.Minute || got <= consolidateRunTimeout {
		t.Fatalf("consolidate socket timeout = %v, want 35m (> %v)", got, consolidateRunTimeout)
	}
	if got := socketCallTimeout("/memory/topic"); got != 5*time.Minute {
		t.Fatalf("topic socket timeout = %v, want 5m", got)
	}
	if got := socketCallTimeout("/memory/add"); got != 30*time.Second {
		t.Fatalf("default socket timeout = %v, want 30s", got)
	}
	if got := socketCallTimeout("/watch/check"); got != 30*time.Second {
		t.Fatalf("retired /watch/check timeout = %v, want default 30s", got)
	}
}
