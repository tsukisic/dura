package memory

import (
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
	for _, dir := range []string{"daily", "core/projects", "proposals"} {
		info, err := os.Stat(filepath.Join(root, dir))
		if err != nil || !info.IsDir() {
			t.Fatalf("missing %s: %v", dir, err)
		}
	}
	if _, err := os.Lstat(filepath.Join(root, ".git")); !os.IsNotExist(err) {
		t.Fatal("memory root must not hold a nested repository")
	}
}

func TestStoreCreatesAllTablesAndFTSSurvivesRebuild(t *testing.T) {
	store, _, _ := testStore(t)
	want := []string{"events", "revisions", "anchors", "anchors_fts", "watermarks", "watchers", "inbox", "file_ownership", "hook_windows", "hook_event_cache"}
	for _, table := range want {
		var name string
		err := store.db.QueryRow(`SELECT name FROM sqlite_master WHERE name = ?`, table).Scan(&name)
		if err != nil {
			t.Fatalf("table %s: %v", table, err)
		}
	}
	now := time.Now().UTC().Format(time.RFC3339)
	for i, anchor := range []struct{ id, memory, scope, signature, files string }{
		{"a1", "m1", "github.com/x/y", "store.go panic nil map on reload", `["store.go"]`},
		{"a2", "m2", "github.com/x/y", "fts rebuild wipes anchors index", `["store.go"]`},
		{"a3", "m3", "github.com/other/z", "unrelated migration note", `["app.go"]`},
	} {
		if _, err := store.db.Exec(`INSERT INTO anchors (id, revision_id, memory_id, scope, anchor_type, signature, files_json, weight, created_at)
			VALUES (?, ?, ?, ?, 'failure', ?, ?, 1.0, ?)`, anchor.id, "r"+string(rune('1'+i)), anchor.memory, anchor.scope, anchor.signature, anchor.files, now); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.RebuildAnchorsFTS(); err != nil {
		t.Fatal(err)
	}
	hits, err := store.SearchAnchorsFTS("github.com/x/y", "panic store.go", 5)
	if err != nil || len(hits) != 1 || hits[0].AnchorID != "a1" || hits[0].MemoryID != "m1" {
		t.Fatalf("hits=%+v err=%v", hits, err)
	}
	// Rebuilding twice must not duplicate rows, and must pick up a change.
	if _, err := store.db.Exec(`UPDATE anchors SET signature = 'fts rebuild wipes anchors index' WHERE id = 'a3'`); err != nil {
		t.Fatal(err)
	}
	if err := store.RebuildAnchorsFTS(); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM anchors_fts`).Scan(&count); err != nil || count != 3 {
		t.Fatalf("fts rows = %d, err = %v", count, err)
	}
	hits, err = store.SearchAnchorsFTS("github.com/x/y", "rebuild anchors", 5)
	if err != nil || len(hits) != 1 || hits[0].AnchorID != "a2" {
		t.Fatalf("scoped hits=%+v err=%v", hits, err)
	}
	// The scope filter is what keeps one project's failures out of another's.
	if hits, err := store.SearchAnchorsFTS("github.com/other/z", "panic store.go", 5); err != nil || len(hits) != 0 {
		t.Fatalf("scope leak: %+v %v", hits, err)
	}
	// An empty scope searches every project.
	if hits, err := store.SearchAnchorsFTS("", "panic store.go", 5); err != nil || len(hits) != 1 || hits[0].AnchorID != "a1" {
		t.Fatalf("global hits: %+v %v", hits, err)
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
	if err := files.WriteMarkdown(daily, "# 2026-11-27\n\n- 一条记忆\n", "control"); err != nil {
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
	if sha != hashOf(data) || owner != "control" {
		t.Fatalf("ownership sha=%q owner=%q", sha, owner)
	}
	// A file the user edits is no longer the file Control wrote, and the
	// refusal says so rather than reporting a missing record.
	if err := os.WriteFile(daily, []byte("手工修改\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := files.DeleteFile(daily); !errors.Is(err, errModified) {
		t.Fatalf("edited file: %v", err)
	}
	// Rewriting it brings the record back in line with the disk.
	if err := files.WriteMarkdown(daily, "Control 重写\n", "control"); err != nil {
		t.Fatal(err)
	}
	if err := files.DeleteFile(daily); err != nil {
		t.Fatalf("refused to delete its own file: %v", err)
	}
	// A file Control never wrote, even empty, is not its to remove…
	foreign := filepath.Join(root, "core", "profile.md")
	if err := os.WriteFile(foreign, []byte("用户手写\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := files.DeleteFile(foreign); !errors.Is(err, errNotOwned) {
		t.Fatalf("foreign file: %v", err)
	}
	// …unless it is empty.
	empty := filepath.Join(root, "proposals", "empty.md")
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := files.DeleteFile(empty); err != nil {
		t.Fatalf("empty file: %v", err)
	}
}

func TestSafeFSRefusesEscapeByDotDotAndSymlink(t *testing.T) {
	_, files, root := testStore(t)
	outside := filepath.Join(filepath.Dir(root), "outside.md")
	if err := files.WriteMarkdown(filepath.Join(root, "..", filepath.Base(filepath.Dir(root)), "outside.md"), "x", "control"); err == nil {
		t.Fatalf("wrote outside the root: %s", outside)
	}
	if _, err := os.Stat(outside); !os.IsNotExist(err) {
		t.Fatal("escape file was created")
	}
	if err := files.WriteMarkdown(filepath.Join(root, "daily", "..", "..", "escape.md"), "x", "control"); err == nil {
		t.Fatal("dot-dot escaped the root")
	}
	// A symlink inside the root pointing out of it must not be followed.
	link := filepath.Join(root, "daily", "link")
	if err := os.Symlink(filepath.Dir(root), link); err != nil {
		t.Fatal(err)
	}
	if err := files.WriteMarkdown(filepath.Join(link, "escape.md"), "x", "control"); err == nil {
		t.Fatal("symlink escaped the root")
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(root), "escape.md")); !os.IsNotExist(err) {
		t.Fatal("symlink target was written")
	}
	// A blank path is refused rather than resolving to the root itself.
	if err := files.WriteMarkdown("  ", "x", "control"); err == nil {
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
	if err := files.WriteMarkdown(filepath.Join(memRoot, "core", "index.md"), "- 索引\n", "control"); err != nil {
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
	if err := eng.store.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'`).Scan(&tables); err != nil || tables < 9 {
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
	if _, err := store.db.Exec(`INSERT INTO inbox (id, title, status) VALUES ('i1','标题','pending')`); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(memRoot, "daily", "2026-11-27.md")
	if err := files.WriteMarkdown(path, "- 记录\n", "control"); err != nil {
		t.Fatal(err)
	}
	if err := files.DeleteFile(path); err != nil {
		t.Fatalf("delete own file: %v", err)
	}
}
