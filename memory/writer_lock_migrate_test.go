package memory

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWriterLockContentionPreventsOfflineSplitBrain(t *testing.T) {
	shortRoot, err := os.MkdirTemp("/tmp", "dura-wlock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(shortRoot) })

	memRoot := filepath.Join(t.TempDir(), "memory")
	t.Setenv(dataDirEnv, shortRoot)
	t.Setenv(duraMemoryEnv, memRoot)

	// 1. Live daemon acquires memory-writer.lock BEFORE opening engine (durad.sock not bound yet).
	daemonLock, err := AcquireWriterLock(shortRoot)
	if err != nil {
		t.Fatalf("AcquireWriterLock: %v", err)
	}
	// Second non-blocking acquisition immediately fails with ErrWriterLocked.
	if _, err := AcquireWriterLock(shortRoot); !errors.Is(err, ErrWriterLocked) {
		t.Fatalf("expected ErrWriterLocked on concurrent lock attempt, got %v", err)
	}

	// 2. While daemonLock is held and durad.sock is unreachable, openMemoryAccess MUST NOT
	// concurrently direct-open memory.db — it must fail cleanly with ErrWriterLocked.
	if _, err := openMemoryAccess(); !errors.Is(err, ErrWriterLocked) {
		t.Fatalf("expected openMemoryAccess to refuse offline open while writer lock held, got %v", err)
	}

	// 3. When durad binds durad.sock while STILL holding memory-writer.lock,
	// openMemoryAccess forwards over durad.sock cleanly!
	eng, err := Open(Config{DataDir: shortRoot, MemoryDir: memRoot})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })

	sockPath := DefaultSocketPath(shortRoot)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen %s: %v", sockPath, err)
	}
	mux := http.NewServeMux()
	eng.RegisterHTTPHandlers(mux)
	srv := &http.Server{Handler: mux}
	go srv.Serve(ln)
	t.Cleanup(func() { _ = srv.Close() })

	access, err := openMemoryAccess()
	if err != nil {
		t.Fatalf("openMemoryAccess with live durad.sock: %v", err)
	}
	if access.socket != sockPath || access.engine != nil {
		access.close()
		t.Fatalf("expected socket-backed access, got %+v", access)
	}
	access.close()

	// 4. Stop socket and release daemonLock -> offline openMemoryAccess acquires the writer lock,
	// serves locally, and releases the lock on close().
	_ = srv.Close()
	_ = os.Remove(sockPath)
	if err := eng.Close(); err != nil {
		t.Fatal(err)
	}
	if err := daemonLock.Release(); err != nil {
		t.Fatal(err)
	}

	offlineAccess, err := openMemoryAccess()
	if err != nil {
		t.Fatalf("offline openMemoryAccess after daemon release: %v", err)
	}
	if offlineAccess.engine == nil || offlineAccess.lock == nil {
		offlineAccess.close()
		t.Fatalf("expected locked offline engine, got %+v", offlineAccess)
	}
	// While offlineAccess is open, no other writer can grab memory-writer.lock.
	if _, err := AcquireWriterLock(shortRoot); !errors.Is(err, ErrWriterLocked) {
		offlineAccess.close()
		t.Fatalf("expected ErrWriterLocked while offlineAccess is open, got %v", err)
	}
	offlineAccess.close()

	// After close(), writer lock is cleanly released.
	reacquired, err := AcquireWriterLock(shortRoot)
	if err != nil {
		t.Fatalf("expected lock to be released after offlineAccess.close(): %v", err)
	}
	_ = reacquired.Release()
}

func TestFileActivitySummaryReader(t *testing.T) {
	ctx := context.Background()

	// Empty or missing directory returns empty slice with nil error.
	if list, err := (FileActivitySummaryReader{Dir: ""}).ReadSummaries(ctx); err != nil || len(list) != 0 {
		t.Fatalf("empty dir: list=%v err=%v", list, err)
	}
	if list, err := (FileActivitySummaryReader{Dir: filepath.Join(t.TempDir(), "missing")}).ReadSummaries(ctx); err != nil || len(list) != 0 {
		t.Fatalf("missing dir: list=%v err=%v", list, err)
	}

	dir := t.TempDir()
	from := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	to := from.Add(30 * time.Minute)

	// Same window in both JSON and Markdown -> Markdown MUST win.
	mdSummary := Summary{
		Level: intervalLevel,
		From:  from,
		To:    to,
		Title: "Markdown Title Wins",
		Text:  "MD_BODY_PREFERRED",
		Sources: []Item{
			{ID: "com.mitchellh.ghostty", Name: "Ghostty"},
		},
	}
	if err := os.WriteFile(filepath.Join(dir, "a_window.json"), []byte(`{
		"level":"interval",
		"from":"2026-12-01T10:00:00Z",
		"to":"2026-12-01T10:30:00Z",
		"title":"JSON Title Loses",
		"text":"JSON_BODY_SHADOWED",
		"sources":[{"id":"com.mitchellh.ghostty","name":"Ghostty"}]
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b_window.md"), formatSummaryMarkdown(mdSummary), 0o600); err != nil {
		t.Fatal(err)
	}

	// System activity source must be filtered out.
	sysSummary := Summary{
		Level: intervalLevel,
		From:  to,
		To:    to.Add(30 * time.Minute),
		Title: "ScreenSaver",
		Text:  "SHOULD_BE_FILTERED",
		Sources: []Item{
			{ID: "com.apple.ScreenSaver.Engine", Name: "ScreenSaver"},
		},
	}
	if err := os.WriteFile(filepath.Join(dir, "c_system.md"), formatSummaryMarkdown(sysSummary), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := (FileActivitySummaryReader{Dir: dir}).ReadSummaries(ctx)
	if err != nil {
		t.Fatalf("ReadSummaries: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 filtered summary (MD over JSON), got %d: %+v", len(got), got)
	}
	if got[0].Text != "MD_BODY_PREFERRED" || got[0].Title != "Markdown Title Wins" {
		t.Fatalf("expected Markdown summary to win, got %+v", got[0])
	}
}

func TestMigrateControlDB_WALActiveAndImportPrefsFirstBoot(t *testing.T) {
	ctx := t.Context()
	t.Setenv("HOME", t.TempDir())
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	memDir := filepath.Join(t.TempDir(), "memory")

	srcDBPath := filepath.Join(srcDir, "control.db")
	dstDBPath := filepath.Join(dstDir, "memory.db")

	// Seed a realistic legacy Control 2.0 DB in WAL mode with all 10 tables
	// (including retired watchers/inbox tables to confirm VACUUM INTO preserves them).
	srcStore, err := openStore(srcDBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer srcStore.close()

	legacyTablesSQL := `
CREATE TABLE IF NOT EXISTS watchers (
	id TEXT PRIMARY KEY,
	name TEXT NOT NULL DEFAULT '',
	condition TEXT NOT NULL,
	kind TEXT NOT NULL,
	scope TEXT NOT NULL DEFAULT '',
	once INTEGER NOT NULL DEFAULT 0,
	cooldown_sec INTEGER NOT NULL DEFAULT 0,
	enabled INTEGER NOT NULL DEFAULT 1,
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS inbox (
	id TEXT PRIMARY KEY,
	source TEXT NOT NULL,
	scope TEXT NOT NULL DEFAULT '',
	title TEXT NOT NULL,
	body TEXT NOT NULL,
	payload_json TEXT NOT NULL DEFAULT '{}',
	status TEXT NOT NULL DEFAULT 'pending',
	created_at TEXT NOT NULL,
	updated_at TEXT NOT NULL
);`
	if _, err := srcStore.db.ExecContext(ctx, legacyTablesSQL); err != nil {
		t.Fatalf("seed legacy tables DDL: %v", err)
	}

	// Disable autocheckpoint so newly inserted rows remain live in -wal during VACUUM INTO!
	if _, err := srcStore.db.ExecContext(ctx, `PRAGMA wal_autocheckpoint = 0`); err != nil {
		t.Fatal(err)
	}
	seedSQL := []string{
		`INSERT INTO events (id, source, kind, scope, body, ts, created_at) VALUES ('ev1', 'cli', 'fact', 'global', 'event-1', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`,
		`INSERT INTO revisions (id, memory_id, scope, kind, title, content, status, valid_from, created_at) VALUES ('r1', 'm1', 'global', 'fact', 'title1', 'content1', 'active', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`,
		`INSERT INTO anchors (id, revision_id, memory_id, scope, anchor_type, signature, files_json, weight, created_at) VALUES ('a1', 'r1', 'm1', 'global', 'error_symptom', 'wal_busy_sig', '["db.go"]', 1.5, '2026-12-01T00:00:00Z')`,
		`INSERT INTO anchors_fts (anchor_id, memory_id, scope, signature, files_json) VALUES ('a1', 'm1', 'global', 'wal_busy_sig', '["db.go"]')`,
		`INSERT INTO watermarks (job_id, key, cursor_ts, cursor_offset, status, updated_at) VALUES ('consolidate', 'explicit', '2026-12-01T00:00:00Z', 0, 'ok', '2026-12-01T00:00:00Z')`,
		`INSERT INTO watchers (id, name, condition, kind, scope, once, cooldown_sec, enabled, created_at, updated_at) VALUES ('w1', 'legacy', 'done', 'notify', 'global', 0, 60, 1, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`,
		`INSERT INTO inbox (id, source, scope, title, body, payload_json, status, created_at, updated_at) VALUES ('in1', 'control', 'global', 'legacy-inbox', 'body', '{}', 'pending', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`,
		`INSERT INTO file_ownership (path, sha256, created_by, created_at, updated_at) VALUES ('/tmp/x.md', 'abc', 'control', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')`,
		`INSERT INTO hook_windows (session_id, scope, tool_count, error_count, updated_at) VALUES ('sess1', 'global', 7, 1, '2026-12-01T00:00:00Z')`,
		`INSERT INTO hook_event_cache (session_id, event_kind, event_id, response_json, created_at) VALUES ('sess1', 'post-tool', 'ev1', '{}', '2026-12-01T00:00:00Z')`,
	}
	for _, stmt := range seedSQL {
		if _, err := srcStore.db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("seed %q: %v", stmt, err)
		}
	}
	// Confirm -wal is active and non-empty while srcStore stays open!
	if info, err := os.Stat(srcDBPath + "-wal"); err != nil || info.Size() == 0 {
		t.Fatalf("expected live non-empty WAL on source DB, err=%v info=%v", err, info)
	}

	// Write non-default Control preferences.json.
	prefsPath := filepath.Join(srcDir, "preferences.json")
	prefsJSON := `{
		"idleMinutes": 5,
		"agentModel": "custom/editor-model",
		"apiBaseURL": "http://127.0.0.1:4455/v1",
		"apiKey": "test-key-123",
		"consolidateHours": 3,
		"consolidateScanSessions": true,
		"watchCheckMinutes": 15
	}`
	if err := os.WriteFile(prefsPath, []byte(prefsJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	// Migrate while source DB is STILL open with uncheckpointed WAL!
	report, err := MigrateControlDB(ctx, MigrateOptions{
		FromDB:          srcDBPath,
		ToDB:            dstDBPath,
		ImportPrefsPath: prefsPath,
	})
	if err != nil {
		t.Fatalf("MigrateControlDB: %v", err)
	}
	if !report.IntegrityOK || !report.PrefsImported {
		t.Fatalf("unexpected migrate report: %+v", report)
	}
	for _, tbl := range memoryMigrationTables {
		if report.TableCounts[tbl] != 1 {
			t.Fatalf("table %s expected 1 row, got %d (report=%+v)", tbl, report.TableCounts[tbl], report.TableCounts)
		}
	}

	// Refuses overwrite if destination already exists without Force.
	if _, err := MigrateControlDB(ctx, MigrateOptions{FromDB: srcDBPath, ToDB: dstDBPath}); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("expected overwrite refusal without --force, got %v", err)
	}

	// Verify PRAGMA integrity_check on the installed destination DB.
	verifyDB, err := sql.Open("sqlite", dstDBPath)
	if err != nil {
		t.Fatal(err)
	}
	var integrity string
	if err := verifyDB.QueryRowContext(ctx, `PRAGMA integrity_check`).Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatalf("dest integrity_check=%q err=%v", integrity, err)
	}
	for _, legacyTbl := range []string{"watchers", "inbox"} {
		var legacyCount int
		if err := verifyDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+legacyTbl).Scan(&legacyCount); err != nil || legacyCount != 1 {
			t.Fatalf("expected legacy table %s preserved with 1 row, got count=%d err=%v", legacyTbl, legacyCount, err)
		}
	}
	_ = verifyDB.Close()

	// Verify first-boot OpenFromDataDir picks up imported non-default schedules & model!
	t.Setenv(duraMemoryEnv, memDir)
	eng, err := OpenFromDataDir(dstDir)
	if err != nil {
		t.Fatalf("OpenFromDataDir: %v", err)
	}
	defer eng.Close()

	snap := eng.StatusSnapshot()
	if snap.AgentModel != "custom/editor-model" ||
		snap.APIBaseURL != "http://127.0.0.1:4455/v1" ||
		snap.ConsolidateHours != 3 ||
		!snap.ConsolidateScanSessions ||
		snap.ActiveRevisions != 1 {
		t.Fatalf("first-boot StatusSnapshot mismatch after migration: %+v", snap)
	}
	if consolidateInterval(snap.ConsolidateHours) != 3*time.Hour {
		t.Fatalf("imported ConsolidateHours not honored: %v", consolidateInterval(snap.ConsolidateHours))
	}
	if client := eng.consolidateClient(); client.Model != "custom/editor-model" || client.BaseURL != "http://127.0.0.1:4455/v1" || client.APIKey != "test-key-123" {
		t.Fatalf("imported model/API config not used by consolidator client: %+v", client)
	}

	// Verify zero-disables-schedule semantics when preferences.json has 0 values + --force overwrite.
	zeroPrefsPath := filepath.Join(srcDir, "preferences-zero.json")
	if err := os.WriteFile(zeroPrefsPath, []byte(`{"consolidateHours":0,"consolidateScanSessions":false}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = eng.Close()
	if _, err := MigrateControlDB(ctx, MigrateOptions{
		FromDB:          srcDBPath,
		ToDB:            dstDBPath,
		ImportPrefsPath: zeroPrefsPath,
		Force:           true,
	}); err != nil {
		t.Fatalf("force migrate with zero schedules: %v", err)
	}
	engZero, err := OpenFromDataDir(dstDir)
	if err != nil {
		t.Fatal(err)
	}
	defer engZero.Close()
	zeroSnap := engZero.StatusSnapshot()
	if zeroSnap.ConsolidateHours != 0 || zeroSnap.ConsolidateScanSessions {
		t.Fatalf("zero schedule semantics broken: %+v", zeroSnap)
	}
	if consolidateInterval(zeroSnap.ConsolidateHours) != 0 {
		t.Fatalf("zero schedule must disable loops")
	}
}
