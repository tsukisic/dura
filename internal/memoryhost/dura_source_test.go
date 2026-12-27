package memoryhost

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/memory"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

type duraTestProvider struct {
	reply func(agent.Request) agent.Reply
}

func (p duraTestProvider) Stream(_ context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	rep := p.reply(req)
	for _, b := range rep.Content {
		if emit != nil && b.Type == "text" {
			if err := emit(b); err != nil {
				return agent.Reply{}, err
			}
		}
	}
	return rep, nil
}

func openTestDuraSession(t *testing.T, dbPath, cwd string, replyFn func(agent.Request) agent.Reply) *durablesession.Session {
	t.Helper()
	ctx := context.Background()
	s, err := durablesession.Open(ctx, dbPath, sdk.Config{
		Provider: duraTestProvider{reply: replyFn},
		Model:    "mock-dura",
		CWD:      cwd,
	})
	if err != nil {
		t.Fatalf("open durable session %s: %v", dbPath, err)
	}
	return s
}

type duraTestEnv struct {
	engine *memory.Engine
	db     *sql.DB
}

func newDuraTestEnv(t *testing.T) *duraTestEnv {
	t.Helper()
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "memory")
	engine, err := memory.Open(memory.Config{DataDir: dataDir, MemoryDir: memDir})
	if err != nil {
		t.Fatalf("open memory engine: %v", err)
	}
	dbPath := memory.DefaultDBPath(dataDir)
	db, err := sql.Open("sqlite", dbPath+"?_pragma=busy_timeout(5000)")
	if err != nil {
		_ = engine.Close()
		t.Fatalf("open memory db: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
		_ = engine.Close()
	})
	return &duraTestEnv{engine: engine, db: db}
}

func countDuraEvents(t *testing.T, db *sql.DB, sessionID string) (int, []string, []string) {
	t.Helper()
	rows, err := db.Query(`SELECT id, COALESCE(branch, ''), COALESCE(body, '') FROM events WHERE source = 'session:dura' AND session_id = ? ORDER BY rowid ASC`, sessionID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids, bodies []string
	for rows.Next() {
		var id, branch, body string
		if err := rows.Scan(&id, &branch, &body); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
		bodies = append(bodies, branch+"|"+body)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return len(ids), ids, bodies
}

type duraWatermarkRow struct {
	CursorOffset int64
	Prefix       string
	Status       string
	RetryCount   int
	LastError    string
}

func loadDuraWatermark(t *testing.T, db *sql.DB, key string) (duraWatermarkRow, bool) {
	t.Helper()
	var row duraWatermarkRow
	err := db.QueryRow(`SELECT COALESCE(cursor_offset, 0), COALESCE(prefix_fingerprint, ''),
		COALESCE(status, ''), COALESCE(retry_count, 0), COALESCE(last_error, '')
		FROM watermarks WHERE job_id = 'session_scan' AND key = ?`, key).
		Scan(&row.CursorOffset, &row.Prefix, &row.Status, &row.RetryCount, &row.LastError)
	if errors.Is(err, sql.ErrNoRows) {
		return row, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return row, true
}

func TestDuraSessionReader_ActiveOwnerLockAndWALOnlyGrowth(t *testing.T) {
	t.Parallel()
	env := newDuraTestEnv(t)
	ctx := context.Background()

	sessionsRoot := t.TempDir()
	workDir := filepath.Join(t.TempDir(), "repo-dura-wal")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(sessionsRoot, "live-session.sqlite")

	turnNum := 0
	s := openTestDuraSession(t, dbPath, workDir, func(req agent.Request) agent.Reply {
		turnNum++
		return agent.Reply{
			StopReason: "stop",
			Content:    []agent.Block{{Type: "text", Text: fmt.Sprintf("DURA_ASSISTANT_TURN_%d", turnNum)}},
		}
	})
	defer s.Close()

	// Case 1: Active writer holds dura-owner.lock while scanning (no lock conflict).
	if err := s.Prompt(ctx, "DURA_USER_TURN_1"); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	if _, err := os.Stat(dbPath + ".dura-owner.lock"); err != nil {
		t.Fatalf("expected active writer to hold dura-owner.lock: %v", err)
	}

	roots := &memory.SessionSourceRoots{Dura: []string{sessionsRoot}}
	report1, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("scan 1 while writer holds owner lock: %v", err)
	}
	if report1.Scanned != 1 || report1.Retryable != 0 || report1.Events < 2 {
		t.Fatalf("unexpected scan 1 report: %+v", report1)
	}
	sid := report1.Sessions[0].SessionID
	n1, ids1, bodies1 := countDuraEvents(t, env.db, sid)
	if n1 < 2 || !strings.Contains(strings.Join(bodies1, "\n"), "DURA_USER_TURN_1") || !strings.Contains(strings.Join(bodies1, "\n"), "DURA_ASSISTANT_TURN_1") {
		t.Fatalf("scan 1 missing turn 1 events: count=%d bodies=%v", n1, bodies1)
	}

	// Case 2: WAL-only growth (uncheckpointed -wal writes) captured completely
	// even if main .sqlite size/mtime do NOT change!
	mainStatBefore, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "DURA_USER_TURN_2_WAL_ONLY"); err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	// Reset main .sqlite mtime back to before turn 2 to prove the reader NEVER relies on mtime/size.
	_ = os.Chtimes(dbPath, mainStatBefore.ModTime(), mainStatBefore.ModTime())
	walStat, err := os.Stat(dbPath + "-wal")
	if err != nil || walStat.Size() == 0 {
		t.Fatalf("expected non-empty uncheckpointed -wal file, err=%v stat=%v", err, walStat)
	}

	report2, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         time.Now().Add(2 * time.Hour),
	})
	if err != nil {
		t.Fatalf("scan 2 on WAL-only growth: %v", err)
	}
	if report2.Scanned != 1 || report2.Events < 2 {
		t.Fatalf("expected scan 2 to capture WAL-only writes, got %+v", report2)
	}
	n2, ids2, bodies2 := countDuraEvents(t, env.db, sid)
	if n2 != n1+report2.Events {
		t.Fatalf("expected %d total events after turn 2, got %d", n1+report2.Events, n2)
	}
	if !strings.Contains(strings.Join(bodies2, "\n"), "DURA_USER_TURN_2_WAL_ONLY") ||
		!strings.Contains(strings.Join(bodies2, "\n"), "DURA_ASSISTANT_TURN_2") {
		t.Fatalf("scan 2 missing WAL-only turn 2 content: %v", bodies2)
	}
	// Verify earlier event IDs remained identical.
	for i, id := range ids1 {
		if ids2[i] != id {
			t.Fatalf("event id %d drifted: %q vs %q", i, id, ids2[i])
		}
	}

	// Case 3: Close, reopen & rescan idempotency (zero duplicate events).
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	report3, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         time.Now().Add(3 * time.Hour),
	})
	if err != nil {
		t.Fatalf("scan 3 after close: %v", err)
	}
	if report3.SkippedUnchanged != 1 || report3.Events != 0 {
		t.Fatalf("expected unchanged skip with 0 new events, got %+v", report3)
	}
	// Even with Force=true (re-reading from scratch), deterministic (session_id, entry_id)
	// guarantees zero duplicate events.
	report4, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Force:       true,
		Now:         time.Now().Add(4 * time.Hour),
	})
	if err != nil {
		t.Fatalf("scan 4 forced rescan: %v", err)
	}
	if report4.Events != 0 {
		t.Fatalf("forced rescan must be strictly idempotent (0 new events), got %+v", report4)
	}
	nFinal, _, _ := countDuraEvents(t, env.db, sid)
	if nFinal != n2 {
		t.Fatalf("event count changed after reopen/rescan: got %d want %d", nFinal, n2)
	}
}

func TestDuraSessionReader_BranchedConversationAttribution(t *testing.T) {
	t.Parallel()
	env := newDuraTestEnv(t)
	ctx := context.Background()

	sessionsRoot := t.TempDir()
	workDir := filepath.Join(t.TempDir(), "repo-branch")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(sessionsRoot, "branched.sqlite")

	call := 0
	s := openTestDuraSession(t, dbPath, workDir, func(req agent.Request) agent.Reply {
		call++
		return agent.Reply{
			StopReason: "stop",
			Content:    []agent.Block{{Type: "text", Text: fmt.Sprintf("BRANCH_REPLY_%d", call)}},
		}
	})
	defer s.Close()

	// Root turn (shared ancestor).
	if err := s.Prompt(ctx, "SHARED_ROOT_PROMPT"); err != nil {
		t.Fatal(err)
	}
	entriesAfterRoot := s.Entries()
	rootTipID := entriesAfterRoot[len(entriesAfterRoot)-1].ID

	// Branch A (will be abandoned before scanning).
	if err := s.Prompt(ctx, "ABANDONED_BRANCH_A_PROMPT"); err != nil {
		t.Fatal(err)
	}

	// Fork back to rootTipID to start Branch B.
	if _, err := s.NavigateTree(ctx, rootTipID, transcript.TreeOptions{}); err != nil {
		t.Fatalf("NavigateTree to %s failed: %v", rootTipID, err)
	}
	if err := s.Prompt(ctx, "ACTIVE_BRANCH_B_PROMPT"); err != nil {
		t.Fatal(err)
	}

	snap, err := durablesession.ReadTranscriptSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatalf("ReadTranscriptSnapshot: %v", err)
	}
	if snap.ActiveBranchID == "" {
		t.Fatalf("expected non-empty ActiveBranchID on branched session, got %+v", snap)
	}

	roots := &memory.SessionSourceRoots{Dura: []string{sessionsRoot}}
	report, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("ScanSessions: %v", err)
	}
	if report.Scanned != 1 || report.Events == 0 {
		t.Fatalf("unexpected report: %+v", report)
	}

	sid := report.Sessions[0].SessionID
	_, _, bodies := countDuraEvents(t, env.db, sid)
	joined := strings.Join(bodies, "\n")
	if !strings.Contains(joined, "SHARED_ROOT_PROMPT") {
		t.Fatalf("missing shared root message: %s", joined)
	}
	if !strings.Contains(joined, "ACTIVE_BRANCH_B_PROMPT") {
		t.Fatalf("missing active branch B message: %s", joined)
	}
	if strings.Contains(joined, "ABANDONED_BRANCH_A_PROMPT") {
		t.Fatalf("abandoned branch A message leaked into active branch projection: %s", joined)
	}
	// Verify every recorded event carries snap.ActiveBranchID in the branch column.
	for _, b := range bodies {
		if !strings.HasPrefix(b, snap.ActiveBranchID+"|") {
			t.Fatalf("expected event branch=%q, got %q", snap.ActiveBranchID, b)
		}
	}
}

func TestDuraSessionReader_V0SkippedV8ScannedLegacyRejected(t *testing.T) {
	t.Parallel()
	env := newDuraTestEnv(t)
	ctx := context.Background()

	sessionsRoot := t.TempDir()
	workDir := filepath.Join(t.TempDir(), "repo-legacy")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. A real v8 session with one turn.
	v8Path := filepath.Join(sessionsRoot, "v8.sqlite")
	s := openTestDuraSession(t, v8Path, workDir, func(agent.Request) agent.Reply {
		return agent.Reply{
			StopReason: "stop",
			Content:    []agent.Block{{Type: "text", Text: "v8 assistant answer"}},
		}
	})
	if err := s.Prompt(ctx, "v8 user question"); err != nil {
		t.Fatalf("v8 prompt: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Brand-new empty SQLite file with PRAGMA user_version == 0.
	emptyPath := filepath.Join(sessionsRoot, "brand-new-empty.sqlite")
	emptyDB, err := sql.Open("sqlite", emptyPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := emptyDB.Exec(`CREATE TABLE dummy (x INT)`); err != nil {
		t.Fatal(err)
	}
	if err := emptyDB.Close(); err != nil {
		t.Fatal(err)
	}

	// 3. A legacy v1 artifact that must be rejected, not silently scanned.
	legacyPath := filepath.Join(sessionsRoot, "legacy-v1.sqlite")
	legacyDB, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacyDB.Exec(`
		CREATE TABLE documents (
			key TEXT NOT NULL,
			revision INTEGER NOT NULL,
			version INTEGER NOT NULL,
			value BLOB NOT NULL,
			PRIMARY KEY (key, revision)
		);
		PRAGMA user_version = 1;
	`); err != nil {
		t.Fatal(err)
	}
	if err := legacyDB.Close(); err != nil {
		t.Fatal(err)
	}

	snap0, err := durablesession.ReadTranscriptSnapshot(ctx, emptyPath)
	if err != nil || !snap0.Uninitialized || snap0.SchemaVersion != 0 {
		t.Fatalf("expected Uninitialized=true nil err for user_version=0, got snap=%+v err=%v", snap0, err)
	}
	snapCurrent, err := durablesession.ReadTranscriptSnapshot(ctx, v8Path)
	if err != nil || snapCurrent.Uninitialized || snapCurrent.SchemaVersion <= 0 || len(snapCurrent.Entries) == 0 {
		t.Fatalf("unexpected initialized snapshot: snap=%+v err=%v", snapCurrent, err)
	}
	if _, err := durablesession.ReadTranscriptSnapshot(ctx, legacyPath); err == nil {
		t.Fatal("expected legacy v1 snapshot to be rejected")
	}
	src := newDuraSessionSource()
	if _, err := src.ReadMeta(ctx, legacyPath); !errors.Is(err, memory.ErrUnsupportedSessionSchema) {
		t.Fatalf("ReadMeta legacy error = %v, want ErrUnsupportedSessionSchema", err)
	}
	if _, err := src.ReadSnapshot(ctx, legacyPath); !errors.Is(err, memory.ErrUnsupportedSessionSchema) {
		t.Fatalf("ReadSnapshot legacy error = %v, want ErrUnsupportedSessionSchema", err)
	}

	roots := &memory.SessionSourceRoots{Dura: []string{sessionsRoot}}
	report, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("ScanSessions: %v", err)
	}
	if report.Scanned != 1 || report.SkippedUnchanged != 1 {
		t.Fatalf("expected 1 scanned (v8) and 1 skipped (v0), got %+v", report)
	}
	if report.Retryable+report.GaveUp != 1 {
		t.Fatalf("expected the legacy artifact to record exactly one failure, got %+v", report)
	}
	// The v0 DB must NOT advance or save a watermark.
	if wm, ok := loadDuraWatermark(t, env.db, "dura/brand-new-empty"); ok {
		t.Fatalf("user_version==0 DB must not save a watermark: wm=%+v", wm)
	}
	sid := snapCurrent.SessionID
	n, _, bodies := countDuraEvents(t, env.db, sid)
	if n == 0 || !strings.Contains(strings.Join(bodies, "\n"), "v8 user question") {
		t.Fatalf("missing v8 events: n=%d bodies=%v", n, bodies)
	}
}

// TestDuraSessionReader_ChildConversationDoesNotMoveRootWatermark proves that
// writes into a non-root conversation never advance the root watermark, so the
// memory scanner does not rescan the session.
func TestDuraSessionReader_ChildConversationDoesNotMoveRootWatermark(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sessionsRoot := t.TempDir()
	workDir := filepath.Join(t.TempDir(), "repo-child")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(sessionsRoot, "child.sqlite")

	s := openTestDuraSession(t, dbPath, workDir, func(agent.Request) agent.Reply {
		return agent.Reply{
			StopReason: "stop",
			Content:    []agent.Block{{Type: "text", Text: "root assistant answer"}},
		}
	})
	if err := s.Prompt(ctx, "root user question"); err != nil {
		t.Fatalf("root prompt: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	before, err := durablesession.ReadTranscriptSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}

	// Write a child conversation's entries and documents directly.
	rt, err := durable.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Transaction(ctx, func(tx *durable.Tx) error {
		if err := tx.EnsureConversation(durable.Conversation{ID: "child-1", ParentID: durable.RootConversationID, Kind: "child"}); err != nil {
			return err
		}
		for _, id := range []string{"c1", "c2", "c3"} {
			if _, err := tx.AppendEntry("child-1", durable.EntryRecord{
				ID: id, Type: "message", Data: []byte(`{"child":true}`),
			}); err != nil {
				return err
			}
		}
		return tx.PutConversationDocument("child-1", durable.DocumentDefinition{Key: "dura.child.state", Version: 1}, map[string]int{"n": 3})
	}); err != nil {
		t.Fatal(err)
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}

	after, err := durablesession.ReadTranscriptSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if after.WatermarkSeq != before.WatermarkSeq {
		t.Fatalf("child conversation moved the root watermark: %d -> %d", before.WatermarkSeq, after.WatermarkSeq)
	}
	if len(after.Entries) != len(before.Entries) || after.HeadEntryID != before.HeadEntryID {
		t.Fatalf("child conversation changed the root transcript: before=%+v after=%+v", before, after)
	}
}

func TestDuraSessionScanExcludesPromptContext(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	env := newDuraTestEnv(t)

	sessionsRoot := t.TempDir()
	workDir := filepath.Join(t.TempDir(), "repo-cache-b")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(sessionsRoot, "prompt-ctx.sqlite")

	var sawPromptCtx bool
	prov := duraTestProvider{reply: func(req agent.Request) agent.Reply {
		for _, m := range req.Messages {
			for _, blk := range m.Content {
				if strings.Contains(blk.Text, "<prompt_context>") && strings.Contains(blk.Text, "EPHEMERAL_RECALL_SECRET") {
					sawPromptCtx = true
				}
			}
		}
		return agent.Reply{
			StopReason: "stop",
			Content:    []agent.Block{{Type: "text", Text: "clean assistant answer"}},
		}
	}}

	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		CWD:      workDir,
		Provider: prov,
		Model:    "fixture",
		System:   "SYS",
	}, durablesession.Options{
		Hooks: durablesession.HookFuncs{
			OnBeforePrompt: func(_ context.Context, _ durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
				return durablesession.BeforePromptResult{AdditionalContext: "EPHEMERAL_RECALL_SECRET"}, nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetTranscriptMetadata(ctx, transcript.TranscriptMetadata{ID: "sess-no-echo", CWD: workDir}); err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "real user question"); err != nil {
		t.Fatal(err)
	}
	sid := s.SessionID()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if !sawPromptCtx {
		t.Fatal("model request did not receive injected <prompt_context>")
	}

	roots := &memory.SessionSourceRoots{Dura: []string{sessionsRoot}}
	report, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("ScanSessions: %v", err)
	}
	if report.Scanned != 1 || report.Retryable != 0 || report.GaveUp != 0 {
		t.Fatalf("unexpected scan report: %+v", report)
	}
	n, _, bodies := countDuraEvents(t, env.db, sid)
	joined := strings.Join(bodies, "\n")
	if n != 2 || !strings.Contains(joined, "real user question") || !strings.Contains(joined, "clean assistant answer") {
		t.Fatalf("unexpected scanned events: n=%d bodies=%v", n, bodies)
	}
	if strings.Contains(joined, "<prompt_context>") || strings.Contains(joined, "EPHEMERAL_RECALL_SECRET") {
		t.Fatalf("memory scanner ingested ephemeral <prompt_context>: %s", joined)
	}
}

func TestDuraSessionScanGivesUpImmediatelyOnUnsupportedSchema(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	env := newDuraTestEnv(t)

	sessionsRoot := t.TempDir()
	dbPath := filepath.Join(sessionsRoot, "legacy-v7.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := db.ExecContext(ctx, `PRAGMA user_version = 7; CREATE TABLE dummy (id INT);`); err != nil {
		_ = db.Close()
		t.Fatalf("init legacy v7 sqlite: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close sqlite: %v", err)
	}

	roots := &memory.SessionSourceRoots{Dura: []string{sessionsRoot}}
	report1, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         time.Now(),
	})
	if err != nil {
		t.Fatalf("first ScanSessions: %v", err)
	}
	if report1.GaveUp != 1 || report1.Retryable != 0 || report1.Scanned != 0 {
		t.Fatalf("expected immediate gave_up on v7 schema, got %+v", report1)
	}

	wm1, found := loadDuraWatermark(t, env.db, "dura/legacy-v7")
	if !found {
		t.Fatal("expected watermark row")
	}
	if wm1.Status != "gave_up" || wm1.RetryCount != 1 {
		t.Fatalf("unexpected watermark after first scan: %+v", wm1)
	}

	report2, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("second ScanSessions: %v", err)
	}
	if report2.GaveUp != 1 || report2.Retryable != 0 {
		t.Fatalf("expected second scan to stay gave_up, got %+v", report2)
	}
	wm2, found := loadDuraWatermark(t, env.db, "dura/legacy-v7")
	if !found {
		t.Fatal("expected watermark row on second scan")
	}
	if wm2.Status != "gave_up" || wm2.RetryCount != 1 {
		t.Fatalf("expected gave_up without incrementing retry_count, got %+v", wm2)
	}
}

func TestDuraSessionSource_DelegatedSessionSkipped(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	env := newDuraTestEnv(t)
	sessionsRoot := t.TempDir()
	workDir := filepath.Join(t.TempDir(), "repo-delegated")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(sessionsRoot, "delegated.sqlite")
	s := openTestDuraSession(t, dbPath, workDir, func(agent.Request) agent.Reply {
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "subagent reply"}}}
	})
	const delegatedPrompt = `[T3 Code: the agent in T3 thread "thread-1" sent this message, not the user.] Act as the subagent.`
	if err := s.SetTranscriptMetadata(ctx, transcript.TranscriptMetadata{ID: "sess-delegated", CWD: workDir}); err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, delegatedPrompt); err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "second subagent prompt"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	sidSnap, err := durablesession.ReadTranscriptSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	sid := sidSnap.SessionID
	roots := &memory.SessionSourceRoots{Dura: []string{sessionsRoot}}
	rep1, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if rep1.SkippedDelegated != 1 || rep1.Scanned != 0 || rep1.Events != 0 {
		t.Fatalf("delegated scan report = %+v", rep1)
	}
	wm1, found := loadDuraWatermark(t, env.db, "dura/"+sid)
	if !found || wm1.Status != "skipped_delegated" {
		t.Fatalf("delegated watermark = %+v found=%v", wm1, found)
	}
	if n, _, _ := countDuraEvents(t, env.db, sid); n != 0 {
		t.Fatalf("delegated session wrote %d events", n)
	}
	// A later mutation stays delegated and advances the tracked cursor.
	s2 := openTestDuraSession(t, dbPath, workDir, func(agent.Request) agent.Reply {
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "subagent reply 2"}}}
	})
	if err := s2.Prompt(ctx, "third subagent prompt"); err != nil {
		t.Fatal(err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	rep2, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: time.Now().Add(2 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if rep2.SkippedDelegated != 1 || rep2.Events != 0 {
		t.Fatalf("delegated rescan report = %+v", rep2)
	}
	wm2, found := loadDuraWatermark(t, env.db, "dura/"+sid)
	if !found || wm2.Status != "skipped_delegated" || wm2.CursorOffset <= wm1.CursorOffset {
		t.Fatalf("delegated rescan watermark = %+v (prev=%+v) found=%v", wm2, wm1, found)
	}
}

func TestDuraSessionSource_PrunesAcknowledgedRouteEvents(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	env := newDuraTestEnv(t)
	sessionsRoot := t.TempDir()
	workDir := filepath.Join(t.TempDir(), "repo-route")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(sessionsRoot, "route.sqlite")
	s, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: duraTestProvider{reply: func(agent.Request) agent.Reply {
			return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "route reply"}}}
		}},
		Model: "mock-dura",
		CWD:   workDir,
	}, durablesession.Options{Hooks: durablesession.HookFuncs{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "route cleanup prompt"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	snap, err := durablesession.ReadTranscriptSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	routeSessionID := snap.SessionID
	var routed []string
	if err := durable.ReadConversationSnapshot(ctx, dbPath, durable.RootConversationID, func(view durable.ConversationSnapshot) error {
		for _, sub := range view.Submissions {
			if sub.Routed {
				routed = append(routed, sub.UserEntryID)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(routed) == 0 {
		t.Fatal("expected at least one routed user entry")
	}
	if _, err := env.db.ExecContext(ctx, `INSERT INTO route_state
		(session_id, scope, injected_json, last_prompt_hash, degraded_noticed, updated_at)
		VALUES (?, 'global', '[]', '', 0, '2026-12-10T00:00:00Z')`, routeSessionID); err != nil {
		t.Fatal(err)
	}
	for _, eventID := range append(append([]string{}, routed...), "unrelated-event") {
		if _, err := env.db.ExecContext(ctx, `INSERT INTO route_events
			(session_id, scope, event_id, result_json) VALUES (?, 'global', ?, '{}')`, routeSessionID, eventID); err != nil {
			t.Fatal(err)
		}
	}
	roots := &memory.SessionSourceRoots{Dura: []string{sessionsRoot}}
	rep, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Scanned != 1 || rep.Events == 0 {
		t.Fatalf("route cleanup scan report = %+v", rep)
	}
	rows, err := env.db.QueryContext(ctx, `SELECT event_id FROM route_events WHERE session_id = ? ORDER BY event_id`, routeSessionID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var remaining []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		remaining = append(remaining, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 1 || remaining[0] != "unrelated-event" {
		t.Fatalf("route_events after scan = %v, want [unrelated-event]", remaining)
	}
}

func TestDuraSessionSource_BaselineSkipsHistoryThenScansNewTurns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	env := newDuraTestEnv(t)
	sessionsRoot := t.TempDir()
	workDir := filepath.Join(t.TempDir(), "repo-baseline")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(sessionsRoot, "baseline.sqlite")
	s := openTestDuraSession(t, dbPath, workDir, func(agent.Request) agent.Reply {
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "old reply"}}}
	})
	if err := s.SetTranscriptMetadata(ctx, transcript.TranscriptMetadata{ID: "sess-baseline", CWD: workDir}); err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "old prompt"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	snap, err := durablesession.ReadTranscriptSnapshot(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	baselineSessionID := snap.SessionID
	roots := &memory.SessionSourceRoots{Dura: []string{sessionsRoot}}
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	rep1, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots: roots, QuietPeriod: 0, BaselineOnFirstRun: true, Now: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep1.SkippedBaseline != 1 || rep1.Scanned != 0 || rep1.Events != 0 {
		t.Fatalf("baseline report = %+v", rep1)
	}
	wm1, found := loadDuraWatermark(t, env.db, "dura/"+baselineSessionID)
	if !found || wm1.Status != "ok" || wm1.CursorOffset == 0 {
		t.Fatalf("baseline watermark = %+v found=%v", wm1, found)
	}
	if n, _, _ := countDuraEvents(t, env.db, baselineSessionID); n != 0 {
		t.Fatalf("baseline created %d events", n)
	}
	rep2, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots: roots, QuietPeriod: 0, BaselineOnFirstRun: true, Now: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep2.SkippedUnchanged != 1 || rep2.Events != 0 {
		t.Fatalf("post-baseline scan = %+v", rep2)
	}
	// New turns after baseline are ingested incrementally.
	s2 := openTestDuraSession(t, dbPath, workDir, func(agent.Request) agent.Reply {
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "new reply"}}}
	})
	if err := s2.Prompt(ctx, "new prompt"); err != nil {
		t.Fatal(err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	rep3, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots: roots, QuietPeriod: 0, BaselineOnFirstRun: true, Now: now.Add(2 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep3.Scanned != 1 || rep3.Events < 2 {
		t.Fatalf("incremental post-baseline scan = %+v", rep3)
	}
	n, _, bodies := countDuraEvents(t, env.db, baselineSessionID)
	joined := strings.Join(bodies, "\n")
	if n < 2 || !strings.Contains(joined, "new prompt") || !strings.Contains(joined, "new reply") {
		t.Fatalf("post-baseline events n=%d bodies=%v", n, bodies)
	}
	if strings.Contains(joined, "old prompt") || strings.Contains(joined, "old reply") {
		t.Fatalf("baseline replayed historical turns: %s", joined)
	}
}

type afterMetaDuraSource struct {
	memory.DuraSessionSource
	afterMeta func()
	once      sync.Once
}

func (s *afterMetaDuraSource) ReadMeta(ctx context.Context, path string) (memory.DuraTranscriptMeta, error) {
	meta, err := s.DuraSessionSource.ReadMeta(ctx, path)
	s.once.Do(s.afterMeta)
	return meta, err
}

func TestDuraSessionReaderRecomputesPersistentSessionIDAfterSnapshot(t *testing.T) {
	// Non-parallel: temporarily wraps the registered source to inject the
	// metadata update between ReadMeta and ReadSnapshot.
	env := newDuraTestEnv(t)
	ctx := context.Background()
	sessionsRoot := t.TempDir()
	workDir := t.TempDir()
	dbPath := filepath.Join(sessionsRoot, "between-reads.sqlite")
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	entries := []transcript.Entry{
		{ID: "u1", Type: transcript.EntryMessage, Time: now, Message: &agent.Message{
			Role: "user", Content: []agent.Block{{Type: "text", Text: "BETWEEN_READS_SESSION"}},
		}},
		{ID: "a1", ParentID: "u1", Type: transcript.EntryMessage, Time: now.Add(time.Second), Message: &agent.Message{
			Role: "assistant", Content: []agent.Block{{Type: "text", Text: "persistent id reply"}},
		}},
	}
	if err := durablesession.SeedTranscript(ctx, dbPath, sdk.Config{
		Provider: duraTestProvider{reply: func(agent.Request) agent.Reply { return agent.Reply{} }},
		Model:    "mock-dura", CWD: workDir,
	}, entries); err != nil {
		t.Fatalf("SeedTranscript: %v", err)
	}
	fallbackID := filepath.Base(strings.TrimSuffix(dbPath, ".sqlite"))
	const persistentID = "persistent-session-id"
	var hookErr error
	hookRan := false
	base := newDuraSessionSource()
	wrapped := &afterMetaDuraSource{
		DuraSessionSource: base,
		afterMeta: func() {
			if hookRan {
				return
			}
			hookRan = true
			session, err := durablesession.Open(ctx, dbPath, sdk.Config{
				Provider: duraTestProvider{reply: func(agent.Request) agent.Reply {
					return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "ok"}}}
				}},
				Model: "mock-dura", CWD: workDir,
			})
			if err != nil {
				hookErr = err
				return
			}
			hookErr = session.SetTranscriptMetadata(ctx, transcript.TranscriptMetadata{ID: persistentID, CWD: workDir})
			if closeErr := session.Close(); hookErr == nil {
				hookErr = closeErr
			}
		},
	}
	memory.RegisterDuraSessionSource(wrapped)
	defer memory.RegisterDuraSessionSource(base)

	roots := &memory.SessionSourceRoots{Dura: []string{sessionsRoot}}
	report, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots: roots, QuietPeriod: 0, Now: now.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("first ScanSessions: %v", err)
	}
	if hookErr != nil || !hookRan {
		t.Fatalf("hook ran=%v err=%v", hookRan, hookErr)
	}
	if report.Scanned != 1 || len(report.Sessions) != 1 || report.Sessions[0].SessionID != persistentID {
		t.Fatalf("first scan = %+v, want session id %q", report, persistentID)
	}
	n, _, bodies := countDuraEvents(t, env.db, persistentID)
	if n < 2 || !strings.Contains(strings.Join(bodies, "\n"), "BETWEEN_READS_SESSION") {
		t.Fatalf("events under persistent id = %v", bodies)
	}
	if fallbackN, _, _ := countDuraEvents(t, env.db, fallbackID); fallbackN != 0 {
		t.Fatalf("events mistakenly archived under fallback id %q: %d", fallbackID, fallbackN)
	}
	wm, found := loadDuraWatermark(t, env.db, "dura/"+persistentID)
	if !found || wm.Status != "ok" {
		t.Fatalf("persistent watermark = %+v found=%v", wm, found)
	}
	if _, found := loadDuraWatermark(t, env.db, "dura/"+fallbackID); found {
		t.Fatal("fallback watermark unexpectedly present")
	}
	second, err := env.engine.ScanSessions(ctx, memory.SessionScanOptions{
		Roots: roots, QuietPeriod: 0, Now: now.Add(2 * time.Hour),
	})
	if err != nil {
		t.Fatalf("second ScanSessions: %v", err)
	}
	if second.SkippedUnchanged != 1 || second.Events != 0 || second.Scanned != 0 {
		t.Fatalf("second scan duplicated events: %+v", second)
	}
	if n2, _, _ := countDuraEvents(t, env.db, persistentID); n2 != n {
		t.Fatalf("event count changed across rescans: %d -> %d", n, n2)
	}
}
