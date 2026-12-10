package memory

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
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

func seedLegacyDuraV1OrV2DB(t *testing.T, path string, version int, cwd string) {
	t.Helper()
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec(fmt.Sprintf(`
		CREATE TABLE documents (
			key TEXT NOT NULL,
			revision INTEGER NOT NULL,
			version INTEGER NOT NULL,
			value BLOB NOT NULL,
			PRIMARY KEY (key, revision)
		);
		PRAGMA user_version = %d;
	`, version))
	if err != nil {
		t.Fatal(err)
	}

	ts1 := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	ts2 := time.Date(2026, 11, 1, 10, 1, 0, 0, time.UTC)
	metaJSON, _ := json.Marshal(transcript.TranscriptMetadata{
		ID:        fmt.Sprintf("legacy-v%d-sess", version),
		CWD:       cwd,
		Timestamp: ts1,
	})
	entry1 := transcript.Entry{
		ID:      "e1",
		Type:    transcript.EntryMessage,
		Time:    ts1,
		Message: &agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: fmt.Sprintf("legacy v%d user question", version)}}},
	}
	entry2 := transcript.Entry{
		ID:       "e2",
		ParentID: "e1",
		Type:     transcript.EntryMessage,
		Time:     ts2,
		Message:  &agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: fmt.Sprintf("legacy v%d assistant answer", version)}}},
	}
	e1JSON, _ := json.Marshal(entry1)
	e2JSON, _ := json.Marshal(entry2)
	stateJSON, _ := json.Marshal(map[string]any{
		"sessionId": fmt.Sprintf("legacy-v%d-sess", version),
		"count":     2,
		"head":      "e2",
	})

	rows := []struct {
		key string
		rev int
		val []byte
	}{
		{"dura.conversation.metadata", 1, metaJSON},
		{"dura.conversation.message/1", 2, e1JSON},
		{"dura.conversation.message/2", 3, e2JSON},
		{"dura.conversation", 4, stateJSON},
	}
	for _, r := range rows {
		if _, err := db.Exec(`INSERT INTO documents (key, revision, version, value) VALUES (?, ?, 1, ?)`, r.key, r.rev, r.val); err != nil {
			t.Fatal(err)
		}
	}
}

func countDuraEvents(t *testing.T, store *Store, sessionID string) (int, []string, []string) {
	t.Helper()
	rows, err := store.db.Query(`SELECT id, COALESCE(branch, ''), COALESCE(body, '') FROM events WHERE source = 'session:dura' AND session_id = ? ORDER BY rowid ASC`, sessionID)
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

func TestDuraSessionReader_ActiveOwnerLockAndWALOnlyGrowth(t *testing.T) {
	engine, store, _ := sessionEngine(t)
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

	roots := &SessionSourceRoots{Dura: []string{sessionsRoot}}
	report1, err := engine.ScanSessions(ctx, SessionScanOptions{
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
	n1, ids1, bodies1 := countDuraEvents(t, store, sid)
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

	report2, err := engine.ScanSessions(ctx, SessionScanOptions{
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
	n2, ids2, bodies2 := countDuraEvents(t, store, sid)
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
	report3, err := engine.ScanSessions(ctx, SessionScanOptions{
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
	report4, err := engine.ScanSessions(ctx, SessionScanOptions{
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
	nFinal, _, _ := countDuraEvents(t, store, sid)
	if nFinal != n2 {
		t.Fatalf("event count changed after reopen/rescan: got %d want %d", nFinal, n2)
	}
}

func TestDuraSessionReader_BranchedConversationAttribution(t *testing.T) {
	engine, store, _ := sessionEngine(t)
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

	roots := &SessionSourceRoots{Dura: []string{sessionsRoot}}
	report, err := engine.ScanSessions(ctx, SessionScanOptions{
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
	_, _, bodies := countDuraEvents(t, store, sid)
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

func TestDuraSessionReader_LegacyV1V2AndUninitializedEmptyDB(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	ctx := context.Background()

	sessionsRoot := t.TempDir()
	workDir := filepath.Join(t.TempDir(), "repo-legacy")
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. Legacy v1 and v2 Dura DB fixtures (watermark from MAX(revision) FROM documents).
	v1Path := filepath.Join(sessionsRoot, "legacy-v1.sqlite")
	v2Path := filepath.Join(sessionsRoot, "legacy-v2.sqlite")
	seedLegacyDuraV1OrV2DB(t, v1Path, 1, workDir)
	seedLegacyDuraV1OrV2DB(t, v2Path, 2, workDir)

	// 2. Brand-new empty SQLite file with PRAGMA user_version == 0 (before schema init commits).
	emptyPath := filepath.Join(sessionsRoot, "brand-new-empty.sqlite")
	emptyDB, err := sql.Open("sqlite", emptyPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := emptyDB.Exec(`PRAGMA user_version = 0`); err != nil {
		t.Fatal(err)
	}
	if err := emptyDB.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify ReadTranscriptSnapshot directly for v0, v1, v2.
	snap0, err := durablesession.ReadTranscriptSnapshot(ctx, emptyPath)
	if err != nil || !snap0.Uninitialized || snap0.SchemaVersion != 0 {
		t.Fatalf("expected Uninitialized=true nil err for user_version=0, got snap=%+v err=%v", snap0, err)
	}
	snap1, err := durablesession.ReadTranscriptSnapshot(ctx, v1Path)
	if err != nil || snap1.SchemaVersion != 1 || snap1.WatermarkSeq != 4 || len(snap1.Entries) != 2 {
		t.Fatalf("unexpected v1 snapshot: snap=%+v err=%v", snap1, err)
	}
	snap2, err := durablesession.ReadTranscriptSnapshot(ctx, v2Path)
	if err != nil || snap2.SchemaVersion != 2 || snap2.WatermarkSeq != 4 || len(snap2.Entries) != 2 {
		t.Fatalf("unexpected v2 snapshot: snap=%+v err=%v", snap2, err)
	}

	// Scan all three via engine.ScanSessions.
	roots := &SessionSourceRoots{Dura: []string{sessionsRoot}}
	report, err := engine.ScanSessions(ctx, SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("ScanSessions: %v", err)
	}
	if report.Retryable != 0 || report.GaveUp != 0 {
		t.Fatalf("expected zero errors on v1/v2/v0 fixtures, got %+v", report)
	}
	if report.Scanned != 2 || report.SkippedUnchanged != 1 {
		t.Fatalf("expected 2 scanned (v1+v2) and 1 skipped (v0), got %+v", report)
	}
	// Verify v0 empty DB did NOT advance/save a watermark!
	if wm, ok, err := loadWatermark(store, sessionScanJob, "dura/brand-new-empty"); err != nil || ok {
		t.Fatalf("user_version==0 DB must not save a watermark: ok=%v wm=%+v err=%v", ok, wm, err)
	}
	// Verify v1 and v2 events were ingested with schema_version & watermark_seq recorded.
	for _, v := range []int{1, 2} {
		sid := fmt.Sprintf("legacy-v%d-sess", v)
		n, _, bodies := countDuraEvents(t, store, sid)
		if n != 2 || !strings.Contains(strings.Join(bodies, "\n"), fmt.Sprintf("legacy v%d user question", v)) {
			t.Fatalf("missing legacy v%d events: n=%d bodies=%v", v, n, bodies)
		}
		wm, ok, err := loadWatermark(store, sessionScanJob, "dura/"+sid)
		if err != nil || !ok || wm.CursorOffset != 4 {
			t.Fatalf("expected v%d watermark_seq=4, got ok=%v wm=%+v err=%v", v, ok, wm, err)
		}
		st, ok := decodeDuraWatermark(wm.PrefixFingerprint)
		if !ok || st.SchemaVersion != v || st.WatermarkSeq != 4 || st.LastEntryID != "e2" {
			t.Fatalf("unexpected v%d structured watermark: ok=%v st=%+v", v, ok, st)
		}
	}

	// Also test BaselineOnFirstRun uses ReadTranscriptSnapshot (skips v0 without saving watermark, baselines v1/v2).
	engineBase, storeBase, _ := sessionEngine(t)
	baseReport, err := engineBase.ScanSessions(ctx, SessionScanOptions{
		Roots:              roots,
		BaselineOnFirstRun: true,
		Now:                time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("baseline scan: %v", err)
	}
	if baseReport.SkippedBaseline != 2 {
		t.Fatalf("expected 2 baselined (v1+v2) and v0 skipped cleanly, got %+v", baseReport)
	}
	if wm, ok, err := loadWatermark(storeBase, sessionScanJob, "dura/brand-new-empty"); err != nil || ok {
		t.Fatalf("baseline must not save watermark for user_version==0 DB: ok=%v wm=%+v err=%v", ok, wm, err)
	}
}

func TestDuraSessionScanExcludesPromptContext(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	engine, store, _ := sessionEngine(t)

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

	roots := &SessionSourceRoots{Dura: []string{sessionsRoot}}
	report, err := engine.ScanSessions(ctx, SessionScanOptions{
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
	n, _, bodies := countDuraEvents(t, store, sid)
	joined := strings.Join(bodies, "\n")
	if n != 2 || !strings.Contains(joined, "real user question") || !strings.Contains(joined, "clean assistant answer") {
		t.Fatalf("unexpected scanned events: n=%d bodies=%v", n, bodies)
	}
	if strings.Contains(joined, "<prompt_context>") || strings.Contains(joined, "EPHEMERAL_RECALL_SECRET") {
		t.Fatalf("memory scanner ingested ephemeral <prompt_context>: %s", joined)
	}
}
