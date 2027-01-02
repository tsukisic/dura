package memory

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type fakeDuraSessionSource struct {
	meta      map[string]DuraTranscriptMeta
	snap      map[string]DuraTranscriptSnapshot
	routed    map[string][]string
	metaErr   map[string]error
	snapErr   map[string]error
	metaCalls int
	snapCalls int
}

func (f *fakeDuraSessionSource) ReadMeta(_ context.Context, path string) (DuraTranscriptMeta, error) {
	f.metaCalls++
	if err := f.metaErr[path]; err != nil {
		return DuraTranscriptMeta{}, err
	}
	return f.meta[path], nil
}

func (f *fakeDuraSessionSource) ReadSnapshot(_ context.Context, path string) (DuraTranscriptSnapshot, error) {
	f.snapCalls++
	if err := f.snapErr[path]; err != nil {
		return DuraTranscriptSnapshot{}, err
	}
	return f.snap[path], nil
}

func (f *fakeDuraSessionSource) ReadRoutedUserEntryIDs(_ context.Context, path string) ([]string, error) {
	return f.routed[path], nil
}

func writeDuraSQLiteFixture(t *testing.T, root, name string) string {
	t.Helper()
	path := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte{}, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func scanWithDuraSource(t *testing.T, engine *MemoryEngine, roots SessionSourceRoots, src DuraSessionSource, opts SessionScanOptions) SessionScanReport {
	t.Helper()
	now := opts.Now
	if now.IsZero() {
		now = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	}
	scanner := sessionScanner{
		engine:             engine,
		roots:              roots,
		now:                now,
		quiet:              opts.QuietPeriod,
		force:              opts.Force,
		baselineOnFirstRun: opts.BaselineOnFirstRun,
		filterTransient:    opts.FilterTransient,
		duraSource:         src,
	}
	report, err := scanner.scan(context.Background())
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	return report
}

func countDuraEventsForStore(t *testing.T, store *Store, sessionID string) (int, []string, []string) {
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

func TestDuraSessionReader_FakeSourceNormalIncrementalFastPath(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	ctx := context.Background()
	root := t.TempDir()
	path := writeDuraSQLiteFixture(t, root, "sess-a.sqlite")
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	workDir := t.TempDir()

	meta1 := DuraTranscriptMeta{SessionID: "sess-a", MetadataID: "meta-a", SchemaVersion: 8, WatermarkSeq: 10, HeadEntryID: "e2"}
	snap1 := DuraTranscriptSnapshot{
		SessionID: "sess-a", MetadataID: "meta-a", CWD: workDir,
		SchemaVersion: 8, WatermarkSeq: 10, HeadEntryID: "e2", ActiveBranchID: "main-1",
		LastTurnTime: now, FirstUserText: "hello",
		SelectNewTurns: func(string, bool) []DuraTurn {
			return []DuraTurn{
				{EntryID: "e1", Turn: SessionTurn{TurnSeq: 1, Role: "user", Text: "hello", At: now}},
				{EntryID: "e2", Turn: SessionTurn{TurnSeq: 2, Role: "assistant", Text: "world", At: now.Add(time.Second)}},
			}
		},
	}
	src := &fakeDuraSessionSource{
		meta: map[string]DuraTranscriptMeta{path: meta1},
		snap: map[string]DuraTranscriptSnapshot{path: snap1},
	}
	roots := SessionSourceRoots{Dura: []string{root}}

	rep1 := scanWithDuraSource(t, engine, roots, src, SessionScanOptions{QuietPeriod: 0, Now: now.Add(time.Hour)})
	if rep1.Scanned != 1 || rep1.Events != 2 || rep1.Retryable != 0 || rep1.GaveUp != 0 {
		t.Fatalf("scan1 report = %+v", rep1)
	}
	n, _, bodies := countDuraEventsForStore(t, store, "sess-a")
	if n != 2 || !strings.Contains(strings.Join(bodies, "\n"), "hello") || !strings.Contains(strings.Join(bodies, "\n"), "world") {
		t.Fatalf("scan1 events n=%d bodies=%v", n, bodies)
	}
	for _, body := range bodies {
		if !strings.HasPrefix(body, "main-1|") {
			t.Fatalf("event branch = %q, want main-1", body)
		}
	}
	wm1, found, err := loadWatermark(ctx, store, sessionScanJob, "dura/sess-a")
	if err != nil || !found || wm1.Status != sessionStatusOK || wm1.CursorOffset != 10 {
		t.Fatalf("scan1 watermark = %+v found=%v err=%v", wm1, found, err)
	}
	st1, ok := decodeDuraWatermark(wm1.PrefixFingerprint)
	if !ok || st1.SchemaVersion != 8 || st1.WatermarkSeq != 10 || st1.LastEntryID != "e2" || st1.ActiveBranchID != "main-1" {
		t.Fatalf("scan1 watermark state = %+v ok=%v", st1, ok)
	}

	// Incremental scan: next snapshot only selects turns after e2.
	meta2 := DuraTranscriptMeta{SessionID: "sess-a", MetadataID: "meta-a", SchemaVersion: 8, WatermarkSeq: 12, HeadEntryID: "e4"}
	var gotPrev string
	var gotHasPrev bool
	snap2 := snap1
	snap2.WatermarkSeq = 12
	snap2.HeadEntryID = "e4"
	snap2.SelectNewTurns = func(prevLastEntryID string, hasPrev bool) []DuraTurn {
		gotPrev, gotHasPrev = prevLastEntryID, hasPrev
		return []DuraTurn{{EntryID: "e4", Turn: SessionTurn{TurnSeq: 4, Role: "assistant", Text: "next", At: now.Add(2 * time.Second)}}}
	}
	src.meta[path] = meta2
	src.snap[path] = snap2
	rep2 := scanWithDuraSource(t, engine, roots, src, SessionScanOptions{QuietPeriod: 0, Now: now.Add(2 * time.Hour)})
	if rep2.Scanned != 1 || rep2.Events != 1 {
		t.Fatalf("scan2 report = %+v", rep2)
	}
	if !gotHasPrev || gotPrev != "e2" {
		t.Fatalf("SelectNewTurns prev=%q hasPrev=%v, want e2/true", gotPrev, gotHasPrev)
	}
	n2, _, _ := countDuraEventsForStore(t, store, "sess-a")
	if n2 != 3 {
		t.Fatalf("total events after scan2 = %d, want 3", n2)
	}

	// Unchanged scan must take the lightweight ReadMeta fast path and never
	// call ReadSnapshot.
	snapCallsBefore := src.snapCalls
	rep3 := scanWithDuraSource(t, engine, roots, src, SessionScanOptions{QuietPeriod: 0, Now: now.Add(3 * time.Hour)})
	if rep3.SkippedUnchanged != 1 || rep3.Events != 0 {
		t.Fatalf("scan3 report = %+v", rep3)
	}
	if src.snapCalls != snapCallsBefore {
		t.Fatalf("unchanged fast path called ReadSnapshot: calls %d -> %d", snapCallsBefore, src.snapCalls)
	}
}

func TestDuraSessionReader_SnapshotSessionIDRebindAndRouteCleanup(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	ctx := context.Background()
	root := t.TempDir()
	path := writeDuraSQLiteFixture(t, root, "between-reads.sqlite")
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	const persistentID = "persistent-session-id"
	fallbackID := sessionIDForPath("dura", path)

	if _, err := store.db.ExecContext(ctx, `INSERT INTO route_state
		(session_id, scope, injected_json, last_prompt_hash, degraded_noticed, updated_at)
		VALUES (?, 'global', '[]', '', 0, ?)`, persistentID, now.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	for _, eventID := range []string{"routed-1", "unrelated-1"} {
		if _, err := store.db.ExecContext(ctx, `INSERT INTO route_events
			(session_id, scope, event_id, result_json) VALUES (?, 'global', ?, '{}')`, persistentID, eventID); err != nil {
			t.Fatal(err)
		}
	}

	src := &fakeDuraSessionSource{
		meta: map[string]DuraTranscriptMeta{
			path: {SessionID: "", MetadataID: "", SchemaVersion: 8, WatermarkSeq: 5, HeadEntryID: "e1"},
		},
		snap: map[string]DuraTranscriptSnapshot{
			path: {
				SessionID: persistentID, MetadataID: persistentID,
				SchemaVersion: 8, WatermarkSeq: 6, HeadEntryID: "e2", ActiveBranchID: "main",
				LastTurnTime: now, FirstUserText: "hello",
				SelectNewTurns: func(string, bool) []DuraTurn {
					return []DuraTurn{{EntryID: "e2", Turn: SessionTurn{TurnSeq: 2, Role: "assistant", Text: "persistent id reply", At: now}}}
				},
			},
		},
		routed: map[string][]string{path: {"routed-1"}},
	}
	roots := SessionSourceRoots{Dura: []string{root}}
	rep := scanWithDuraSource(t, engine, roots, src, SessionScanOptions{QuietPeriod: 0, Now: now.Add(time.Hour)})
	if rep.Scanned != 1 || len(rep.Sessions) != 1 || rep.Sessions[0].SessionID != persistentID {
		t.Fatalf("first scan = %+v, want session id %q", rep, persistentID)
	}
	n, _, bodies := countDuraEventsForStore(t, store, persistentID)
	if n != 1 || !strings.Contains(strings.Join(bodies, "\n"), "persistent id reply") {
		t.Fatalf("events under persistent id = %d %v", n, bodies)
	}
	if fallbackN, _, _ := countDuraEventsForStore(t, store, fallbackID); fallbackN != 0 {
		t.Fatalf("events mistakenly stored under fallback id %q: %d", fallbackID, fallbackN)
	}
	wm, found, err := loadWatermark(ctx, store, sessionScanJob, "dura/"+persistentID)
	if err != nil || !found || wm.Status != sessionStatusOK {
		t.Fatalf("persistent watermark = %+v found=%v err=%v", wm, found, err)
	}
	if _, found, err := loadWatermark(ctx, store, sessionScanJob, "dura/"+fallbackID); err != nil || found {
		t.Fatalf("fallback watermark unexpectedly present: found=%v err=%v", found, err)
	}
	var remaining []string
	rows, err := store.db.QueryContext(ctx, `SELECT event_id FROM route_events WHERE session_id = ? ORDER BY event_id`, persistentID)
	if err != nil {
		t.Fatal(err)
	}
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
	_ = rows.Close()
	if len(remaining) != 1 || remaining[0] != "unrelated-1" {
		t.Fatalf("route_events after cleanup = %v, want [unrelated-1]", remaining)
	}

	// Once metadata persists the authoritative ID, rescanning is unchanged.
	src.meta[path] = DuraTranscriptMeta{SessionID: persistentID, MetadataID: persistentID, SchemaVersion: 8, WatermarkSeq: 6, HeadEntryID: "e2"}
	second := scanWithDuraSource(t, engine, roots, src, SessionScanOptions{QuietPeriod: 0, Now: now.Add(2 * time.Hour)})
	if second.SkippedUnchanged != 1 || second.Events != 0 || second.Scanned != 0 {
		t.Fatalf("second scan duplicated events: %+v", second)
	}
	if n2, _, _ := countDuraEventsForStore(t, store, persistentID); n2 != n {
		t.Fatalf("event count changed across rescans: %d -> %d", n, n2)
	}
}

func TestDuraSessionReader_UnsupportedSchemaGivesUp(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	ctx := context.Background()
	root := t.TempDir()
	metaPath := writeDuraSQLiteFixture(t, root, "legacy-meta.sqlite")
	snapPath := writeDuraSQLiteFixture(t, root, "legacy-snap.sqlite")
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	src := &fakeDuraSessionSource{
		meta: map[string]DuraTranscriptMeta{
			snapPath: {SessionID: "legacy-snap", MetadataID: "legacy-snap", SchemaVersion: 8, WatermarkSeq: 1, HeadEntryID: "e1"},
		},
		metaErr: map[string]error{
			metaPath: fmt.Errorf("%w: legacy v1 schema", ErrUnsupportedSessionSchema),
		},
		snapErr: map[string]error{
			snapPath: fmt.Errorf("%w: legacy snapshot", ErrUnsupportedSessionSchema),
		},
	}
	roots := SessionSourceRoots{Dura: []string{root}}
	rep1 := scanWithDuraSource(t, engine, roots, src, SessionScanOptions{QuietPeriod: 0, Now: now})
	if rep1.GaveUp != 2 || rep1.Retryable != 0 || rep1.Scanned != 0 {
		t.Fatalf("expected immediate gave_up on unsupported schemas, got %+v", rep1)
	}
	for _, tc := range []struct {
		key       string
		wantRetry int
	}{
		{"dura/legacy-meta", 1},
		{"dura/legacy-snap", 1},
	} {
		wm, found, err := loadWatermark(ctx, store, sessionScanJob, tc.key)
		if err != nil || !found {
			t.Fatalf("%s watermark found=%v err=%v", tc.key, found, err)
		}
		if wm.Status != sessionStatusGaveUp || wm.RetryCount != tc.wantRetry {
			t.Fatalf("%s watermark = %+v", tc.key, wm)
		}
	}
	rep2 := scanWithDuraSource(t, engine, roots, src, SessionScanOptions{QuietPeriod: 0, Now: now.Add(time.Hour)})
	if rep2.GaveUp != 2 || rep2.Retryable != 0 {
		t.Fatalf("second scan should stay gave_up, got %+v", rep2)
	}
	for _, key := range []string{"dura/legacy-meta", "dura/legacy-snap"} {
		wm, found, err := loadWatermark(ctx, store, sessionScanJob, key)
		if err != nil || !found || wm.Status != sessionStatusGaveUp || wm.RetryCount != 1 {
			t.Fatalf("%s gave_up without incrementing retry_count: wm=%+v found=%v err=%v", key, wm, found, err)
		}
	}
}

func TestDuraSessionReader_DelegatedSkip(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	ctx := context.Background()
	root := t.TempDir()
	path := writeDuraSQLiteFixture(t, root, "delegated.sqlite")
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	selectCalled := false
	src := &fakeDuraSessionSource{
		meta: map[string]DuraTranscriptMeta{
			path: {SessionID: "delegated", MetadataID: "delegated", SchemaVersion: 8, WatermarkSeq: 3, HeadEntryID: "e1"},
		},
		snap: map[string]DuraTranscriptSnapshot{
			path: {
				SessionID: "delegated", MetadataID: "delegated",
				SchemaVersion: 8, WatermarkSeq: 3, HeadEntryID: "e1", ActiveBranchID: "main",
				LastTurnTime:  now,
				FirstUserText: `[T3 Code: the agent in T3 thread "abc" sent this message, not the user.] Act as a subagent.`,
				SelectNewTurns: func(string, bool) []DuraTurn {
					selectCalled = true
					return []DuraTurn{{EntryID: "e1", Turn: SessionTurn{TurnSeq: 1, Role: "user", Text: "delegated"}}}
				},
			},
		},
	}
	roots := SessionSourceRoots{Dura: []string{root}}
	rep := scanWithDuraSource(t, engine, roots, src, SessionScanOptions{QuietPeriod: 0, Now: now.Add(time.Hour)})
	if rep.SkippedDelegated != 1 || rep.Events != 0 || rep.Scanned != 0 {
		t.Fatalf("delegated scan report = %+v", rep)
	}
	if selectCalled {
		t.Fatal("delegated session must not project turns")
	}
	wm, found, err := loadWatermark(ctx, store, sessionScanJob, "dura/delegated")
	if err != nil || !found || wm.Status != sessionStatusDelegated {
		t.Fatalf("delegated watermark = %+v found=%v err=%v", wm, found, err)
	}
	if n, _, _ := countDuraEventsForStore(t, store, "delegated"); n != 0 {
		t.Fatalf("delegated session wrote %d events", n)
	}
}

func TestDuraSessionReader_BranchSwitchUpdatesWatermark(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	ctx := context.Background()
	root := t.TempDir()
	path := writeDuraSQLiteFixture(t, root, "branch.sqlite")
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	src := &fakeDuraSessionSource{
		meta: map[string]DuraTranscriptMeta{
			path: {SessionID: "branch", MetadataID: "branch", SchemaVersion: 8, WatermarkSeq: 10, HeadEntryID: "e1"},
		},
		snap: map[string]DuraTranscriptSnapshot{
			path: {
				SessionID: "branch", MetadataID: "branch",
				SchemaVersion: 8, WatermarkSeq: 10, HeadEntryID: "e1", ActiveBranchID: "branch-a",
				LastTurnTime: now, FirstUserText: "root",
				SelectNewTurns: func(string, bool) []DuraTurn {
					return []DuraTurn{{EntryID: "e1", Turn: SessionTurn{TurnSeq: 1, Role: "user", Text: "root", At: now}}}
				},
			},
		},
	}
	roots := SessionSourceRoots{Dura: []string{root}}
	rep1 := scanWithDuraSource(t, engine, roots, src, SessionScanOptions{QuietPeriod: 0, Now: now.Add(time.Hour)})
	if rep1.Scanned != 1 || rep1.Events != 1 {
		t.Fatalf("scan1 report = %+v", rep1)
	}

	var gotPrev string
	var gotHasPrev bool
	src.meta[path] = DuraTranscriptMeta{SessionID: "branch", MetadataID: "branch", SchemaVersion: 8, WatermarkSeq: 11, HeadEntryID: "e3"}
	src.snap[path] = DuraTranscriptSnapshot{
		SessionID: "branch", MetadataID: "branch",
		SchemaVersion: 8, WatermarkSeq: 11, HeadEntryID: "e3", ActiveBranchID: "branch-b",
		LastTurnTime: now.Add(time.Minute), FirstUserText: "root",
		SelectNewTurns: func(prevLastEntryID string, hasPrev bool) []DuraTurn {
			gotPrev, gotHasPrev = prevLastEntryID, hasPrev
			return []DuraTurn{{EntryID: "e3", Turn: SessionTurn{TurnSeq: 3, Role: "user", Text: "new branch", At: now.Add(time.Minute)}}}
		},
	}
	rep2 := scanWithDuraSource(t, engine, roots, src, SessionScanOptions{QuietPeriod: 0, Now: now.Add(2 * time.Hour)})
	if rep2.Scanned != 1 || rep2.Events != 1 {
		t.Fatalf("scan2 report = %+v", rep2)
	}
	if !gotHasPrev || gotPrev != "e1" {
		t.Fatalf("branch switch prev=%q hasPrev=%v, want e1/true", gotPrev, gotHasPrev)
	}
	n, _, bodies := countDuraEventsForStore(t, store, "branch")
	if n != 2 {
		t.Fatalf("events after branch switch = %d bodies=%v", n, bodies)
	}
	if !strings.HasPrefix(bodies[0], "branch-a|") || !strings.HasPrefix(bodies[1], "branch-b|") {
		t.Fatalf("branch columns = %v, want branch-a then branch-b", bodies)
	}
	wm, found, err := loadWatermark(ctx, store, sessionScanJob, "dura/branch")
	if err != nil || !found {
		t.Fatalf("watermark found=%v err=%v", found, err)
	}
	st, ok := decodeDuraWatermark(wm.PrefixFingerprint)
	if !ok || st.WatermarkSeq != 11 || st.LastEntryID != "e3" || st.ActiveBranchID != "branch-b" {
		t.Fatalf("branch switch watermark = %+v (ok=%v)", st, ok)
	}
}

func TestDuraSessionReader_NilSourceSkipsCleanly(t *testing.T) {
	// Non-parallel: clears the process-wide source and asserts no Dura
	// watermarks or failures are recorded when no source is registered.
	RegisterDuraSessionSource(nil)
	engine, store, _ := sessionEngine(t)
	ctx := context.Background()
	root := t.TempDir()
	path := writeDuraSQLiteFixture(t, root, "orphan.sqlite")
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	roots := SessionSourceRoots{Dura: []string{root}}

	for _, baseline := range []bool{false, true} {
		rep := scanWithDuraSource(t, engine, roots, nil, SessionScanOptions{
			QuietPeriod: 0, BaselineOnFirstRun: baseline, Now: now,
		})
		if rep.Scanned != 0 || rep.Retryable != 0 || rep.GaveUp != 0 || rep.SkippedBaseline != 0 || len(rep.Sessions) != 0 {
			t.Fatalf("nil source scan (baseline=%v) report = %+v", baseline, rep)
		}
	}
	var duraWM int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM watermarks WHERE job_id = ? AND key LIKE 'dura/%'`, sessionScanJob).Scan(&duraWM); err != nil {
		t.Fatal(err)
	}
	if duraWM != 0 {
		t.Fatalf("nil source wrote %d dura watermarks", duraWM)
	}

	scanner := sessionScanner{engine: engine, now: now}
	item, ok, err := scanner.baselineDuraSession(ctx, sessionSource{Agent: "dura", Path: path}, now.Format(time.RFC3339))
	if err != nil || ok || item.Status != "" {
		t.Fatalf("baselineDuraSession nil source = %+v ok=%v err=%v", item, ok, err)
	}
	scanItem := scanner.scanDuraSession(ctx, sessionSource{Agent: "dura", Path: path})
	if scanItem.Status != "" || scanItem.Error != "" {
		t.Fatalf("scanDuraSession nil source = %+v", scanItem)
	}
}

func TestDuraSessionReader_NormalizeDuraTurnsAppliesLimits(t *testing.T) {
	t.Parallel()
	files := make([]string, 0, 25)
	for i := 0; i < 25; i++ {
		files = append(files, fmt.Sprintf("/tmp/file-%02d.go", i))
	}
	files = append(files, "/tmp/file-00.go", " /tmp/file-00.go ")
	turns := []DuraTurn{
		{
			EntryID: "e1",
			Turn: SessionTurn{
				TurnSeq:      1,
				Role:         "assistant",
				Text:         strings.Repeat("文", 1000),
				ErrorSnippet: strings.Repeat("错", 500),
				ToolNames:    []string{"bash", "bash", " edit ", ""},
				Files:        files,
			},
		},
		{EntryID: "e2", Turn: SessionTurn{TurnSeq: 2, Role: "assistant", Text: "   "}},
	}
	got := normalizeDuraTurns(turns)
	if len(got) != 1 {
		t.Fatalf("normalized turns = %d, want 1 (%+v)", len(got), got)
	}
	turn := got[0].Turn
	if len([]rune(turn.Text)) != sessionTurnTextLimit {
		t.Fatalf("text rune length = %d, want %d", len([]rune(turn.Text)), sessionTurnTextLimit)
	}
	if len([]rune(turn.ErrorSnippet)) != sessionErrorLimit {
		t.Fatalf("error rune length = %d, want %d", len([]rune(turn.ErrorSnippet)), sessionErrorLimit)
	}
	if strings.Join(turn.ToolNames, ",") != "bash,edit" {
		t.Fatalf("tool names = %v, want [bash edit]", turn.ToolNames)
	}
	if len(turn.Files) != sessionFilesLimit {
		t.Fatalf("files len = %d, want %d", len(turn.Files), sessionFilesLimit)
	}
	seen := make(map[string]bool, len(turn.Files))
	for _, f := range turn.Files {
		if seen[f] {
			t.Fatalf("duplicate file retained: %q in %v", f, turn.Files)
		}
		seen[f] = true
	}
}

func TestDuraSessionReader_WriteEventsIdempotent(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	sc := sessionScanner{engine: engine, now: now}
	snap := DuraTranscriptSnapshot{WatermarkSeq: 1000, ActiveBranchID: "main"}
	turns := []DuraTurn{
		{EntryID: "entry-1", Turn: SessionTurn{TurnSeq: 1, Role: "user", Text: "one", At: now}},
		{EntryID: "entry-2", Turn: SessionTurn{TurnSeq: 2, Role: "assistant", Text: "two", At: now}},
		{EntryID: "entry-3", Turn: SessionTurn{TurnSeq: 3, Role: "assistant", Text: "three", At: now}},
	}
	written, err := sc.writeDuraEvents(ctx, "sess-batch", "/tmp/work", "global", snap, turns)
	if err != nil || written != 3 {
		t.Fatalf("first writeDuraEvents = %d, %v", written, err)
	}
	written, err = sc.writeDuraEvents(ctx, "sess-batch", "/tmp/work", "global", snap, turns)
	if err != nil || written != 0 {
		t.Fatalf("second writeDuraEvents = %d, %v, want 0", written, err)
	}
	n, ids, bodies := countDuraEventsForStore(t, store, "sess-batch")
	if n != 3 {
		t.Fatalf("event count = %d, want 3", n)
	}
	for i, body := range bodies {
		if !strings.HasPrefix(body, "main|") {
			t.Fatalf("event %d branch = %q, want main", i, body)
		}
	}
	wantID := duraSessionEventID("sess-batch", "entry-1")
	if ids[0] != wantID {
		t.Fatalf("event id = %q, want deterministic %q", ids[0], wantID)
	}
}

type fakeTxRollbacker struct {
	err error
}

func (f fakeTxRollbacker) Rollback() error { return f.err }

func TestRollbackTxReportsUnexpectedErrors(t *testing.T) {
	t.Parallel()
	primaryErr := errors.New("insert failed")
	rollbackErr := errors.New("disk I/O error")

	t.Run("joins unexpected rollback error with primary error", func(t *testing.T) {
		t.Parallel()
		err := primaryErr
		rollbackTx(fakeTxRollbacker{err: rollbackErr}, &err)
		if !errors.Is(err, primaryErr) || !errors.Is(err, rollbackErr) {
			t.Fatalf("joined err = %v, want both %v and %v", err, primaryErr, rollbackErr)
		}
	})

	t.Run("ignores sql.ErrTxDone", func(t *testing.T) {
		t.Parallel()
		err := primaryErr
		rollbackTx(fakeTxRollbacker{err: sql.ErrTxDone}, &err)
		if !errors.Is(err, primaryErr) || errors.Is(err, sql.ErrTxDone) || err.Error() != primaryErr.Error() {
			t.Fatalf("err = %v, want only %v", err, primaryErr)
		}
	})

	t.Run("ignores nil rollback error", func(t *testing.T) {
		t.Parallel()
		err := primaryErr
		rollbackTx(fakeTxRollbacker{err: nil}, &err)
		if !errors.Is(err, primaryErr) || err.Error() != primaryErr.Error() {
			t.Fatalf("err = %v, want only %v", err, primaryErr)
		}
	})
}

func TestDuraSessionReader_SnapshotRebindHonorsRouteStateSkippedEvenWhenForced(t *testing.T) {
	t.Parallel()
	for _, force := range []bool{false, true} {
		t.Run(fmt.Sprintf("force=%v", force), func(t *testing.T) {
			t.Parallel()
			engine, store, _ := sessionEngine(t)
			ctx := context.Background()
			root := t.TempDir()
			path := writeDuraSQLiteFixture(t, root, "rebind-skipped.sqlite")
			now := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
			const persistentID = "persistent-delegated-id"

			if err := engine.withRouteState(ctx, persistentID, "global", func(st *routeState) bool {
				st.skipped = true
				return true
			}); err != nil {
				t.Fatal(err)
			}

			src := &fakeDuraSessionSource{
				meta: map[string]DuraTranscriptMeta{
					path: {SessionID: "", MetadataID: "", SchemaVersion: 8, WatermarkSeq: 5, HeadEntryID: "e1"},
				},
				snap: map[string]DuraTranscriptSnapshot{
					path: {
						SessionID: persistentID, MetadataID: persistentID,
						SchemaVersion: 8, WatermarkSeq: 6, HeadEntryID: "e2", ActiveBranchID: "main",
						LastTurnTime: now, FirstUserText: "normal follow-up",
						SelectNewTurns: func(string, bool) []DuraTurn {
							return []DuraTurn{{EntryID: "e2", Turn: SessionTurn{TurnSeq: 2, Role: "assistant", Text: "must not ingest", At: now}}}
						},
					},
				},
			}
			rep := scanWithDuraSource(t, engine, SessionSourceRoots{Dura: []string{root}}, src, SessionScanOptions{
				QuietPeriod: 0,
				Force:       force,
				Now:         now.Add(time.Hour),
			})
			if rep.Scanned != 0 || rep.Events != 0 || len(rep.Sessions) != 1 || rep.Sessions[0].Status != sessionStatusDelegated {
				t.Fatalf("force=%v scan = %+v, want delegated with 0 events", force, rep)
			}
			n, _, _ := countDuraEventsForStore(t, store, persistentID)
			if n != 0 {
				t.Fatalf("force=%v wrote %d events for skipped persistent session", force, n)
			}
		})
	}
}
