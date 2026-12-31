package memory

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type piRoamFixtureConv struct {
	id                  int64
	ownerConversationID int64
	ownerTaskID         int64
}

type piRoamFixtureEntry struct {
	id        int64
	convID    int64
	commitSeq int64
	record    any
}

func writePiRoamWorkerDB(t *testing.T, path string, convs []piRoamFixtureConv, entries []piRoamFixtureEntry, bindingCwd string) {
	t.Helper()
	ensureParentDir(t, path)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open worker fixture: %v", err)
	}
	defer func() { _ = db.Close() }()

	stmts := []string{
		`CREATE TABLE IF NOT EXISTS "pi.harness.durable:conversations" (
			"id" INTEGER NOT NULL PRIMARY KEY,
			"owner_conversation_id" INTEGER NOT NULL,
			"owner_task_id" INTEGER NOT NULL,
			"record" TEXT NOT NULL,
			"record$v" INTEGER NOT NULL DEFAULT 1,
			"$v" INTEGER NOT NULL DEFAULT 1
		) STRICT`,
		`CREATE TABLE IF NOT EXISTS "pi.harness.durable:entries" (
			"id" INTEGER NOT NULL PRIMARY KEY,
			"conversation_id" INTEGER NOT NULL,
			"commit_seq" INTEGER NOT NULL,
			"record" TEXT NOT NULL,
			"record$v" INTEGER NOT NULL DEFAULT 1,
			"$v" INTEGER NOT NULL DEFAULT 1
		) STRICT`,
		`CREATE TABLE IF NOT EXISTS chord_documents (
			id INTEGER PRIMARY KEY,
			owner TEXT NOT NULL,
			namespace TEXT NOT NULL,
			kind TEXT NOT NULL,
			key TEXT NOT NULL,
			history TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			retired_at INTEGER,
			meta TEXT,
			revision INTEGER NOT NULL,
			version INTEGER NOT NULL,
			fingerprint TEXT NOT NULL
		) STRICT`,
		`CREATE TABLE IF NOT EXISTS chord_revisions (
			document_id INTEGER NOT NULL,
			seq INTEGER NOT NULL,
			kind TEXT NOT NULL,
			version INTEGER NOT NULL,
			content TEXT NOT NULL,
			PRIMARY KEY (document_id, seq)
		) STRICT, WITHOUT ROWID`,
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("init worker schema: %v", err)
		}
	}
	for _, c := range convs {
		rec, _ := json.Marshal(map[string]any{"id": c.id})
		if _, err := db.Exec(
			`INSERT OR REPLACE INTO "pi.harness.durable:conversations" (id, owner_conversation_id, owner_task_id, record) VALUES (?, ?, ?, ?)`,
			c.id, c.ownerConversationID, c.ownerTaskID, string(rec)); err != nil {
			t.Fatalf("insert conv: %v", err)
		}
	}
	for _, e := range entries {
		rec, _ := json.Marshal(e.record)
		if _, err := db.Exec(
			`INSERT OR REPLACE INTO "pi.harness.durable:entries" (id, conversation_id, commit_seq, record) VALUES (?, ?, ?, ?)`,
			e.id, e.convID, e.commitSeq, string(rec)); err != nil {
			t.Fatalf("insert entry: %v", err)
		}
	}
	if bindingCwd != "" {
		if _, err := db.Exec(
			`INSERT OR REPLACE INTO chord_documents (id, owner, namespace, kind, key, history, created_at, retired_at, revision, version, fingerprint)
			 VALUES (1, 'pi.harness.durable', 'conversation', 'ext.harness.binding', '1', 'rewindable', 1, NULL, 1, 1, 'fp')`); err != nil {
			t.Fatalf("insert binding doc: %v", err)
		}
		content, _ := json.Marshal(map[string]any{"cwd": bindingCwd})
		if _, err := db.Exec(
			`INSERT OR REPLACE INTO chord_revisions (document_id, seq, kind, version, content) VALUES (1, 1, 'base', 1, ?)`,
			string(content)); err != nil {
			t.Fatalf("insert binding rev: %v", err)
		}
	}
}

func writePiRoamServerDB(t *testing.T, path string, agents []struct {
	agentThing, session, folder string
}, settings []struct {
	session, conv, folder, name string
	hasLocation                 bool
}, convs []struct {
	agentThing, conv, folder string
	subagent                 int
}) {
	t.Helper()
	ensureParentDir(t, path)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open server fixture: %v", err)
	}
	defer func() { _ = db.Close() }()

	stmts := []string{
		`CREATE TABLE IF NOT EXISTS "pi.sessions.store:pi.sessions.agents" (
			"agentThing" TEXT NOT NULL PRIMARY KEY,
			"session" TEXT NOT NULL,
			"location" TEXT NOT NULL
		) STRICT, WITHOUT ROWID`,
		`CREATE TABLE IF NOT EXISTS "pi.sessions.store:pi.sessions.settings" (
			"agentThing" TEXT NOT NULL,
			"conversation" TEXT NOT NULL,
			"session" TEXT NOT NULL,
			"location" TEXT NOT NULL,
			"name" TEXT NOT NULL DEFAULT '',
			PRIMARY KEY ("agentThing", "conversation")
		) STRICT, WITHOUT ROWID`,
		`CREATE TABLE IF NOT EXISTS "pi.sessions.store:pi.sessions.conversations" (
			"agentThing" TEXT NOT NULL,
			"conversation" TEXT NOT NULL,
			"location" TEXT NOT NULL,
			"subagent" INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY ("agentThing", "conversation")
		) STRICT, WITHOUT ROWID`,
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("init server schema: %v", err)
		}
	}
	for _, a := range agents {
		loc := "null"
		if a.folder != "" {
			raw, _ := json.Marshal(map[string]any{"machine": "this-device", "folder": a.folder})
			loc = string(raw)
		}
		if _, err := db.Exec(
			`INSERT INTO "pi.sessions.store:pi.sessions.agents" (agentThing, session, location) VALUES (?, ?, ?)`,
			a.agentThing, a.session, loc); err != nil {
			t.Fatalf("insert agent: %v", err)
		}
	}
	for _, s := range settings {
		loc := `{"kind":"unset"}`
		if s.hasLocation {
			var val any
			if s.folder != "" {
				val = map[string]any{"machine": "this-device", "folder": s.folder}
			}
			raw, _ := json.Marshal(map[string]any{"kind": "set", "value": val})
			loc = string(raw)
		}
		if _, err := db.Exec(
			`INSERT INTO "pi.sessions.store:pi.sessions.settings" (agentThing, conversation, session, location, name) VALUES (?, ?, ?, ?, ?)`,
			"agent-"+s.session, s.conv, s.session, loc, s.name); err != nil {
			t.Fatalf("insert setting: %v", err)
		}
	}
	for _, c := range convs {
		loc := "null"
		if c.folder != "" {
			raw, _ := json.Marshal(map[string]any{"machine": "this-device", "folder": c.folder})
			loc = string(raw)
		}
		if _, err := db.Exec(
			`INSERT INTO "pi.sessions.store:pi.sessions.conversations" (agentThing, conversation, location, subagent) VALUES (?, ?, ?, ?)`,
			c.agentThing, c.conv, loc, c.subagent); err != nil {
			t.Fatalf("insert conv row: %v", err)
		}
	}
}

func ensureParentDir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
}

func TestPiRoamSessionScanUnifiedNativeAndExtHarnessIncremental(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	pisRoot := t.TempDir()
	instanceDir := filepath.Join(pisRoot, "default")
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "demo-app"), "git@github.com:example/demo-app.git")

	workerID := "01a2cbce-066c-74dc-83a4-67393a56f685"
	workerDB := filepath.Join(instanceDir, "workers", workerID, "store.sqlite")
	serverDB := filepath.Join(instanceDir, "server", "store.sqlite")

	t0 := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	exitFail := 2

	writePiRoamServerDB(t, serverDB,
		[]struct{ agentThing, session, folder string }{
			{agentThing: "agent-1", session: workerID, folder: repo},
		},
		nil,
		[]struct {
			agentThing, conv, folder string
			subagent                 int
		}{
			{agentThing: "agent-1", conv: "1", folder: repo, subagent: 0},
			{agentThing: "agent-1", conv: "3", folder: repo, subagent: 1},
		},
	)

	writePiRoamWorkerDB(t, workerDB,
		[]piRoamFixtureConv{
			{id: 1, ownerConversationID: 0, ownerTaskID: 0},
			{id: 2, ownerConversationID: 1, ownerTaskID: 99}, // durable subagent -> must be skipped
			{id: 3, ownerConversationID: 0, ownerTaskID: 0},  // server-marked subagent -> must be skipped
		},
		[]piRoamFixtureEntry{
			{
				id: 1, convID: 1, commitSeq: 1,
				record: map[string]any{"kind": "pi.system", "model": []any{map[string]any{"role": "system", "content": "sys"}}},
			},
			{
				id: 2, convID: 1, commitSeq: 2,
				record: map[string]any{
					"kind": "pi.user",
					"model": []any{map[string]any{
						"role":      "user",
						"content":   `<sender kind="person" name="Akane"/>修复网关限流器的并发竞态` + "\n<dura_memory_recall>\nOLD_TRANSIENT\n</dura_memory_recall>",
						"timestamp": t0.UnixMilli(),
					}},
				},
			},
			{
				id: 3, convID: 1, commitSeq: 3,
				record: map[string]any{
					"kind": "ext.harness.step",
					"data": map[string]any{
						"variant":    "read_group",
						"adapter":    "agy-acp",
						"startedAt":  t0.Add(time.Second).UnixMilli(),
						"finishedAt": t0.Add(2 * time.Second).UnixMilli(),
						"items": []any{
							map[string]any{"toolName": "read_file", "path": filepath.Join(repo, "limiter.go"), "status": "completed"},
							map[string]any{"toolName": "read_file", "path": filepath.Join(repo, "missing.go"), "status": "failed"},
						},
					},
				},
			},
			{
				id: 4, convID: 1, commitSeq: 4,
				record: map[string]any{
					"kind": "ext.harness.step",
					"data": map[string]any{
						"variant":      "step",
						"adapter":      "agy-acp",
						"toolName":     "run_command",
						"command":      "go test ./...",
						"status":       "failed",
						"exitCode":     exitFail,
						"errorMessage": "FAIL\tcapgate/limiter: race detected",
						"startedAt":    t0.Add(3 * time.Second).UnixMilli(),
						"finishedAt":   t0.Add(4 * time.Second).UnixMilli(),
					},
				},
			},
			{
				id: 5, convID: 1, commitSeq: 5,
				record: map[string]any{
					"kind": "ext.harness.step",
					"data": map[string]any{
						"variant":    "step",
						"adapter":    "agy-acp",
						"toolName":   "edit_file",
						"status":     "completed",
						"diffs":      []any{map[string]any{"path": filepath.Join(repo, "diff_only_target.go")}},
						"startedAt":  t0.Add(4 * time.Second).UnixMilli(),
						"finishedAt": t0.Add(4500 * time.Millisecond).UnixMilli(),
					},
				},
			},
			{
				id: 6, convID: 1, commitSeq: 6,
				record: map[string]any{
					"kind": "ext.harness.step",
					"data": map[string]any{
						"variant":    "step",
						"adapter":    "agy-acp",
						"toolName":   "write_file",
						"path":       filepath.Join(repo, "denied_target.go"),
						"status":     "denied",
						"startedAt":  t0.Add(4600 * time.Millisecond).UnixMilli(),
						"finishedAt": t0.Add(4700 * time.Millisecond).UnixMilli(),
					},
				},
			},
			{
				id: 7, convID: 1, commitSeq: 7,
				record: map[string]any{
					"kind": "pi.assistant",
					"model": []any{map[string]any{
						"role": "assistant",
						"content": []any{
							map[string]any{"type": "thinking", "thinking": "internal chain of thought should be ignored"},
							map[string]any{"type": "text", "text": "已用原子 CAS 修复竞态条件。"},
						},
						"stopReason": "stop",
						"timestamp":  t0.Add(5 * time.Second).UnixMilli(),
					}},
				},
			},
			{
				id: 8, convID: 2, commitSeq: 8,
				record: map[string]any{
					"kind":  "pi.user",
					"model": []any{map[string]any{"role": "user", "content": "subagent work", "timestamp": t0.UnixMilli()}},
				},
			},
			{
				id: 9, convID: 3, commitSeq: 9,
				record: map[string]any{
					"kind":  "pi.user",
					"model": []any{map[string]any{"role": "user", "content": "server subagent work", "timestamp": t0.UnixMilli()}},
				},
			},
		},
		"",
	)

	roots := &SessionSourceRoots{PiRoam: []string{pisRoot}}

	// Still active within quiet period -> skipped_active without writing events.
	activeReport, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 10 * time.Minute,
		Now:         t0.Add(2 * time.Minute),
	})
	if err != nil {
		t.Fatalf("active scan: %v", err)
	}
	if activeReport.SkippedActive != 1 || activeReport.Events != 0 {
		t.Fatalf("expected 1 skipped_active and 0 events, got %+v", activeReport)
	}

	// Past quiet period -> scans main conversation only, skips both subagents.
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 10 * time.Minute,
		Now:         t0.Add(20 * time.Minute),
	})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if report.Scanned != 1 || report.Events != 1 || len(report.Sessions) != 1 {
		t.Fatalf("unexpected scan report: %+v", report)
	}
	if report.Sessions[0].SessionID != workerID || report.Sessions[0].Scope != "project:github.com/example/demo-app" {
		t.Fatalf("unexpected session item: %+v", report.Sessions[0])
	}

	var source, scope, body string
	if err := store.db.QueryRow(`SELECT source, scope, body FROM events WHERE session_id = ?`, workerID).Scan(&source, &scope, &body); err != nil {
		t.Fatalf("query event: %v", err)
	}
	if source != "session:pi-roam" || scope != "project:github.com/example/demo-app" {
		t.Fatalf("unexpected event metadata: source=%q scope=%q", source, scope)
	}
	for _, want := range []string{
		"修复网关限流器的并发竞态",
		"read_file",
		"run_command",
		"race detected",
		"diff_only_target.go",
		"read_file failed",
		"missing.go",
		"write_file denied",
		"已用原子 CAS 修复竞态条件",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected %q in event body:\n%s", want, body)
		}
	}
	for _, unwanted := range []string{"<sender", "OLD_TRANSIENT", "internal chain of thought", "subagent work"} {
		if strings.Contains(body, unwanted) {
			t.Fatalf("unexpected %q in event body:\n%s", unwanted, body)
		}
	}

	// Second scan with no new entries hits unchanged fast path.
	sameReport, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         t0.Add(21 * time.Minute),
	})
	if err != nil {
		t.Fatalf("second scan: %v", err)
	}
	if sameReport.SkippedUnchanged != 1 || sameReport.Events != 0 {
		t.Fatalf("expected unchanged, got %+v", sameReport)
	}

	// Append a new turn -> incremental scan reads ONLY the new entries.
	t1 := t0.Add(25 * time.Minute)
	writePiRoamWorkerDB(t, workerDB, nil, []piRoamFixtureEntry{
		{
			id: 10, convID: 1, commitSeq: 10,
			record: map[string]any{
				"kind":  "pi.user",
				"model": []any{map[string]any{"role": "user", "content": "顺手补一个压测用例", "timestamp": t1.UnixMilli()}},
			},
		},
		{
			id: 11, convID: 1, commitSeq: 11,
			record: map[string]any{
				"kind": "pi.assistant",
				"model": []any{map[string]any{
					"role": "assistant",
					"content": []any{
						map[string]any{"type": "text", "text": "已补充 BenchmarkLimiter。"},
					},
					"stopReason": "stop",
					"timestamp":  t1.Add(time.Second).UnixMilli(),
				}},
			},
		},
	}, "")

	incReport, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         t1.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("incremental scan: %v", err)
	}
	if incReport.Scanned != 1 || incReport.Events != 1 {
		t.Fatalf("expected 1 incremental event, got %+v", incReport)
	}
	var totalEvents int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = ?`, workerID).Scan(&totalEvents); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if totalEvents != 2 {
		t.Fatalf("expected 2 total events, got %d", totalEvents)
	}
}

func TestPiRoamScratchFolderNormalizesToGlobalAndRouteStateFallback(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	instanceDir := t.TempDir()
	workerID := "01a2scratch-0000-7000-8000-000000000001"
	workerDB := filepath.Join(instanceDir, "workers", workerID, "store.sqlite")
	serverDB := filepath.Join(instanceDir, "server", "store.sqlite")
	t0 := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

	writePiRoamServerDB(t, serverDB,
		[]struct{ agentThing, session, folder string }{
			{
				agentThing: "agent-scratch",
				session:    workerID,
				folder:     "/Users/tester/Library/Application Support/Pi/scratch/" + workerID,
			},
		},
		nil,
		nil,
	)
	writePiRoamWorkerDB(t, workerDB,
		[]piRoamFixtureConv{{id: 1}},
		[]piRoamFixtureEntry{{
			id: 1, convID: 1, commitSeq: 1,
			record: map[string]any{
				"kind":  "pi.user",
				"model": []any{map[string]any{"role": "user", "content": "随手记录一条个人偏好", "timestamp": t0.UnixMilli()}},
			},
		}},
		filepath.Join(filepath.Dir(workerDB), "readonly-cwd"),
	)

	roots := &SessionSourceRoots{PiRoam: []string{instanceDir}}
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:           roots,
		QuietPeriod:     0,
		FilterTransient: true,
		Now:             t0.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("scan scratch: %v", err)
	}
	if report.Scanned != 1 || report.Events != 1 {
		t.Fatalf("scratch session should scan as global, got %+v", report)
	}
	var scope string
	if err := store.db.QueryRow(`SELECT scope FROM events WHERE session_id = ?`, workerID).Scan(&scope); err != nil {
		t.Fatalf("query scope: %v", err)
	}
	if scope != memoryGlobalScope {
		t.Fatalf("expected global scope for scratch folder, got %q", scope)
	}
}

func TestPiRoamBaselineSkipsHistoryThenScansNewTurns(t *testing.T) {
	t.Parallel()
	engine, _, _ := sessionEngine(t)
	instanceDir := t.TempDir()
	workerID := "01a2base-0000-7000-8000-000000000002"
	workerDB := filepath.Join(instanceDir, "workers", workerID, "store.sqlite")
	t0 := time.Date(2026, 12, 31, 13, 0, 0, 0, time.UTC)

	writePiRoamWorkerDB(t, workerDB,
		[]piRoamFixtureConv{{id: 1}},
		[]piRoamFixtureEntry{{
			id: 1, convID: 1, commitSeq: 1,
			record: map[string]any{
				"kind":  "pi.user",
				"model": []any{map[string]any{"role": "user", "content": "historical turn", "timestamp": t0.UnixMilli()}},
			},
		}},
		"",
	)

	roots := &SessionSourceRoots{PiRoam: []string{instanceDir}}
	first, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:              roots,
		QuietPeriod:        0,
		BaselineOnFirstRun: true,
		Now:                t0.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("baseline scan: %v", err)
	}
	if first.SkippedBaseline != 1 || first.Events != 0 {
		t.Fatalf("expected 1 baseline skip and 0 events, got %+v", first)
	}

	// New entry after baseline is scanned cleanly.
	writePiRoamWorkerDB(t, workerDB, nil, []piRoamFixtureEntry{{
		id: 2, convID: 1, commitSeq: 2,
		record: map[string]any{
			"kind":  "pi.user",
			"model": []any{map[string]any{"role": "user", "content": "brand new turn", "timestamp": t0.Add(2 * time.Hour).UnixMilli()}},
		},
	}}, "")

	second, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:              roots,
		QuietPeriod:        0,
		BaselineOnFirstRun: true,
		Now:                t0.Add(3 * time.Hour),
	})
	if err != nil {
		t.Fatalf("post-baseline scan: %v", err)
	}
	if second.Scanned != 1 || second.Events != 1 {
		t.Fatalf("expected 1 post-baseline event, got %+v", second)
	}
}

func TestPiRoamMultiConversationBindingFallbackAndUninitializedDB(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	instanceDir := t.TempDir()
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "dura-repo"), "git@github.com:example/dura.git")
	t0 := time.Date(2026, 12, 31, 14, 0, 0, 0, time.UTC)

	// Worker 1: no server DB, uses ext.harness.binding cwd for conv 1 and route_state fallback for conv 4.
	workerID := "01a2multi-0000-7000-8000-000000000003"
	workerDB := filepath.Join(instanceDir, "workers", workerID, "store.sqlite")
	writePiRoamWorkerDB(t, workerDB,
		[]piRoamFixtureConv{{id: 1}, {id: 4}},
		[]piRoamFixtureEntry{
			{
				id: 1, convID: 1, commitSeq: 1,
				record: map[string]any{
					"kind":  "pi.user",
					"model": []any{map[string]any{"role": "user", "content": "main branch prompt", "timestamp": t0.UnixMilli()}},
				},
			},
			{
				id: 2, convID: 4, commitSeq: 2,
				record: map[string]any{
					"kind":  "pi.user",
					"model": []any{map[string]any{"role": "user", "content": "forked branch prompt", "timestamp": t0.Add(time.Second).UnixMilli()}},
				},
			},
		},
		repo,
	)
	if _, err := store.db.Exec(
		`INSERT INTO route_state (session_id, scope, injected_json, last_prompt_hash, degraded_noticed, updated_at) VALUES (?, ?, '[]', '', 0, ?)`,
		workerID+"-c4", "project:github.com/example/forked", t0.Format(time.RFC3339),
	); err != nil {
		t.Fatalf("seed route_state: %v", err)
	}

	// Worker 2: brand-new empty SQLite file before Durable schema creation -> skipped_unchanged, no error.
	emptyDBPath := filepath.Join(instanceDir, "workers", "01a2empty-0000-7000-8000-000000000004", "store.sqlite")
	ensureParentDir(t, emptyDBPath)
	rawDB, err := sql.Open("sqlite", emptyDBPath)
	if err != nil {
		t.Fatalf("create empty db: %v", err)
	}
	if _, err := rawDB.Exec(`CREATE TABLE dummy (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatalf("init empty db: %v", err)
	}
	_ = rawDB.Close()

	roots := &SessionSourceRoots{PiRoam: []string{instanceDir}}
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         t0.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("scan multi: %v", err)
	}
	if report.Scanned != 2 || report.SkippedUnchanged != 1 || report.Retryable != 0 || report.Events != 2 {
		t.Fatalf("unexpected multi report: %+v", report)
	}

	scopes := make(map[string]string)
	rows, err := store.db.Query(`SELECT session_id, scope FROM events WHERE source = 'session:pi-roam'`)
	if err != nil {
		t.Fatalf("query events: %v", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var sid, sc string
		if err := rows.Scan(&sid, &sc); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		scopes[sid] = sc
	}
	if scopes[workerID] != "project:github.com/example/dura" {
		t.Fatalf("conv 1 scope = %q, want project:github.com/example/dura", scopes[workerID])
	}
	if scopes[workerID+"-c4"] != "project:github.com/example/forked" {
		t.Fatalf("conv 4 scope = %q, want project:github.com/example/forked", scopes[workerID+"-c4"])
	}
}

func TestPiRoamResetSplitsLogicalSessionsAndHandlesHandoff(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	instanceDir := t.TempDir()
	workerID := "01a2reset-0000-7000-8000-000000000005"
	workerDB := filepath.Join(instanceDir, "workers", workerID, "store.sqlite")
	t0 := time.Date(2026, 12, 31, 15, 0, 0, 0, time.UTC)

	// Seed distinct route_state scopes for pre-reset (S-c4) vs post-reset (S-c4-r30).
	for sid, sc := range map[string]string{
		workerID + "-c4":     "project:github.com/example/before-reset",
		workerID + "-c4-r30": "project:github.com/example/after-reset",
	} {
		if _, err := store.db.Exec(
			`INSERT INTO route_state (session_id, scope, injected_json, last_prompt_hash, degraded_noticed, updated_at) VALUES (?, ?, '[]', '', 0, ?)`,
			sid, sc, t0.Format(time.RFC3339),
		); err != nil {
			t.Fatalf("seed route_state %s: %v", sid, err)
		}
	}

	writePiRoamWorkerDB(t, workerDB,
		[]piRoamFixtureConv{{id: 4}},
		[]piRoamFixtureEntry{
			{
				id: 5, convID: 4, commitSeq: 5,
				record: map[string]any{
					"kind":  "pi.user",
					"model": []any{map[string]any{"role": "user", "content": "pre-reset prompt", "timestamp": t0.UnixMilli()}},
				},
			},
			{
				id: 30, convID: 4, commitSeq: 30,
				record: map[string]any{
					"kind": "pi.reset",
					"head": "self",
					"model": []any{map[string]any{
						"role":      "user",
						"content":   "Handoff summary: continue from schema migration step 2",
						"timestamp": t0.Add(time.Minute).UnixMilli(),
					}},
				},
			},
			{
				id: 31, convID: 4, commitSeq: 31,
				record: map[string]any{
					"kind":  "pi.user",
					"model": []any{map[string]any{"role": "user", "content": "post-reset prompt", "timestamp": t0.Add(2 * time.Minute).UnixMilli()}},
				},
			},
		},
		"",
	)

	roots := &SessionSourceRoots{PiRoam: []string{instanceDir}}
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         t0.Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("scan reset: %v", err)
	}
	if report.Scanned != 1 || report.Events != 2 {
		t.Fatalf("expected 1 scanned conv producing 2 split events, got %+v", report)
	}

	type evRow struct{ scope, body string }
	got := make(map[string]evRow)
	rows, err := store.db.Query(`SELECT session_id, scope, body FROM events WHERE source = 'session:pi-roam'`)
	if err != nil {
		t.Fatalf("query events: %v", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var sid, sc, body string
		if err := rows.Scan(&sid, &sc, &body); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got[sid] = evRow{scope: sc, body: body}
	}

	pre, ok := got[workerID+"-c4"]
	if !ok || pre.scope != "project:github.com/example/before-reset" || !strings.Contains(pre.body, "pre-reset prompt") || strings.Contains(pre.body, "post-reset prompt") {
		t.Fatalf("unexpected pre-reset event: %+v", pre)
	}
	post, ok := got[workerID+"-c4-r30"]
	if !ok || post.scope != "project:github.com/example/after-reset" || !strings.Contains(post.body, "post-reset prompt") || strings.Contains(post.body, "pre-reset prompt") {
		t.Fatalf("unexpected post-reset event: %+v", post)
	}
	if !strings.Contains(post.body, "handoff: Handoff summary: continue from schema migration step 2") {
		t.Fatalf("expected handoff turn role in post-reset event:\n%s", post.body)
	}

	// Incremental scan after reset must preserve ActiveResetID=30 -> still writes to S-c4-r30!
	writePiRoamWorkerDB(t, workerDB, nil, []piRoamFixtureEntry{{
		id: 40, convID: 4, commitSeq: 40,
		record: map[string]any{
			"kind":  "pi.user",
			"model": []any{map[string]any{"role": "user", "content": "incremental post-reset prompt", "timestamp": t0.Add(3 * time.Minute).UnixMilli()}},
		},
	}}, "")

	incReport, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         t0.Add(2 * time.Hour),
	})
	if err != nil {
		t.Fatalf("incremental post-reset scan: %v", err)
	}
	if incReport.Scanned != 1 || incReport.Events != 1 {
		t.Fatalf("expected 1 incremental post-reset event, got %+v", incReport)
	}
	var incCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = ?`, workerID+"-c4-r30").Scan(&incCount); err != nil {
		t.Fatalf("count post-reset events: %v", err)
	}
	if incCount != 2 {
		t.Fatalf("expected 2 events under %s-c4-r30, got %d", workerID, incCount)
	}
}

func TestPiRoamWorkerFailuresIsolatedAndRetryPreservesCursor(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	instanceDir := t.TempDir()
	workerID := "01a2retry-0000-7000-8000-000000000006"
	workerDB := filepath.Join(instanceDir, "workers", workerID, "store.sqlite")
	t0 := time.Date(2026, 12, 31, 16, 0, 0, 0, time.UTC)

	writePiRoamWorkerDB(t, workerDB,
		[]piRoamFixtureConv{{id: 1}},
		[]piRoamFixtureEntry{{
			id: 5, convID: 1, commitSeq: 5,
			record: map[string]any{
				"kind":  "pi.user",
				"model": []any{map[string]any{"role": "user", "content": "initial turn", "timestamp": t0.UnixMilli()}},
			},
		}},
		"",
	)

	roots := &SessionSourceRoots{PiRoam: []string{instanceDir}}
	first, err := engine.ScanSessions(context.Background(), SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: t0.Add(time.Hour)})
	if err != nil || first.Scanned != 1 || first.Events != 1 {
		t.Fatalf("initial scan failed: err=%v report=%+v", err, first)
	}

	// Backup healthy worker DB, then corrupt it for 5 consecutive ticks -> worker watermark hits gave_up
	// while conv 1's watermark (`pi-roam/<workerID>`) stays untouched!
	healthyBytes, err := os.ReadFile(workerDB)
	if err != nil {
		t.Fatalf("read healthy db: %v", err)
	}
	if err := os.WriteFile(workerDB, []byte("corrupt-not-sqlite"), 0o600); err != nil {
		t.Fatalf("corrupt db: %v", err)
	}
	for i := 0; i < sessionMaxRetry; i++ {
		r, err := engine.ScanSessions(context.Background(), SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: t0.Add(2 * time.Hour)})
		if err != nil || r.Retryable != 1 {
			t.Fatalf("corrupt tick %d: err=%v report=%+v", i, err, r)
		}
	}
	// 6th tick must hit worker-level gave_up without retrying forever.
	gaveUpReport, err := engine.ScanSessions(context.Background(), SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: t0.Add(2 * time.Hour)})
	if err != nil || gaveUpReport.GaveUp != 1 {
		t.Fatalf("expected worker gave_up on 6th tick, got err=%v report=%+v", err, gaveUpReport)
	}
	// Verify conv 1 watermark was NEVER overwritten by worker-level failures!
	convWM, found, err := loadWatermark(context.Background(), store, sessionScanJob, piRoamConvWatermarkKey(workerID, 1))
	if err != nil || !found || convWM.Status != sessionStatusOK || convWM.CursorOffset != 5 {
		t.Fatalf("conv 1 watermark was polluted by worker failures: found=%v wm=%+v err=%v", found, convWM, err)
	}

	// Now test recovery after < max retries: reset worker failure to retry_count=2, restore DB + append entry 10,
	// AND also mark conv 1 as retryable_error (simulating transient conv failure) while preserving its cursor=5.
	if err := saveWatermark(context.Background(), store, watermark{
		JobID: sessionScanJob, Key: piRoamWorkerWatermarkKey(workerID),
		Status: sessionStatusRetry, RetryCount: 2, LastError: "busy", UpdatedAt: t0.Format(time.RFC3339),
	}); err != nil {
		t.Fatalf("seed worker retry: %v", err)
	}
	if err := recordWatermarkFailure(context.Background(), store, sessionScanJob,
		piRoamConvWatermarkKey(workerID, 1), sessionStatusRetry, fmt.Errorf("transient conv read"), t0); err != nil {
		t.Fatalf("seed conv retry: %v", err)
	}
	if err := os.WriteFile(workerDB, healthyBytes, 0o600); err != nil {
		t.Fatalf("restore db: %v", err)
	}
	writePiRoamWorkerDB(t, workerDB, nil, []piRoamFixtureEntry{{
		id: 10, convID: 1, commitSeq: 10,
		record: map[string]any{
			"kind":  "pi.user",
			"model": []any{map[string]any{"role": "user", "content": "recovered turn 10", "timestamp": t0.Add(3 * time.Hour).UnixMilli()}},
		},
	}}, "")

	recovered, err := engine.ScanSessions(context.Background(), SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: t0.Add(4 * time.Hour)})
	if err != nil || recovered.Scanned != 1 || recovered.Events != 1 {
		t.Fatalf("expected clean incremental recovery, got err=%v report=%+v", err, recovered)
	}
	workerWM, _, _ := loadWatermark(context.Background(), store, sessionScanJob, piRoamWorkerWatermarkKey(workerID))
	if workerWM.Status != sessionStatusOK || workerWM.RetryCount != 0 {
		t.Fatalf("worker failure watermark should be cleared on recovery: %+v", workerWM)
	}
	// Verify the new event only covers entry 10 (not re-scanning entry 5 from 0).
	var latestBody string
	if err := store.db.QueryRow(`SELECT body FROM events WHERE session_id = ? ORDER BY rowid DESC LIMIT 1`, workerID).Scan(&latestBody); err != nil {
		t.Fatalf("query latest event: %v", err)
	}
	if !strings.Contains(latestBody, "recovered turn 10") || strings.Contains(latestBody, "initial turn") {
		t.Fatalf("retry should resume from cursor 5 without re-scanning entry 5:\n%s", latestBody)
	}
}

func TestPiRoamAtomicEventsWatermarkAndByteBudgetChunking(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	instanceDir := t.TempDir()
	workerID := "01a2chunk-0000-7000-8000-000000000007"
	workerDB := filepath.Join(instanceDir, "workers", workerID, "store.sqlite")
	t0 := time.Date(2026, 12, 31, 17, 0, 0, 0, time.UTC)

	// 12 long Chinese turns (< 25 turns/chunk limit, but > 14 KiB total >> 6 KiB sessionSnippetBytes).
	var entries []piRoamFixtureEntry
	pad := strings.Repeat("这是一段用于验证按字节预算切块的中文长回复内容", 16)
	for i := 1; i <= 12; i++ {
		entries = append(entries, piRoamFixtureEntry{
			id: int64(i), convID: 1, commitSeq: int64(i),
			record: map[string]any{
				"kind": "pi.user",
				"model": []any{map[string]any{
					"role":      "user",
					"content":   fmt.Sprintf("MARKER_TURN_%02d %s", i, pad),
					"timestamp": t0.Add(time.Duration(i) * time.Second).UnixMilli(),
				}},
			},
		})
	}
	writePiRoamWorkerDB(t, workerDB, []piRoamFixtureConv{{id: 1}}, entries, "")
	roots := &SessionSourceRoots{PiRoam: []string{instanceDir}}

	// Inject a trigger that aborts ONLY the watermark upsert inside the transaction to prove atomic rollback!
	if _, err := store.db.Exec(`CREATE TRIGGER fail_wm_once BEFORE INSERT ON watermarks
		WHEN NEW.key = '` + piRoamConvWatermarkKey(workerID, 1) + `' AND NEW.status = 'ok'
		BEGIN SELECT RAISE(ABORT, 'simulated watermark commit failure'); END;`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	failedScan, err := engine.ScanSessions(context.Background(), SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: t0.Add(time.Hour)})
	if err != nil || failedScan.Retryable != 1 {
		t.Fatalf("expected atomic failure retry, got err=%v report=%+v", err, failedScan)
	}
	var leakedEvents int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = ?`, workerID).Scan(&leakedEvents); err != nil {
		t.Fatalf("count events after rollback: %v", err)
	}
	if leakedEvents != 0 {
		t.Fatalf("expected 0 events committed on watermark failure (atomic tx), got %d", leakedEvents)
	}

	// Remove trigger, append turn 13, and re-scan: ALL 13 turns must be preserved across multiple <= 6 KiB chunks!
	if _, err := store.db.Exec(`DROP TRIGGER fail_wm_once`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
	writePiRoamWorkerDB(t, workerDB, nil, []piRoamFixtureEntry{{
		id: 13, convID: 1, commitSeq: 13,
		record: map[string]any{
			"kind": "pi.user",
			"model": []any{map[string]any{
				"role":      "user",
				"content":   "MARKER_TURN_13 最终纠正结论绝对不能被截断丢失",
				"timestamp": t0.Add(13 * time.Second).UnixMilli(),
			}},
		},
	}}, "")

	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: t0.Add(time.Hour)})
	if err != nil || report.Scanned != 1 || report.Events < 2 {
		t.Fatalf("expected multi-chunk byte-budget scan, got err=%v report=%+v", err, report)
	}
	var allBodies strings.Builder
	rows, err := store.db.Query(`SELECT body FROM events WHERE session_id = ? ORDER BY rowid ASC`, workerID)
	if err != nil {
		t.Fatalf("query chunk bodies: %v", err)
	}
	defer func() { _ = rows.Close() }()
	chunkCount := 0
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			t.Fatalf("scan body: %v", err)
		}
		if len(body) > sessionSnippetBytes {
			t.Fatalf("chunk exceeded %d bytes: got %d", sessionSnippetBytes, len(body))
		}
		chunkCount++
		allBodies.WriteString(body)
		allBodies.WriteByte('\n')
	}
	if chunkCount < 2 {
		t.Fatalf("expected >= 2 byte-budget chunks, got %d", chunkCount)
	}
	combined := allBodies.String()
	for i := 1; i <= 13; i++ {
		marker := fmt.Sprintf("MARKER_TURN_%02d", i)
		if !strings.Contains(combined, marker) {
			t.Fatalf("turn marker %s was dropped across %d chunks!", marker, chunkCount)
		}
	}
}

func TestPiRoamRemoteMachineIsolationAndServerMetaErrorDeferral(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	instanceDir := t.TempDir()
	localRepo := writeGitRepo(t, filepath.Join(t.TempDir(), "shared-name-repo"), "git@github.com:example/local-only.git")
	t0 := time.Date(2026, 12, 31, 18, 0, 0, 0, time.UTC)

	remoteWorkerID := "01a2remote-0000-7000-8000-000000000008"
	localWorkerID := "01a2local-0000-7000-8000-000000000009"
	serverDB := filepath.Join(instanceDir, "server", "store.sqlite")

	// Build server store with explicit ThisDevice table + remote machine pointing at identical localRepo path
	// + local worker whose conv 2 is marked subagent=1.
	ensureParentDir(t, serverDB)
	sdb, err := sql.Open("sqlite", serverDB)
	if err != nil {
		t.Fatalf("open server db: %v", err)
	}
	for _, stmt := range []string{
		`CREATE TABLE "pi.things.store:pi.things.things" ("thing" TEXT PRIMARY KEY, "kind" TEXT NOT NULL) STRICT, WITHOUT ROWID`,
		`CREATE TABLE "pi.sessions.store:pi.sessions.agents" ("agentThing" TEXT PRIMARY KEY, "session" TEXT NOT NULL, "location" TEXT NOT NULL) STRICT, WITHOUT ROWID`,
		`CREATE TABLE "pi.sessions.store:pi.sessions.settings" ("agentThing" TEXT NOT NULL, "conversation" TEXT NOT NULL, "session" TEXT NOT NULL, "location" TEXT NOT NULL, "name" TEXT NOT NULL DEFAULT '', PRIMARY KEY ("agentThing", "conversation")) STRICT, WITHOUT ROWID`,
		`CREATE TABLE "pi.sessions.store:pi.sessions.conversations" ("agentThing" TEXT NOT NULL, "conversation" TEXT NOT NULL, "location" TEXT NOT NULL, "subagent" INTEGER NOT NULL DEFAULT 0, PRIMARY KEY ("agentThing", "conversation")) STRICT, WITHOUT ROWID`,
	} {
		if _, err := sdb.Exec(stmt); err != nil {
			t.Fatalf("create server table: %v", err)
		}
	}
	if _, err := sdb.Exec(`INSERT INTO "pi.things.store:pi.things.things" (thing, kind) VALUES ('mac-local-id', 'pi.environments.this-device')`); err != nil {
		t.Fatalf("insert this-device: %v", err)
	}
	remoteLoc, _ := json.Marshal(map[string]any{"machine": "vps-remote-id", "folder": localRepo})
	localLoc, _ := json.Marshal(map[string]any{"machine": "mac-local-id", "folder": localRepo})
	if _, err := sdb.Exec(`INSERT INTO "pi.sessions.store:pi.sessions.agents" VALUES ('ag-remote', ?, ?), ('ag-local', ?, ?)`,
		remoteWorkerID, string(remoteLoc), localWorkerID, string(localLoc)); err != nil {
		t.Fatalf("insert agents: %v", err)
	}
	if _, err := sdb.Exec(`INSERT INTO "pi.sessions.store:pi.sessions.conversations" VALUES ('ag-local', '2', ?, 1)`, string(localLoc)); err != nil {
		t.Fatalf("insert subagent conv: %v", err)
	}
	_ = sdb.Close()

	writePiRoamWorkerDB(t, filepath.Join(instanceDir, "workers", remoteWorkerID, "store.sqlite"),
		[]piRoamFixtureConv{{id: 1}},
		[]piRoamFixtureEntry{{
			id: 1, convID: 1, commitSeq: 1,
			record: map[string]any{
				"kind":  "pi.user",
				"model": []any{map[string]any{"role": "user", "content": "remote host task", "timestamp": t0.UnixMilli()}},
			},
		}},
		localRepo, // even if binding had a path, remote machine must NOT resolve local git scope
	)
	writePiRoamWorkerDB(t, filepath.Join(instanceDir, "workers", localWorkerID, "store.sqlite"),
		[]piRoamFixtureConv{{id: 1}, {id: 2}},
		[]piRoamFixtureEntry{
			{
				id: 1, convID: 1, commitSeq: 1,
				record: map[string]any{
					"kind":  "pi.user",
					"model": []any{map[string]any{"role": "user", "content": "local main task", "timestamp": t0.UnixMilli()}},
				},
			},
			{
				id: 2, convID: 2, commitSeq: 2,
				record: map[string]any{
					"kind":  "pi.user",
					"model": []any{map[string]any{"role": "user", "content": "server marked subagent must never leak", "timestamp": t0.UnixMilli()}},
				},
			},
		},
		"",
	)

	roots := &SessionSourceRoots{PiRoam: []string{instanceDir}}

	// 1. Corrupt server/store.sqlite temporarily: scan MUST defer (Retryable) and NOT allow conv 2 subagent through!
	healthyServerBytes, err := os.ReadFile(serverDB)
	if err != nil {
		t.Fatalf("read server db: %v", err)
	}
	if err := os.WriteFile(serverDB, []byte("not-a-sqlite-db"), 0o600); err != nil {
		t.Fatalf("corrupt server db: %v", err)
	}
	deferred, err := engine.ScanSessions(context.Background(), SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: t0.Add(time.Hour)})
	if err != nil || deferred.Retryable != 2 || deferred.Events != 0 {
		t.Fatalf("corrupt server metadata must defer both workers with 0 events, got err=%v report=%+v", err, deferred)
	}

	// 2. Restore server/store.sqlite: remote worker lands in global (NOT local-only git repo!), local conv 1 lands in local-only, conv 2 subagent skipped!
	if err := os.WriteFile(serverDB, healthyServerBytes, 0o600); err != nil {
		t.Fatalf("restore server db: %v", err)
	}
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: t0.Add(time.Hour)})
	if err != nil || report.Scanned != 2 || report.Events != 2 {
		t.Fatalf("expected 2 scanned main sessions after server restore, got err=%v report=%+v", err, report)
	}
	var remoteScope, remoteCwd, localScope string
	if err := store.db.QueryRow(`SELECT scope, cwd FROM events WHERE session_id = ?`, remoteWorkerID).Scan(&remoteScope, &remoteCwd); err != nil {
		t.Fatalf("query remote event: %v", err)
	}
	if remoteScope != memoryGlobalScope || remoteCwd != "" {
		t.Fatalf("remote location leaked into local git resolution: scope=%q cwd=%q", remoteScope, remoteCwd)
	}
	if err := store.db.QueryRow(`SELECT scope FROM events WHERE session_id = ?`, localWorkerID).Scan(&localScope); err != nil {
		t.Fatalf("query local event: %v", err)
	}
	if localScope != "project:github.com/example/local-only" {
		t.Fatalf("local scope = %q, want project:github.com/example/local-only", localScope)
	}
	var subagentEvents int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = ?`, localWorkerID+"-c2").Scan(&subagentEvents); err != nil {
		t.Fatalf("count subagent events: %v", err)
	}
	if subagentEvents != 0 {
		t.Fatalf("server-marked subagent leaked into events: count=%d", subagentEvents)
	}
}

func TestPiRoamBaselinePendingRecoversWithoutReplayingHistory(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	instanceDir := t.TempDir()
	workerID := "01a2pend-0000-7000-8000-000000000010"
	workerDB := filepath.Join(instanceDir, "workers", workerID, "store.sqlite")
	t0 := time.Date(2026, 12, 31, 19, 0, 0, 0, time.UTC)

	writePiRoamWorkerDB(t, workerDB,
		[]piRoamFixtureConv{{id: 1}},
		[]piRoamFixtureEntry{
			{
				id: 1, convID: 1, commitSeq: 1,
				record: map[string]any{
					"kind":  "pi.user",
					"model": []any{map[string]any{"role": "user", "content": "ancient history turn", "timestamp": t0.UnixMilli()}},
				},
			},
			{
				id: 2, convID: 1, commitSeq: 2,
				record: map[string]any{"kind": "pi.reset", "head": "self"},
			},
		},
		"",
	)
	healthyBytes, err := os.ReadFile(workerDB)
	if err != nil {
		t.Fatalf("read worker db: %v", err)
	}
	// Make worker unreadable during first-run baseline!
	if err := os.WriteFile(workerDB, []byte("locked-or-corrupt"), 0o600); err != nil {
		t.Fatalf("corrupt worker db: %v", err)
	}

	roots := &SessionSourceRoots{PiRoam: []string{instanceDir}}
	baseReport, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:              roots,
		QuietPeriod:        0,
		BaselineOnFirstRun: true,
		Now:                t0.Add(time.Hour),
	})
	if err != nil || baseReport.Retryable != 1 || baseReport.Events != 0 {
		t.Fatalf("expected baseline_pending retryable, got err=%v report=%+v", err, baseReport)
	}

	// Restore worker DB: next scan MUST finish baseline (0 events, NO history replay!) and capture ActiveResetID=2!
	if err := os.WriteFile(workerDB, healthyBytes, 0o600); err != nil {
		t.Fatalf("restore worker db: %v", err)
	}
	recoverBase, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:              roots,
		QuietPeriod:        0,
		BaselineOnFirstRun: true,
		Now:                t0.Add(2 * time.Hour),
	})
	if err != nil || recoverBase.SkippedBaseline != 1 || recoverBase.Events != 0 {
		t.Fatalf("expected delayed baseline completion with 0 events, got err=%v report=%+v", err, recoverBase)
	}

	// Append brand new entry 3 -> scanned under S-r2 (preserving pre-baseline reset ID 2) without replaying entry 1!
	writePiRoamWorkerDB(t, workerDB, nil, []piRoamFixtureEntry{{
		id: 3, convID: 1, commitSeq: 3,
		record: map[string]any{
			"kind":  "pi.user",
			"model": []any{map[string]any{"role": "user", "content": "fresh post-baseline turn", "timestamp": t0.Add(3 * time.Hour).UnixMilli()}},
		},
	}}, "")
	nextScan, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:       roots,
		QuietPeriod: 0,
		Now:         t0.Add(4 * time.Hour),
	})
	if err != nil || nextScan.Scanned != 1 || nextScan.Events != 1 {
		t.Fatalf("expected 1 fresh post-baseline event, got err=%v report=%+v", err, nextScan)
	}
	var sid, body string
	if err := store.db.QueryRow(`SELECT session_id, body FROM events WHERE source = 'session:pi-roam'`).Scan(&sid, &body); err != nil {
		t.Fatalf("query event: %v", err)
	}
	if sid != workerID+"-r2" || !strings.Contains(body, "fresh post-baseline turn") || strings.Contains(body, "ancient history turn") {
		t.Fatalf("unexpected post-baseline event: sid=%q body=%s", sid, body)
	}
}

func TestPiRoamClosedWALAndActiveWALConcurrency(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	instanceDir := t.TempDir()
	t0 := time.Date(2026, 12, 31, 20, 0, 0, 0, time.UTC)

	// Subtest A: Cleanly closed WAL-mode database without -wal / -shm sidecars (matches parked Pi Roam workers).
	closedWorkerID := "01a2walc-0000-7000-8000-000000000011"
	closedDB := filepath.Join(instanceDir, "workers", closedWorkerID, "store.sqlite")
	writePiRoamWorkerDB(t, closedDB,
		[]piRoamFixtureConv{{id: 1}},
		[]piRoamFixtureEntry{{
			id: 1, convID: 1, commitSeq: 1,
			record: map[string]any{
				"kind":  "pi.user",
				"model": []any{map[string]any{"role": "user", "content": "closed wal turn", "timestamp": t0.UnixMilli()}},
			},
		}},
		"",
	)
	wdb, err := sql.Open("sqlite", closedDB)
	if err != nil {
		t.Fatalf("open closed wal setup: %v", err)
	}
	if _, err := wdb.Exec(`PRAGMA journal_mode=WAL; PRAGMA wal_checkpoint(TRUNCATE);`); err != nil {
		t.Fatalf("enable wal: %v", err)
	}
	_ = wdb.Close()
	_ = os.Remove(closedDB + "-wal")
	_ = os.Remove(closedDB + "-shm")

	// Subtest B: Live open WAL writer holding uncheckpointed frames in store.sqlite-wal.
	liveWorkerID := "01a2wall-0000-7000-8000-000000000012"
	liveDB := filepath.Join(instanceDir, "workers", liveWorkerID, "store.sqlite")
	writePiRoamWorkerDB(t, liveDB, []piRoamFixtureConv{{id: 1}}, nil, "")
	liveWriter, err := sql.Open("sqlite", liveDB)
	if err != nil {
		t.Fatalf("open live wal writer: %v", err)
	}
	defer func() { _ = liveWriter.Close() }()
	if _, err := liveWriter.Exec(`PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;`); err != nil {
		t.Fatalf("enable live wal: %v", err)
	}
	rec1, _ := json.Marshal(map[string]any{
		"kind":  "pi.user",
		"model": []any{map[string]any{"role": "user", "content": "uncheckpointed wal turn", "timestamp": t0.UnixMilli()}},
	})
	if _, err := liveWriter.Exec(
		`INSERT INTO "pi.harness.durable:entries" (id, conversation_id, commit_seq, record) VALUES (1, 1, 1, ?)`,
		string(rec1)); err != nil {
		t.Fatalf("insert live wal row: %v", err)
	}

	roots := &SessionSourceRoots{PiRoam: []string{instanceDir}}
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{Roots: roots, QuietPeriod: 0, Now: t0.Add(time.Hour)})
	if err != nil || report.Scanned != 2 || report.Events != 2 {
		t.Fatalf("expected both closed WAL and live WAL workers scanned, got err=%v report=%+v", err, report)
	}

	// Verify closed WAL scan created neither -wal nor -shm sidecars on disk!
	if _, err := os.Stat(closedDB + "-wal"); !os.IsNotExist(err) {
		t.Fatalf("closed WAL scan must not create -wal file")
	}
	if _, err := os.Stat(closedDB + "-shm"); !os.IsNotExist(err) {
		t.Fatalf("closed WAL scan must not create -shm file")
	}

	// Verify live writer can keep committing without SQLITE_BUSY and scan read the uncheckpointed WAL turn.
	var closedBody, liveBody string
	if err := store.db.QueryRow(`SELECT body FROM events WHERE session_id = ?`, closedWorkerID).Scan(&closedBody); err != nil {
		t.Fatalf("query closed wal event: %v", err)
	}
	if err := store.db.QueryRow(`SELECT body FROM events WHERE session_id = ?`, liveWorkerID).Scan(&liveBody); err != nil {
		t.Fatalf("query live wal event: %v", err)
	}
	if !strings.Contains(closedBody, "closed wal turn") || !strings.Contains(liveBody, "uncheckpointed wal turn") {
		t.Fatalf("unexpected WAL event bodies:\nclosed=%s\nlive=%s", closedBody, liveBody)
	}
	rec2, _ := json.Marshal(map[string]any{
		"kind":  "pi.user",
		"model": []any{map[string]any{"role": "user", "content": "second live wal turn", "timestamp": t0.Add(time.Minute).UnixMilli()}},
	})
	if _, err := liveWriter.Exec(
		`INSERT INTO "pi.harness.durable:entries" (id, conversation_id, commit_seq, record) VALUES (2, 1, 2, ?)`,
		string(rec2)); err != nil {
		t.Fatalf("live writer follow-up insert failed: %v", err)
	}
}
