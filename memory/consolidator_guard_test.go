package memory

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSessionScanBaselineSkipsExistingOnlyReadsNew(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	root := t.TempDir()
	piDir := filepath.Join(root, "pi")
	if err := os.MkdirAll(piDir, 0o755); err != nil {
		t.Fatal(err)
	}
	oldFile := filepath.Join(piDir, "old.jsonl")
	writeFixtureLine(t, oldFile, `{"type":"session","id":"old","timestamp":"2026-11-01T10:00:00Z","cwd":"/work/repo"}`+"\n"+
		`{"type":"message","timestamp":"2026-11-01T10:01:00Z","message":{"role":"user","content":"陈年旧对话"}}`+"\n")

	roots := &SessionSourceRoots{Pi: []string{piDir}}
	now := mustTime(t, "2026-11-27T12:00:00Z")
	first, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:              roots,
		Now:                now,
		QuietPeriod:        0,
		BaselineOnFirstRun: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if first.SkippedBaseline != 1 || first.Scanned != 0 || first.Events != 0 {
		t.Fatalf("first baseline scan should skip existing: %+v", first)
	}

	// Add a brand new session after baseline; only the new one should be ingested.
	newFile := filepath.Join(piDir, "new.jsonl")
	writeFixtureLine(t, newFile, `{"type":"session","id":"new","timestamp":"2026-11-27T12:10:00Z","cwd":"/work/repo"}`+"\n"+
		`{"type":"message","timestamp":"2026-11-27T12:11:00Z","message":{"role":"user","content":"新的重要决策"}}`+"\n")

	second, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:              roots,
		Now:                mustTime(t, "2026-11-27T13:00:00Z"),
		QuietPeriod:        0,
		BaselineOnFirstRun: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.Scanned != 1 || second.SkippedUnchanged != 1 || second.Events == 0 {
		t.Fatalf("second scan should only ingest new session: %+v", second)
	}
	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != second.Events {
		t.Fatalf("events count=%d want %d", count, second.Events)
	}
}

func TestSessionScanFiltersTransientPaths(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	root := t.TempDir()
	piDir := filepath.Join(root, "pi")
	if err := os.MkdirAll(piDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFixtureLine(t, filepath.Join(piDir, "tmp.jsonl"),
		`{"type":"session","id":"tmp1","timestamp":"2026-11-27T10:00:00Z","cwd":"/private/tmp/claude-501/scratchpad/agy-test"}`+"\n"+
			`{"type":"message","timestamp":"2026-11-27T10:01:00Z","message":{"role":"user","content":"测试一下音频"}}`+"\n")
	writeFixtureLine(t, filepath.Join(piDir, "real.jsonl"),
		`{"type":"session","id":"real1","timestamp":"2026-11-27T10:00:00Z","cwd":"/Users/dev/project-alpha"}`+"\n"+
			`{"type":"message","timestamp":"2026-11-27T10:01:00Z","message":{"role":"user","content":"正式项目架构决策"}}`+"\n")

	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:           &SessionSourceRoots{Pi: []string{piDir}},
		Now:             mustTime(t, "2026-11-27T12:00:00Z"),
		QuietPeriod:     0,
		FilterTransient: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if report.SkippedTransient != 1 || report.Scanned != 1 {
		t.Fatalf("expected 1 transient skipped and 1 scanned: %+v", report)
	}
	var scopes int
	if err := store.db.QueryRow(`SELECT COUNT(DISTINCT scope) FROM events`).Scan(&scopes); err != nil {
		t.Fatal(err)
	}
	if scopes != 1 {
		t.Fatalf("expected 1 non-transient scope, got %d", scopes)
	}
}

func TestConsolidateSessionOnlyDowngradesToProposalAndApplies(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	scope := "project:github.com/acme/session-only"
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, session_id, ts, body, created_at)
		VALUES ('ev_s1', 'session:codex', 'session_trace', ?, 'sess1', '2026-11-27T10:00:00Z', '排查发现必须关闭某个缓存开关', '2026-11-27T10:00:00Z')`, scope); err != nil {
		t.Fatal(err)
	}
	reply := `{"actions":[{"op":"add","scope":"` + scope + `","kind":"pitfall","title":"会话里发现的坑","content":"关闭二级缓存避免脏读","evidence_refs":["ev_s1"]}]}`
	fixture := newConsolidateFixture(t, reply)

	report, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now:  mustTime(t, "2026-11-27T12:00:00Z"),
		Chat: fixture.client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if report.Added != 0 || len(report.Proposals) != 1 {
		t.Fatalf("session-only add must become proposal, got %+v", report)
	}
	var active int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM revisions WHERE status = 'active'`).Scan(&active); err != nil {
		t.Fatal(err)
	}
	if active != 0 {
		t.Fatalf("session-only consolidation must not write directly to Head, got %d active", active)
	}
	proposals, err := engine.ListProposals("pending")
	if err != nil || len(proposals) != 1 || proposals[0].Op != "propose_add" {
		t.Fatalf("pending proposals: %+v err=%v", proposals, err)
	}
	if _, err := engine.ApplyProposal(proposals[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM revisions WHERE status = 'active' AND scope = ?`, scope).Scan(&active); err != nil {
		t.Fatal(err)
	}
	if active != 1 {
		t.Fatalf("applying propose_add should activate 1 revision, got %d", active)
	}
}

func TestConsolidateCancelCheckpointsCompletedScopes(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	scopeA := "project:github.com/acme/alpha"
	scopeB := "project:github.com/acme/beta"
	for _, row := range []struct{ id, scope string }{
		{"ev_a", scopeA},
		{"ev_b", scopeB},
	} {
		if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, ts, body, created_at)
			VALUES (?, 'cli', 'decision', ?, '2026-11-27T10:00:00Z', '决定使用单一方案', '2026-11-27T10:00:00Z')`, row.id, row.scope); err != nil {
			t.Fatal(err)
		}
	}
	reply := `{"actions":[{"op":"add","scope":"current","kind":"decision","title":"单一方案","content":"统一采用单一方案","evidence_refs":["ev"]}]}`
	fixture := newConsolidateFixture(t, reply)

	ctx, cancel := context.WithCancel(context.Background())
	var seen []string
	report, err := engine.Consolidate(ctx, ConsolidateOptions{
		Now:  mustTime(t, "2026-11-27T12:00:00Z"),
		Chat: fixture.client(),
		OnProgress: func(done, total int, scope string) {
			seen = append(seen, scope)
			if done == 2 {
				cancel()
			}
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if len(report.Scopes) != 1 || report.Scopes[0] != scopeA || report.Added != 1 {
		t.Fatalf("first scope should be saved before cancel: %+v", report)
	}
	// A subsequent run should only process scopeB and skip already-checkpointed scopeA.
	fixture2 := newConsolidateFixture(t, reply)
	report2, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now:  mustTime(t, "2026-11-27T12:05:00Z"),
		Chat: fixture2.client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report2.Scopes) != 1 || report2.Scopes[0] != scopeB || fixture2.calls != 1 {
		t.Fatalf("resumed run should only process remaining scopeB: report=%+v calls=%d", report2, fixture2.calls)
	}
}

func TestInvalidateMemoryRemovesFromHeadAndUpdatesProjection(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	scope := "project:github.com/acme/clean"
	seedMemory(t, store, "m_stale", []seedRevision{
		{id: "r_1", scope: scope, title: "过时结论", status: "active", content: "早年旧配置", from: "2026-11-27T09:00:00Z"},
	}, nil)
	if _, err := engine.projectMemory(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := engine.InvalidateMemory(context.Background(), "m_stale"); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := store.db.QueryRow(`SELECT status FROM revisions WHERE id = 'r_1'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "invalidated" {
		t.Fatalf("status=%q want invalidated", status)
	}
	if _, err := os.Stat(filepath.Join(memRoot, memoryProjectDir, memorySlug(scope)+".md")); !os.IsNotExist(err) {
		t.Fatalf("empty project projection should be removed after last memory is invalidated, stat err=%v", err)
	}
	trace, err := engine.Trace(context.Background(), "m_stale")
	if err != nil || len(trace.Revisions) != 1 || trace.Revisions[0].Status != "invalidated" {
		t.Fatalf("trace should retain invalidated revision: %+v err=%v", trace, err)
	}
}

func TestAddMemoryImmediatelyVisibleInHeadContextAndRecall(t *testing.T) {
	engine, _, _ := sessionEngine(t)
	repo := t.TempDir()
	added, err := engine.AddMemory(context.Background(), MemoryAddInput{
		Title: "FTS5 中文兜底",
		Text:  "SQLite FTS5 unicode61 不切中文，必须保留 LIKE 兜底分支",
		Kind:  "pitfall",
		Cwd:   repo,
		Files: []string{"memory_recall.go"},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Without running Consolidate, Context (SessionStart) and Recall must see it right away.
	ctxRes, err := engine.Context(repo, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ctxRes.ProjectHead, "FTS5 中文兜底") || !strings.Contains(ctxRes.ProjectHead, added.ID) {
		t.Fatalf("AddMemory should appear in ProjectHead immediately, got:\n%s", ctxRes.ProjectHead)
	}
	recallRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Cwd:   repo,
		Query: "FTS5 中文",
		Files: []string{"memory_recall.go"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(recallRes.Hits) == 0 || recallRes.Hits[0].MemoryID != added.ID {
		t.Fatalf("pitfall AddMemory should be recallable immediately, got: %+v", recallRes)
	}
}

func TestResolveMemoryScopeOpenBotAgentDefaultsToGlobal(t *testing.T) {
	engine, _, _ := sessionEngine(t)
	agentDir := filepath.Join(t.TempDir(), "OpenBot", "Agents", "agent-1234")
	if err := os.MkdirAll(agentDir, 0o755); err != nil {
		t.Fatal(err)
	}
	scope, err := engine.resolveMemoryScope(agentDir, "")
	if err != nil {
		t.Fatal(err)
	}
	if scope.Scope != memoryGlobalScope {
		t.Fatalf("OpenBot agent dir should default to global, got %+v", scope)
	}
	explicit, err := engine.resolveMemoryScope(agentDir, "project:github.com/acme/repo")
	if err != nil {
		t.Fatal(err)
	}
	if explicit.Scope != "project:github.com/acme/repo" {
		t.Fatalf("explicit scope must override OpenBot default, got %+v", explicit)
	}
}

func TestInvalidateMemoryDoesNotResurfaceInRecallOrHookCheck(t *testing.T) {
	engine, _, _ := sessionEngine(t)
	repo := t.TempDir()
	added, err := engine.AddMemory(context.Background(), MemoryAddInput{
		Title: "一次性测试记忆",
		Text:  "构造报错 unique_zombie_token_42 触发召回",
		Kind:  "pitfall",
		Cwd:   repo,
		Files: []string{"zombie.go"},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Before invalidation, both Recall and HookCheck find it.
	before, err := engine.Recall(context.Background(), MemoryRecallInput{
		Cwd:   repo,
		Query: "unique_zombie_token_42",
		Files: []string{"zombie.go"},
	})
	if err != nil || len(before.Hits) != 1 {
		t.Fatalf("expected 1 hit before invalidate, got %+v err=%v", before, err)
	}
	if err := engine.InvalidateMemory(context.Background(), added.ID); err != nil {
		t.Fatal(err)
	}
	// After invalidation, neither Recall nor HookCheck may resurface it.
	after, err := engine.Recall(context.Background(), MemoryRecallInput{
		Cwd:   repo,
		Query: "unique_zombie_token_42",
		Files: []string{"zombie.go"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Hits) != 0 {
		t.Fatalf("invalidated memory must not resurface in Recall: %+v", after.Hits)
	}
	hookRes, err := engine.HookCheck(context.Background(), HookCheckInput{
		SessionID:  "sess-invalidated",
		Cwd:        repo,
		ToolName:   "Bash",
		ErrorText:  "unique_zombie_token_42",
		Files:      []string{"zombie.go"},
		WindowSize: 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	if hookRes.ShouldInject || len(hookRes.Hits) != 0 {
		t.Fatalf("invalidated memory must not resurface in HookCheck: %+v", hookRes)
	}
}

func TestResolveClientCwdExpandsRelativeAndEmpty(t *testing.T) {
	dir := t.TempDir()
	resolvedDir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		resolvedDir = dir
	}
	orig, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chdir(orig) }()

	if got := resolveClientCwd("."); got != resolvedDir {
		t.Fatalf("resolveClientCwd(\".\")=%q want %q", got, resolvedDir)
	}
	if got := resolveClientCwd(""); got != resolvedDir {
		t.Fatalf("resolveClientCwd(\"\")=%q want %q", got, resolvedDir)
	}
}

func writeFixtureLine(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	_ = os.Chtimes(path, old, old)
}
