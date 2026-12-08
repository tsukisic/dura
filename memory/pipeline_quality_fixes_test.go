package memory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"
)

func TestParseTopicMapBulletHandlesNestedParensAndHealsCorruptedColons(t *testing.T) {
	cards := []MemoryTopicCard{
		{Slug: "gateway", Title: "CapGate 网关（功能已冻结）", Preview: "origin/main v1.3.0 基线"},
		{Slug: "gopi", Title: "Dura 执行与守护层（原 gopi）", Preview: "Phase 0 租约止血"},
	}

	corrupted := strings.Join([]string{
		"# Memory Summary",
		"",
		"## User Profile",
		"- ok",
		"",
		"## User Preferences",
		"- ok",
		"",
		"## General Tips",
		"- ok",
		"",
		"## Topic Map",
		"- **gateway**（CapGate 网关（功能已冻结））：）：）：origin/main v1.3.0 基线 [topics/gateway.md]",
		"- **gopi**（Dura 执行与守护层（原 gopi））：）：）：Phase 0 租约止血 [topics/gopi.md]",
	}, "\n")

	cur := corrupted
	for i := range 5 {
		cur = syncMemorySummaryTopicMap(cur, cards)
		if strings.Contains(cur, "）：）：") {
			t.Fatalf("pass %d still contains repeated closing parens:\n%s", i+1, cur)
		}
		if !strings.Contains(cur, "- **gateway**（CapGate 网关（功能已冻结））：origin/main v1.3.0 基线 [topics/gateway.md]") {
			t.Fatalf("pass %d gateway line drifted:\n%s", i+1, cur)
		}
		if !strings.Contains(cur, "- **gopi**（Dura 执行与守护层（原 gopi））：Phase 0 租约止血 [topics/gopi.md]") {
			t.Fatalf("pass %d gopi line drifted:\n%s", i+1, cur)
		}
	}
}

func TestSectionBoardInsertsNewSectionBeforeTrailingOpenItems(t *testing.T) {
	initial := strings.Join([]string{
		"# VisLearn",
		"",
		"## 定位与状态",
		"- 正常推进",
		"",
		"## 未收口",
		"- 待继续",
		"",
		"## 指针",
		"- summaries/a.md",
	}, "\n")

	board := newSectionBoard(initial, boardConfig{
		Label:         "主题卡 vislearn",
		FallbackTitle: "# VisLearn",
		TargetBytes:   7000,
		TriggerBytes:  10000,
		HardBytes:     12000,
	})
	if _, err := board.runUpsertSection(context.Background(), `{"heading":"舞台与引擎范式","body":"- 已冻结双引擎范式"}`); err != nil {
		t.Fatalf("upsert failed: %v", err)
	}
	got := board.doc.Render()
	idxNew := strings.Index(got, "## 舞台与引擎范式")
	idxOpen := strings.Index(got, "## 未收口")
	idxPtr := strings.Index(got, "## 指针")
	if idxNew < 0 || idxOpen < 0 || idxPtr < 0 {
		t.Fatalf("missing expected headings:\n%s", got)
	}
	if idxNew >= idxOpen || idxOpen >= idxPtr {
		t.Fatalf("expected new content section before 未收口 and 指针, got:\n%s", got)
	}
}

func TestSessionScanSkipsDelegatedSubagentSessions(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	engine, store, _ := sessionEngine(t)

	piRoot := filepath.Join(t.TempDir(), "pi-sessions")
	if err := os.MkdirAll(piRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	writePiSession := func(name, firstUser string) string {
		path := filepath.Join(piRoot, name+".jsonl")
		lines := []string{
			`{"type":"session","id":"` + name + `","cwd":"/Users/example/work"}`,
			fmt.Sprintf(`{"type":"message","timestamp":"2026-12-08T10:00:00Z","message":{"role":"user","content":%q}}`, firstUser),
			`{"type":"message","timestamp":"2026-12-08T10:01:00Z","message":{"role":"assistant","content":"done"}}`,
		}
		if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		ts := time.Date(2026, 12, 8, 10, 1, 0, 0, time.UTC)
		if err := os.Chtimes(path, ts, ts); err != nil {
			t.Fatal(err)
		}
		return path
	}

	delegatedPath := writePiSession(
		"01a255ec-delegated",
		`[T3 Code: the agent in T3 thread "c21b0824-4e8a-47a7-b1f4-2180b305c070" sent this message, not the user.] Act as the research subagent.`,
	)
	writePiSession("01a255ec-human", "请帮我检查 Dura 记忆管线配置")

	roots := &SessionSourceRoots{Pi: []string{piRoot}}
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots: roots,
		Now:   time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("first scan failed: %v", err)
	}
	if report.SkippedDelegated != 1 || report.Scanned != 1 {
		t.Fatalf("expected 1 skipped_delegated and 1 scanned, got %+v", report)
	}

	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = ?`, "01a255ec-delegated").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("delegated subagent session leaked %d events", count)
	}

	// Appending additional turns to the delegated session must stay skipped_delegated.
	f, err := os.OpenFile(delegatedPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"type":"message","timestamp":"2026-12-08T10:05:00Z","message":{"role":"user","content":"follow up"}}` + "\n")
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	report2, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots: roots,
		Now:   time.Date(2026, 12, 8, 12, 30, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("second scan failed: %v", err)
	}
	if report2.SkippedDelegated != 1 || report2.Scanned != 0 {
		t.Fatalf("appended delegated session should remain skipped_delegated, got %+v", report2)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = ?`, "01a255ec-delegated").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("appended delegated subagent session leaked %d events", count)
	}
}

func TestRecallAllModePrioritizesMultiTermDecisionAndTopicCardOverWeakAnchors(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	engine, store, _ := sessionEngine(t)

	scope := "project:github.com/tsukisic/dura"
	now := "2026-12-08T14:00:00Z"

	// Populate 6 noisy single-term "Dura" pitfall anchors in the current scope.
	for i := range 6 {
		memID := fmt.Sprintf("m_noise_%d", i)
		revID := fmt.Sprintf("r_noise_%d", i)
		anchorID := fmt.Sprintf("a_noise_%d", i)
		if _, err := store.db.Exec(`INSERT INTO revisions (id, memory_id, scope, kind, title, content, status, valid_from, created_at)
			VALUES (?, ?, ?, 'pitfall', ?, ?, 'active', ?, ?)`,
			revID, memID, scope,
			fmt.Sprintf("Dura 旧构建缓存坑 #%d", i),
			fmt.Sprintf("Dura 在旧环境偶发缓存错乱 #%d", i),
			now, now); err != nil {
			t.Fatal(err)
		}
		if _, err := store.db.Exec(`INSERT INTO anchors (id, memory_id, revision_id, scope, anchor_type, signature, weight, created_at)
			VALUES (?, ?, ?, ?, 'error_symptom', ?, 1.3, ?)`,
			anchorID, memID, revID, scope,
			fmt.Sprintf("Dura old cache error %d", i), now); err != nil {
			t.Fatal(err)
		}
		if _, err := store.db.Exec(`INSERT INTO anchors_fts (anchor_id, memory_id, scope, signature, files_json)
			VALUES (?, ?, ?, ?, '')`,
			anchorID, memID, scope, fmt.Sprintf("Dura old cache error %d", i)); err != nil {
			t.Fatal(err)
		}
	}

	// Add an explicit decision matching all query terms (including "内存分节画板" via compound phrase match).
	if _, err := store.db.Exec(`INSERT INTO revisions (id, memory_id, scope, kind, title, content, status, valid_from, created_at)
		VALUES ('r_dec_board', 'm_dec_board', ?, 'decision', 'Dura Stage 2 迁移至内存分节画板与滞回预算',
		'Dura 记忆 Stage 2 改用封闭内存分节画板与锁存滞回预算，不再整篇重写。', 'active', '2026-12-08T14:53:00Z', '2026-12-08T14:53:00Z')`,
		scope); err != nil {
		t.Fatal(err)
	}

	// Add a global topic card covering Magpie + CommandCode + 订阅.
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:      "toolchain-ops",
		Title:     "本机工具链与运维",
		Scopes:    []string{memoryGlobalScope},
		UpdatedAt: "2026-12-08T14:51:00Z",
		Body:      "# 本机工具链与运维\n\n## Magpie 与模型订阅\n- Magpie 本地网关对接 CommandCode GOAT 订阅，主力模型 group/ds-flash。",
	}); err != nil {
		t.Fatal(err)
	}

	res1, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: scope,
		Query: "Dura Stage 2 内存画板 滞回预算",
		Mode:  "all",
		Limit: 5,
	})
	if err != nil {
		t.Fatalf("recall Q1 failed: %v", err)
	}
	if len(res1.Hits) == 0 || res1.Hits[0].MemoryID != "m_dec_board" {
		raw, _ := json.Marshal(res1.Hits)
		t.Fatalf("expected explicit decision m_dec_board at rank #1, got: %s", raw)
	}

	res2, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: scope,
		Query: "Magpie CommandCode 订阅",
		Mode:  "all",
		Limit: 5,
	})
	if err != nil {
		t.Fatalf("recall Q2 failed: %v", err)
	}
	foundCard := false
	for i, hit := range res2.Hits {
		if hit.MemoryID == "topics/toolchain-ops.md" && i < 2 {
			foundCard = true
			break
		}
	}
	if !foundCard {
		raw, _ := json.Marshal(res2.Hits)
		t.Fatalf("expected topics/toolchain-ops.md in top 2, got: %s", raw)
	}
}

func TestClaudeSessionStartTrimsPrimaryTopicInsteadOfDroppingToZero(t *testing.T) {
	summary := "# Memory Summary\n\n## User Profile\n" + strings.Repeat("这是常驻全局记忆总览文本用于测试预算边界。", 220) + "\n"
	var cardBody strings.Builder
	cardBody.WriteString("# TriAxis 研究主线\n\n")
	for i := 1; i <= 5; i++ {
		fmt.Fprintf(&cardBody, "## 章节 %d\n", i)
		cardBody.WriteString(strings.Repeat(fmt.Sprintf("- 第 %d 节核心实验结论与方法细节，完整记录用于长期复用与跨会话回溯。\n", i), 38))
		cardBody.WriteString("\n")
	}
	result := MemoryContextResult{
		Scope:         "project:dir:/Users/example/xyt",
		Cwd:           "/Users/example/xyt",
		MemorySummary: summary,
		Topics: []MemoryTopicCard{
			{Slug: "research-triaxis", Title: "TriAxis 研究主线", ReadKey: "topics/research-triaxis.md", Relation: "primary", Body: cardBody.String()},
			{Slug: "toolchain-ops", Title: "工具链", ReadKey: "topics/toolchain-ops.md", Relation: "related", Body: "# 工具链\n" + strings.Repeat("补充说明。", 500)},
		},
		ProjectHead: "# head\n\n## item\n- detail",
	}

	rendered, injected := renderSessionContext(result, hookContextBytes, claudeHookMaxRunes)
	if runes := utf8.RuneCountInString(rendered); runes > claudeHookMaxRunes {
		t.Fatalf("rendered runes %d exceeded claudeHookMaxRunes %d", runes, claudeHookMaxRunes)
	}
	if len(injected) != 1 || injected[0] != "research-triaxis" {
		t.Fatalf("expected primary topic research-triaxis to be injected (trimmed), got %v", injected)
	}
	if !strings.Contains(rendered, "## 章节 1") || !strings.Contains(rendered, `memory_trace(target="topics/research-triaxis.md")`) {
		t.Fatalf("expected trimmed primary topic with trace pointer, got:\n%s", rendered)
	}
	if !strings.Contains(rendered, "topics/toolchain-ops.md") {
		t.Fatalf("expected omitted related topic note not to be swallowed, got:\n%s", rendered)
	}
}

func TestSelectContextTopicsPreservesDeclaredRelatedOrder(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	engine, _, _ := sessionEngine(t)
	cards := []MemoryTopicCard{
		{Slug: "gateway", Title: "CapGate", Scopes: []string{"project:github.com/tsukisic/capgate"}, Related: []string{"gopi", "control"}, UpdatedAt: "2026-12-08T10:00:00Z", Body: "# gateway"},
		{Slug: "control", Title: "Control", Scopes: []string{"project:github.com/tsukisic/control"}, UpdatedAt: "2026-12-08T10:00:00Z", Body: "# control"},
		{Slug: "gopi", Title: "Dura", Scopes: []string{"project:github.com/tsukisic/dura"}, UpdatedAt: "2026-12-08T10:00:00Z", Body: "# gopi"},
	}
	for _, c := range cards {
		if _, err := engine.writeTopicCard(c); err != nil {
			t.Fatal(err)
		}
	}
	selected, primaryCount, err := engine.SelectContextTopicsWithMeta("project:github.com/tsukisic/capgate", "", 3)
	if err != nil {
		t.Fatal(err)
	}
	if primaryCount != 1 || len(selected) != 3 {
		t.Fatalf("unexpected selection count: primary=%d selected=%+v", primaryCount, selected)
	}
	if selected[0].Slug != "gateway" || selected[1].Slug != "gopi" || selected[2].Slug != "control" {
		t.Fatalf("expected declared related order [gateway gopi control], got [%s %s %s]",
			selected[0].Slug, selected[1].Slug, selected[2].Slug)
	}
}

func TestResolveMemoryScopeMapsUserHomeToGlobal(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	engine, _, _ := sessionEngine(t)

	homeScope, err := engine.resolveMemoryScope(home, "")
	if err != nil {
		t.Fatal(err)
	}
	if homeScope.Scope != memoryGlobalScope || homeScope.Origin != "user-home" {
		t.Fatalf("expected HOME to map to global/user-home, got %+v", homeScope)
	}

	subDir := filepath.Join(home, "my-scratch-project")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	subScope, err := engine.resolveMemoryScope(subDir, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(subScope.Scope, "project:dir:") {
		t.Fatalf("expected child directory under HOME to stay project:dir:..., got %+v", subScope)
	}
}

func TestTruncateMarkdownByHeadingDoesNotLeaveOrphanHeading(t *testing.T) {
	doc := strings.Join([]string{
		"# project:github.com/tsukisic/dura",
		"",
		"## 第一条重要记录",
		"- 完整正文内容 A",
		"",
		"## 第二条标题很长且正文会超出限制",
		"- " + strings.Repeat("超长正文", 60),
	}, "\n")

	trimmed := truncateMarkdownByHeading(doc, 120)
	if !strings.Contains(trimmed, "## 第一条重要记录") || !strings.Contains(trimmed, "完整正文内容 A") {
		t.Fatalf("expected first complete entry to remain, got:\n%s", trimmed)
	}
	if strings.Contains(trimmed, "## 第二条标题很长") {
		t.Fatalf("should not leave orphaned second heading without its body:\n%s", trimmed)
	}
}

func TestSnapshotStage2StateCancelsWhileLockHeld(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	engine, _, memRoot := sessionEngine(t)

	topicsDir := filepath.Join(memRoot, filepath.FromSlash(memoryTopicsDir))
	if err := os.MkdirAll(topicsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	lockPath := filepath.Join(topicsDir, ".lifecycle.lock")
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
	}()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatalf("hold external flock: %v", err)
	}

	// 1. Cross-process / external flock held: snapshotStage2State must abort on deadline.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = engine.snapshotStage2State(ctx)
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded while flock held, got %v (elapsed=%s)", err, elapsed)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("snapshotStage2State took too long to cancel: %s", elapsed)
	}

	// 2. In-process topicMu held: acquireTopicLifecycleLock must also honor cancellation.
	engine.topicMu.Lock()
	defer engine.topicMu.Unlock()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel2()
	if _, err := engine.acquireTopicLifecycleLock(ctx2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded while topicMu held, got %v", err)
	}
}
