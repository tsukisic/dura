package memory

import (
	"context"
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
	}

	rendered, injected := renderSessionContext(result, hookContextBytes, claudeHookMaxRunes)
	if runes := utf8.RuneCountInString(rendered); runes > claudeHookMaxRunes {
		t.Fatalf("rendered runes %d exceeded claudeHookMaxRunes %d", runes, claudeHookMaxRunes)
	}
	if len(injected) != 1 || injected[0] != "research-triaxis" {
		t.Fatalf("expected primary topic research-triaxis to be injected (trimmed), got %v", injected)
	}
	if !strings.Contains(rendered, "## 章节 1") || !strings.Contains(rendered, `memory_recall(target="topics/research-triaxis.md")`) {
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
