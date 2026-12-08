package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestStage2ThinCoreTopicCardsAndSelectiveWorkspaceLoading(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)

	// Seed two Stage 1 summaries from distinct domains (gopi + triaxis).
	if err := os.MkdirAll(filepath.Join(memRoot, memorySummariesDir), 0o700); err != nil {
		t.Fatal(err)
	}
	sumGopi := "---\nsession_id: s-gopi\nagent: antigravity\ndomain: project\nscope: project:github.com/tsukisic/dura\ntopic: gopi 架构定位\nupdated_at: \"2026-11-28T10:00:00Z\"\n---\n\n# gopi 架构定位\n\ngopi 坚持单机瘦 Harness，文件写走 file-journal。\n"
	sumSTL := "---\nsession_id: s-stl\nagent: antigravity\ndomain: project\nscope: project:dir:/home/yangxi/workspace_research/stl\ntopic: TriAxis SEVIR 消融\nupdated_at: \"2026-11-28T10:05:00Z\"\n---\n\n# TriAxis SEVIR 消融\n\n推进三条机制消融与 MeteoNet SE 泛化。\n"
	if err := os.WriteFile(filepath.Join(memRoot, memorySummariesDir, "2026-11-28-antigravity-sgopi-gopi.md"), []byte(sumGopi), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(memRoot, memorySummariesDir, "2026-11-28-antigravity-sstl-triaxis.md"), []byte(sumSTL), 0o600); err != nil {
		t.Fatal(err)
	}

	// Pre-seed gateway card with always=false so gopi can link to it as related.
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:      "gateway",
		Title:     "Gateway AI 网关",
		Scopes:    []string{"project:github.com/tsukisic/gateway"},
		Related:   []string{"gopi"},
		UpdatedAt: "2026-11-28T09:00:00Z",
		Body:      "# Gateway AI 网关\n\n- v1.3.0 功能已冻结，首段输出前才换上游。",
	}); err != nil {
		t.Fatal(err)
	}

	var planCalls, topicCalls, summaryCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		sys, user := req.Messages[0].Content, req.Messages[1].Content
		switch {
		case strings.Contains(sys, "Stage 2A"):
			planCalls.Add(1)
			reply := `{
  "update_summary": true,
  "summary_notes": "建立全局总览并更新两张主题卡",
  "topic_updates": [
    {
      "slug": "gopi",
      "title": "gopi 执行引擎",
      "scopes": ["project:github.com/tsukisic/dura"],
      "related": ["gateway", "nonexistent-ghost"],
      "source_files": ["summaries/2026-11-28-antigravity-sgopi-gopi.md"],
      "notes": "记录单机瘦 Harness 定位"
    },
    {
      "slug": "research-triaxis",
      "title": "TriAxis 气象外推科研",
      "scopes": ["workspace_research/stl"],
      "related": [],
      "source_files": ["summaries/2026-11-28-antigravity-sstl-triaxis.md"],
      "notes": "记录消融与 MeteoNet"
    }
  ]
}`
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": reply}}},
			})
		case strings.Contains(sys, "Stage 2B") && strings.Contains(user, "主题 slug：gopi"):
			topicCalls.Add(1)
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "定位", "body": "- 定位单机 durable agent harness，文件写走 file-journal 原子回滚。\n- 指针：summaries/2026-11-28-antigravity-sgopi-gopi.md"}},
				testToolCallSpec{Name: "finish"},
			)
		case strings.Contains(sys, "Stage 2B") && strings.Contains(user, "主题 slug：research-triaxis"):
			topicCalls.Add(1)
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "主线", "body": "- SEVIR 雷达外推三条机制消融 + MeteoNet SE 泛化。\n- 指针：summaries/2026-11-28-antigravity-sstl-triaxis.md"}},
				testToolCallSpec{Name: "finish"},
			)
		case strings.Contains(sys, "Stage 2C"):
			summaryCalls.Add(1)
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Profile", "body": "- akane，28 届求职者。"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Preferences", "body": "- 要求一手证据。"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": "- 排查问题先看真实运行二进制。"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "Topic Map", "body": "- **gateway**（Gateway AI 网关）：v1.3.0 冻结 [topics/gateway.md]\n- **gopi**（gopi 执行引擎）：单机瘦 Harness [topics/gopi.md]\n- **research-triaxis**（TriAxis 科研）：SEVIR 消融推进中 [topics/research-triaxis.md]"}},
				testToolCallSpec{Name: "finish"},
			)
		default:
			t.Errorf("unexpected prompt:\nsys=%s\nuser=%s", sys, user)
			http.Error(w, "unexpected", http.StatusInternalServerError)
		}
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")

	updated, topicsWritten, calls, err := engine.runStage2MemorySummaryPass(context.Background(), client, mustTime(t, "2026-11-28T12:00:00Z"), false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !updated || len(topicsWritten) != 2 || calls != 4 || planCalls.Load() != 1 || topicCalls.Load() != 2 || summaryCalls.Load() != 1 {
		t.Fatalf("unexpected stage2 run: updated=%v topics=%v calls=%d plan=%d topic=%d summary=%d",
			updated, topicsWritten, calls, planCalls.Load(), topicCalls.Load(), summaryCalls.Load())
	}

	// Verify nonexistent related slug was stripped when writing gopi.md.
	allTopics, err := engine.ListTopicCards()
	if err != nil {
		t.Fatal(err)
	}
	bySlug := topicCardsBySlug(allTopics)
	if len(bySlug["gopi"].Related) != 1 || bySlug["gopi"].Related[0] != "gateway" {
		t.Fatalf("expected ghost related stripped, got %+v", bySlug["gopi"].Related)
	}

	// 1. In gopi workspace: should load gopi (primary) + gateway (related), NEVER research-triaxis!
	gopiCtx, err := engine.Context(t.TempDir(), "project:github.com/tsukisic/dura")
	if err != nil {
		t.Fatal(err)
	}
	if len(gopiCtx.Topics) != 2 || gopiCtx.Topics[0].Slug != "gopi" || gopiCtx.Topics[0].Relation != "primary" ||
		gopiCtx.Topics[1].Slug != "gateway" || gopiCtx.Topics[1].Relation != "related" {
		t.Fatalf("gopi selective loading wrong: %+v", gopiCtx.Topics)
	}
	gopiRendered := hookSessionContext(gopiCtx)
	if !strings.Contains(gopiRendered, "file-journal") || !strings.Contains(gopiRendered, "首段输出前才换上游") {
		t.Fatalf("gopi rendered missing primary/related topic:\n%s", gopiRendered)
	}
	if strings.Contains(gopiRendered, "SEVIR 雷达外推三条机制消融") {
		t.Fatalf("gopi rendered leaked research-triaxis body:\n%s", gopiRendered)
	}

	// 2. In STL workspace: should load ONLY research-triaxis, NEVER gateway/gopi!
	stlCtx, err := engine.Context(t.TempDir(), "project:dir:/home/yangxi/workspace_research/stl")
	if err != nil {
		t.Fatal(err)
	}
	if len(stlCtx.Topics) != 1 || stlCtx.Topics[0].Slug != "research-triaxis" {
		t.Fatalf("stl selective loading wrong: %+v", stlCtx.Topics)
	}
	stlRendered := hookSessionContext(stlCtx)
	if !strings.Contains(stlRendered, "SEVIR 雷达外推三条机制消融") || strings.Contains(stlRendered, "file-journal") {
		t.Fatalf("stl rendered isolation failed:\n%s", stlRendered)
	}

	// 3. In global workspace: no arbitrary project card expanded, thin core Topic Map stays intact.
	globalCtx, err := engine.Context(t.TempDir(), "global")
	if err != nil {
		t.Fatal(err)
	}
	if len(globalCtx.Topics) != 0 || !strings.Contains(globalCtx.MemorySummary, "## Topic Map") {
		t.Fatalf("global context should stay thin: topics=%d summary=%q", len(globalCtx.Topics), globalCtx.MemorySummary)
	}

	// 4. Whitelisted Read() opens both "topics" index and "topics/<slug>.md", and rejects traversal.
	idxRead, err := engine.Read("topics")
	if err != nil || !strings.Contains(idxRead.Content, "topics/research-triaxis.md") {
		t.Fatalf("Read(topics) failed: %+v err=%v", idxRead, err)
	}
	cardRead, err := engine.Read("topics/research-triaxis.md")
	if err != nil || !strings.Contains(cardRead.Content, "MeteoNet SE") {
		t.Fatalf("Read(topics/research-triaxis.md) failed: %+v err=%v", cardRead, err)
	}
	if _, err := engine.Read("topics/../profile.md"); err == nil {
		t.Fatal("expected traversal rejection for topics/../profile.md")
	}

	// 5. Cross-domain Recall(mode="all") finds topic cards from another workspace.
	rec, err := engine.Recall(context.Background(), MemoryRecallInput{
		Cwd:   t.TempDir(),
		Query: "MeteoNet SE",
		Mode:  "all",
	})
	if err != nil || len(rec.Hits) == 0 || rec.Hits[0].HeadStatus != "topic" {
		t.Fatalf("cross-domain recall missed topic card: %+v err=%v", rec, err)
	}

	// 6. Watermark status is ok with zero error.
	wm, ok, err := loadWatermark(store, stage2SummaryJob, stage2SummaryKey)
	if err != nil || !ok || wm.Status != sessionStatusOK || wm.LastError != "" {
		t.Fatalf("unexpected stage2 watermark: ok=%v wm=%+v err=%v", ok, wm, err)
	}
}

func TestStage2NeverSilentlyTruncatesOverHardBudget(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	existingPath := filepath.Join(memRoot, memorySummaryFile)
	existingContent := "# Memory Summary\n\n## User Profile\n- 原有完整薄核不可被静默截断。\n\n## User Preferences\n- ok\n\n## General Tips\n- ok\n\n## Topic Map\n- ok\n"
	if err := os.MkdirAll(filepath.Dir(existingPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(existingPath, []byte(existingContent), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, ts, body, created_at)
		VALUES ('ev_over', 'cli', 'fact', 'global', '2026-11-28T10:00:00Z', '新增一条记忆触发整理', '2026-11-28T10:00:00Z')`); err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	oversizedBody := strings.Repeat("- 这是一条非常长且模型拒绝压缩掉的历史条目用来测试硬上限拦截。\n", 260)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		calls.Add(1)
		if strings.Contains(req.Messages[0].Content, "Stage 2A") {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{
					"role":    "assistant",
					"content": `{"update_summary":true,"summary_notes":"写入超限内容","topic_updates":[]}`,
				}}},
			})
			return
		}
		// Keep writing an oversized (>12KB) section and trying to finish without shrinking.
		writeBoardToolCallsSSE(w,
			testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": oversizedBody}},
			testToolCallSpec{Name: "finish"},
		)
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")

	updated, _, err := engine.runStage2MemorySummary(context.Background(), client, mustTime(t, "2026-11-28T12:00:00Z"), nil)
	if err == nil || updated {
		t.Fatalf("expected hard-budget error instead of silent truncation, got updated=%v err=%v", updated, err)
	}
	if calls.Load() != 1+boardDefaultMaxSteps { // 1 plan + MaxSteps board rejections
		t.Fatalf("expected %d calls (1 plan + %d board steps), got %d", 1+boardDefaultMaxSteps, boardDefaultMaxSteps, calls.Load())
	}
	data, err := os.ReadFile(existingPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != existingContent {
		t.Fatalf("over-budget run overwrote existing summary: len=%d", len(data))
	}
	wm, ok, err := loadWatermark(store, stage2SummaryJob, stage2SummaryKey)
	if err != nil || !ok || wm.Status != "error" || wm.CursorTS != "" || !strings.Contains(wm.LastError, "超出硬上限") {
		t.Fatalf("expected error watermark without advancing cursor, got ok=%v wm=%+v err=%v", ok, wm, err)
	}
}

func TestStage1MisplacedCwdRoutesLessonToTopicScopeNotWrongRepo(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:      "job-dsa",
		Title:     "求职与刷题",
		Scopes:    []string{"project:github.com/tsukisic/obsidian_lib"},
		UpdatedAt: "2026-11-28T09:00:00Z",
		Body:      "# 求职与刷题\n\n- Go 刷题归档在 obsidian_lib。",
	}); err != nil {
		t.Fatal(err)
	}
	// User chatted about Go ACM bufio inside MediaCrawler directory.
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, cwd, session_id, ts, body, created_at)
		VALUES ('ev_wrong_cwd', 'session:antigravity', 'session_trace', 'project:github.com/NanmiCoder/MediaCrawler',
		'/Users/akane/toolrepos/MediaCrawler', 'sess-dsa-wrong-cwd', '2026-11-28T11:00:00Z',
		'在 MediaCrawler 目录下顺手问了 Go ACM 输入输出模板，决定用 bufio.NewReader + Fscan', '2026-11-28T11:00:00Z')`); err != nil {
		t.Fatal(err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reply := `{
  "skip": false,
  "topic": "Go ACM 输入输出模板",
  "topic_slug": "job-dsa",
  "belongs_to_cwd": false,
  "domain": "learning",
  "summary": "Go ACM 刷题统一使用 bufio.NewReader + Fscan。",
  "reusable_knowledge": ["Go ACM 避免裸用 fmt.Scan"],
  "failures_and_lessons": [{"title": "Go 裸用 fmt.Scan 导致 TLE", "symptom": "fmt.Scan ACM 超时", "lesson": "使用 bufio.NewReader + Fscan"}],
  "user_signals": []
}`
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": reply}}},
		})
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")

	_, _, added, _, err := engine.runStage1SessionSummaries(context.Background(), client, mustTime(t, "2026-11-28T12:00:00Z"), nil)
	if err != nil || added != 1 {
		t.Fatalf("stage1 run failed: added=%d err=%v", added, err)
	}
	var savedScope string
	if err := store.db.QueryRow(`SELECT scope FROM revisions ORDER BY created_at DESC LIMIT 1`).Scan(&savedScope); err != nil {
		t.Fatal(err)
	}
	if savedScope != "project:github.com/tsukisic/obsidian_lib" {
		t.Fatalf("misplaced-cwd lesson landed in %q, want obsidian_lib topic scope", savedScope)
	}
}

func TestHookSessionContextAdmitsWholeBlocksWithoutMidCardTruncation(t *testing.T) {
	bigCardA := MemoryTopicCard{
		Slug:     "gopi",
		Title:    "gopi 执行引擎",
		ReadKey:  "topics/gopi.md",
		Relation: "primary",
		Body:     "# gopi\n\n" + strings.Repeat("- gopi 核心设计条目。\n", 280),
	}
	bigCardB := MemoryTopicCard{
		Slug:     "gateway",
		Title:    "Gateway AI 网关",
		ReadKey:  "topics/gateway.md",
		Relation: "related",
		Body:     "# gateway\n\n" + strings.Repeat("- gateway 关联设计条目。\n", 450),
	}
	res := MemoryContextResult{
		Scope:         "project:github.com/tsukisic/dura",
		Cwd:           "/Users/akane/project/gopi",
		MemorySummary: "# Memory Summary\n\n## User Profile\n- akane\n\n## User Preferences\n- ok\n\n## General Tips\n- ok\n\n## Topic Map\n" + strings.Repeat("- 主题条目说明。\n", 260),
		Topics:        []MemoryTopicCard{bigCardA, bigCardB},
	}
	out := hookSessionContext(res)
	if len(out) > hookContextBytes {
		t.Fatalf("hookSessionContext exceeded hookContextBytes: %d > %d", len(out), hookContextBytes)
	}
	if !strings.HasSuffix(out, "</control-memory>") {
		t.Fatalf("hookSessionContext truncated closing tag")
	}
	if !strings.Contains(out, "topics/gopi.md") {
		t.Fatalf("expected primary card gopi admitted")
	}
	if !strings.Contains(out, "其余关联主题卡按需用 memory_trace 读取：topics/gateway.md") {
		t.Fatalf("expected over-budget related card omitted cleanly with pointer, got tail:\n%s", out[max(0, len(out)-400):])
	}
}

func TestNormalizeStage2TopicUpdatesEnforcesMaxTopicsCap(t *testing.T) {
	existing := make(map[string]MemoryTopicCard)
	for i := 0; i < memoryMaxTopics-1; i++ {
		slug := "topic-" + string(rune('a'+i))
		existing[slug] = MemoryTopicCard{Slug: slug, Title: slug}
	}
	raw := []stage2TopicUpdate{
		{Slug: "topic-a", Title: "Update Existing"},
		{Slug: "new-one", Title: "Allowed Slot 10"},
		{Slug: "new-two", Title: "Rejected Slot 11"},
	}
	got := normalizeStage2TopicUpdates(raw, existing, memoryMaxTopics)
	if len(got) != 2 || got[0].Slug != "topic-a" || got[1].Slug != "new-one" {
		t.Fatalf("max topics cap not enforced: %+v", got)
	}
}

func TestWatcherEvidenceIncludesMatchingPrimaryTopicCard(t *testing.T) {
	engine, _, _ := sessionEngine(t)
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:      "gateway",
		Title:     "Gateway AI 网关",
		Scopes:    []string{"project:github.com/tsukisic/gateway"},
		UpdatedAt: "2026-11-28T10:00:00Z",
		Body:      "# Gateway AI 网关\n\n- PR #88 已经转 ready，等待合并。",
	}); err != nil {
		t.Fatal(err)
	}
	check := &watcherCheck{engine: engine}
	head, _, err := check.evidence("project:github.com/tsukisic/gateway")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(head, "PR #88 已经转 ready") {
		t.Fatalf("watcher evidence missing matching topic card:\n%s", head)
	}
}

func TestStage2PaginationConsumesAllSameSecondSummariesAndExplicitEvents(t *testing.T) {
	engine, store, memRoot := sessionEngine(t)
	sumDir := filepath.Join(memRoot, memorySummariesDir)
	if err := os.MkdirAll(sumDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// 20 summaries sharing the exact same updated_at second (exceeding stage2MaxFiles=15).
	for i := 1; i <= 20; i++ {
		name := filepath.Join(sumDir, "2026-11-28-antigravity-s"+strings.Repeat("0", 2-len(itoa2(i)))+itoa2(i)+".md")
		body := "---\nsession_id: s-" + itoa2(i) + "\nagent: antigravity\ndomain: project\nscope: global\ntopic: t-" + itoa2(i) + "\nupdated_at: \"2026-11-28T10:00:00Z\"\n---\n\n# t-" + itoa2(i) + "\n\n内容 " + itoa2(i) + "\n"
		if err := os.WriteFile(name, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// 31 explicit events sharing the same timestamp (exceeding stage2MaxExplicit=30).
	for i := 1; i <= 31; i++ {
		id := "ev_" + strings.Repeat("0", 2-len(itoa2(i))) + itoa2(i)
		if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, ts, body, created_at)
			VALUES (?, 'cli', 'fact', 'global', '2026-11-28T10:00:00Z', '显式事实', '2026-11-28T10:00:00Z')`, id); err != nil {
			t.Fatal(err)
		}
	}

	var seenPrompts []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if strings.Contains(req.Messages[0].Content, "Stage 2A") {
			if len(req.Messages) >= 2 {
				seenPrompts = append(seenPrompts, req.Messages[1].Content)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{
					"role":    "assistant",
					"content": `{"update_summary":true,"summary_notes":"增量吸收","topic_updates":[]}`,
				}}},
			})
			return
		}
		writeBoardToolCallsSSE(w,
			testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Profile", "body": "- ok"}},
			testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Preferences", "body": "- ok"}},
			testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": "- ok"}},
			testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "Topic Map", "body": ""}},
			testToolCallSpec{Name: "finish"},
		)
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")

	// Pass 1 consumes first 15 summaries + first 30 explicit events.
	updated1, _, _, err := engine.runStage2MemorySummaryPass(context.Background(), client, mustTime(t, "2026-11-28T10:05:00Z"), false, nil)
	if err != nil || !updated1 {
		t.Fatalf("pass 1 failed: updated=%v err=%v", updated1, err)
	}
	// Pass 2 must consume the remaining 5 summaries + 31st explicit event!
	updated2, _, _, err := engine.runStage2MemorySummaryPass(context.Background(), client, mustTime(t, "2026-11-28T10:06:00Z"), false, nil)
	if err != nil || !updated2 {
		t.Fatalf("pass 2 failed to pick up queued tail: updated=%v err=%v", updated2, err)
	}
	if !strings.Contains(seenPrompts[1], "s20.md") || !strings.Contains(seenPrompts[1], "id=ev_31") {
		t.Fatalf("pass 2 did not receive queued summary s20 and explicit ev_31")
	}
	// Pass 3 must now be idle (0 calls).
	updated3, _, calls3, err := engine.runStage2MemorySummaryPass(context.Background(), client, mustTime(t, "2026-11-28T10:07:00Z"), false, nil)
	if err != nil || updated3 || calls3 != 0 {
		t.Fatalf("pass 3 should be idle: updated=%v calls=%d err=%v", updated3, calls3, err)
	}
}

func itoa2(n int) string {
	if n < 10 {
		return string(rune('0' + n))
	}
	return string([]rune{rune('0' + n/10), rune('0' + n%10)})
}

func TestBrokenJSONIsRejectedInStage1AndStage2(t *testing.T) {
	// Stage 2: broken JSON whose string value contains the 4 headings must NOT pass markdown fallback.
	broken := `{"memory_summary":"# Memory Summary\n\n## User Profile\n- a\n\n## User Preferences\n- b\n\n## General Tips\n- c\n\n## Topic Map\n- d","topic_updates":[{"slug":"gopi"`
	if _, err := parseStage2PlanReply(broken); err == nil {
		t.Fatalf("broken JSON with 4 headings must be rejected, not fall back to markdown")
	}

	// Stage 1: invalid JSON must return error and NOT mark watermark ok.
	engine, store, _ := sessionEngine(t)
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, session_id, ts, body, created_at)
		VALUES ('ev_bad_s1', 'session:antigravity', 'session_trace', 'global', 'sess-bad', '2026-11-28T11:00:00Z', '讨论重要架构', '2026-11-28T11:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": "not json at all"}}},
		})
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")
	if _, _, _, _, err := engine.runStage1SessionSummaries(context.Background(), client, mustTime(t, "2026-11-28T12:00:00Z"), nil); err == nil {
		t.Fatal("expected error for non-JSON Stage 1 reply")
	}
	if wm, ok, err := loadWatermark(store, stage1SummaryJob, "antigravity/sess-bad"); err != nil || ok {
		t.Fatalf("broken Stage 1 reply must not advance watermark: ok=%v wm=%+v err=%v", ok, wm, err)
	}
}

func TestStage1SupersedesMigratesMisplacedLessonScope(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:      "job-dsa",
		Title:     "求职与刷题",
		Scopes:    []string{"project:github.com/tsukisic/obsidian_lib"},
		UpdatedAt: "2026-11-28T09:00:00Z",
		Body:      "# 求职与刷题\n\n- Go 刷题。",
	}); err != nil {
		t.Fatal(err)
	}
	// Historical polluted pitfall currently sitting in MediaCrawler.
	seedMemory(t, store, "m_fmt_scan", []seedRevision{
		{id: "r_old", scope: "project:github.com/NanmiCoder/MediaCrawler", title: "fmt.Scan 超时", status: "active",
			content: "不要裸用 fmt.Scan", from: "2026-11-27T10:00:00Z"},
	}, nil)
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, session_id, ts, body, created_at)
		VALUES ('ev_mig', 'session:antigravity', 'session_trace', 'project:github.com/NanmiCoder/MediaCrawler',
		'sess-mig', '2026-11-28T11:00:00Z', '继续讨论 Go ACM 输入输出模板', '2026-11-28T11:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reply := `{
  "skip": false,
  "topic": "Go ACM 模板修订",
  "topic_slug": "job-dsa",
  "belongs_to_cwd": false,
  "domain": "learning",
  "summary": "更新 Go ACM 模板并归到刷题主题。",
  "reusable_knowledge": [],
  "failures_and_lessons": [{"title":"Go ACM 模板","symptom":"fmt.Scan 超时","lesson":"统一用 bufio.NewReader + Fscan","supersedes":"m_fmt_scan"}],
  "user_signals": []
}`
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": reply}}},
		})
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")
	if _, _, added, _, err := engine.runStage1SessionSummaries(context.Background(), client, mustTime(t, "2026-11-28T12:00:00Z"), nil); err != nil || added != 1 {
		t.Fatalf("stage1 supersedes migrate failed: added=%d err=%v", added, err)
	}
	var newScope string
	if err := store.db.QueryRow(`SELECT scope FROM revisions WHERE memory_id = 'm_fmt_scan' AND status = 'active'`).Scan(&newScope); err != nil {
		t.Fatal(err)
	}
	if newScope != "project:github.com/tsukisic/obsidian_lib" {
		t.Fatalf("superseded lesson stayed in %q, want obsidian_lib", newScope)
	}
}

func TestSelectContextTopicsRespectsDeclaredRelatedPriorityAndReadFragments(t *testing.T) {
	engine, _, memRoot := sessionEngine(t)
	cards := []MemoryTopicCard{
		{Slug: "job-dsa", Title: "求职与刷题", Scopes: []string{"project:github.com/tsukisic/obsidian_lib"}, Related: []string{"gateway", "gopi", "control"}, UpdatedAt: "2026-11-28T10:00:00Z", Body: "# job-dsa"},
		{Slug: "life-writing", Title: "诗歌", Scopes: []string{"project:github.com/tsukisic/obsidian_lib"}, Related: nil, UpdatedAt: "2026-11-28T10:00:00Z", Body: "# life"},
		{Slug: "control", Title: "Control", Scopes: []string{"project:github.com/tsukisic/control"}, UpdatedAt: "2026-11-28T10:00:00Z", Body: "# control"},
		{Slug: "gateway", Title: "Gateway", Scopes: []string{"project:github.com/tsukisic/gateway"}, UpdatedAt: "2026-11-28T10:00:00Z", Body: "# gateway"},
		{Slug: "gopi", Title: "GoPi", Scopes: []string{"project:github.com/tsukisic/dura"}, UpdatedAt: "2026-11-28T10:00:00Z", Body: "# gopi"},
	}
	for _, c := range cards {
		if _, err := engine.writeTopicCard(c); err != nil {
			t.Fatal(err)
		}
	}
	selected, err := engine.SelectContextTopics("project:github.com/tsukisic/obsidian_lib", "", 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(selected) != 3 || selected[2].Slug != "gateway" {
		t.Fatalf("expected declared first related card 'gateway' to win slot 3, got %+v", selected)
	}

	// Verify daily/#fragment pointer resolves cleanly.
	dailyPath := filepath.Join(memRoot, "daily", "2026-11-27.md")
	if err := os.MkdirAll(filepath.Dir(dailyPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dailyPath, []byte("# 2026-11-27\n- entry\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	res, err := engine.Read("daily/2026-11-27.md#m_71a4e4d74bbf55ea")
	if err != nil || !strings.Contains(res.Content, "entry") {
		t.Fatalf("Read with #fragment failed: %+v err=%v", res, err)
	}
}

func TestStage2ActivityDigestLightCouplingAndPagination(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	now := time.Date(2026, 11, 29, 4, 0, 0, 0, time.Local)
	base := time.Date(2026, 11, 28, 0, 0, 0, 0, time.Local)
	engine.ActivityReader = sliceSummaryReader{
		// Interval summary must NOT be sent to Stage 2.
		{Level: intervalLevel, From: base.Add(18 * time.Hour), To: base.Add(18*time.Hour + 30*time.Minute), Title: "30m 碎片", Text: "SHOULD_NOT_APPEAR_INTERVAL"},
		// High-level period + day digests within 48h.
		{Level: periodLevel, From: base.Add(18 * time.Hour), To: base.Add(24 * time.Hour), Title: "晚间算法与笔记", Text: "浏览器刷力扣第 98 题并手改 Obsidian 实习评估。"},
		{Level: dayLevel, From: base, To: base.Add(24 * time.Hour), Title: "全天主线", Text: "白天复习快排与 LRU，晚间推进 Control 记忆层。"},
	}

	calls := 0
	var stage2APrompts, stage2BPrompts []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		calls++
		sysPrompt, userPrompt := "", ""
		if len(req.Messages) > 0 {
			sysPrompt = req.Messages[0].Content
		}
		if len(req.Messages) > 1 {
			userPrompt = req.Messages[1].Content
		}
		switch {
		case strings.Contains(sysPrompt, "Stage 2B"):
			stage2BPrompts = append(stage2BPrompts, userPrompt)
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "刷题进展", "body": "- 浏览器复习力扣第 98 题 [activity]"}},
				testToolCallSpec{Name: "finish"},
			)
		case strings.Contains(sysPrompt, "Stage 2C"):
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Profile", "body": "- akane"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Preferences", "body": "- 简洁"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": "- 通用原则"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "Topic Map", "body": "- **job-dsa**（求职与刷题）：持续刷题 [topics/job-dsa.md]"}},
				testToolCallSpec{Name: "finish"},
			)
		default:
			stage2APrompts = append(stage2APrompts, userPrompt)
			reply := `{
  "update_summary": true,
  "summary_notes": "补充网页刷题主线",
  "topic_updates": [
    {
      "slug": "job-dsa",
      "title": "求职与刷题",
      "scopes": ["project:github.com/tsukisic/obsidian_lib"],
      "activity_refs": ["period:2026-11-28T18:00"],
      "notes": "补充网页刷题进展"
    }
  ]
}`
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": reply}}},
			})
		}
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")

	// 1. Activity digests alone MUST NOT trigger an LLM call.
	updated, _, modelCalls, err := engine.runStage2MemorySummaryPass(context.Background(), client, now, false, nil)
	if err != nil || updated || modelCalls != 0 || calls != 0 {
		t.Fatalf("activity-only pass must not call model: updated=%v calls=%d/%d err=%v", updated, modelCalls, calls, err)
	}

	// 2. Add one real explicit memory -> Stage 2 runs and piggybacks period/day digests.
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, ts, body, created_at)
		VALUES ('m_act_trigger', 'cli', 'decision', 'project:github.com/tsukisic/obsidian_lib', '2026-11-28T23:50:00Z', '刷题按验证式学习：先给候选思路再看最优解。', '2026-11-28T23:50:00Z')`); err != nil {
		t.Fatal(err)
	}
	updated, topics, _, err := engine.runStage2MemorySummaryPass(context.Background(), client, now, false, nil)
	if err != nil || !updated || len(topics) != 1 {
		t.Fatalf("expected Stage 2 with activity piggyback to succeed: updated=%v topics=%v err=%v", updated, topics, err)
	}
	if len(stage2APrompts) != 1 || strings.Contains(stage2APrompts[0], "SHOULD_NOT_APPEAR_INTERVAL") ||
		!strings.Contains(stage2APrompts[0], "period:2026-11-28T18:00") || !strings.Contains(stage2APrompts[0], "day:2026-11-28") {
		t.Fatalf("Stage 2A prompt missing period/day or leaked interval:\n%s", strings.Join(stage2APrompts, "\n---\n"))
	}
	if len(stage2BPrompts) != 1 || !strings.Contains(stage2BPrompts[0], "浏览器刷力扣第 98 题") {
		t.Fatalf("Stage 2B prompt missing routed activity digest:\n%s", strings.Join(stage2BPrompts, "\n---\n"))
	}
	wm, ok, err := loadWatermark(store, stage2SummaryJob, stage2ActivityKey)
	if err != nil || !ok || wm.CursorTS == "" || wm.PrefixFingerprint == "" {
		t.Fatalf("expected activity digest watermark to advance: ok=%v wm=%+v err=%v", ok, wm, err)
	}

	// 3. Verify pagination helper never skips beyond stage2MaxActivity.
	var paged sliceSummaryReader
	for i := 0; i < 8; i++ {
		from := base.Add(time.Duration(i*6) * time.Hour)
		paged = append(paged, Summary{
			Level: periodLevel,
			From:  from,
			To:    from.Add(6 * time.Hour),
			Title: fmt.Sprintf("时段 %d", i),
			Text:  fmt.Sprintf("内容 %d", i),
		})
	}
	engine.ActivityReader = paged
	page1 := engine.activityDigestsSinceCursor(context.Background(), time.Time{}, "", stage2MaxActivity, false)
	if len(page1) != stage2MaxActivity {
		t.Fatalf("expected page1 len %d, got %d", stage2MaxActivity, len(page1))
	}
	last1 := page1[len(page1)-1]
	page2 := engine.activityDigestsSinceCursor(context.Background(), parseSessionTime(last1.To), last1.Key, stage2MaxActivity, false)
	if len(page2) != 2 {
		t.Fatalf("expected remaining 2 digests in page2, got %d: %+v", len(page2), page2)
	}
}
