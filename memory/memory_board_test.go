package memory

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type testToolCallSpec struct {
	ID   string
	Name string
	Args any
}

func writeBoardToolCallsSSE(w http.ResponseWriter, calls ...testToolCallSpec) {
	w.Header().Set("Content-Type", "text/event-stream")
	for i, c := range calls {
		id := c.ID
		if id == "" {
			id = fmt.Sprintf("call_%d", i+1)
		}
		rawArgs := "{}"
		if c.Args != nil {
			b, err := json.Marshal(c.Args)
			if err == nil {
				rawArgs = string(b)
			}
		}
		chunk := map[string]any{
			"choices": []map[string]any{{
				"index": 0,
				"delta": map[string]any{
					"tool_calls": []map[string]any{{
						"index": i,
						"id":    id,
						"type":  "function",
						"function": map[string]any{
							"name":      c.Name,
							"arguments": rawArgs,
						},
					}},
				},
			}},
		}
		payload, _ := json.Marshal(chunk)
		fmtSSE(w, string(payload))
	}
	fmtSSE(w, `{"choices":[{"index":0,"finish_reason":"tool_calls"}]}`)
	fmtSSE(w, "[DONE]")
}

func writeBoardTextSSE(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	chunk := map[string]any{
		"choices": []map[string]any{{
			"index": 0,
			"delta": map[string]any{"content": text},
		}},
	}
	payload, _ := json.Marshal(chunk)
	fmtSSE(w, string(payload))
	fmtSSE(w, `{"choices":[{"index":0,"finish_reason":"stop"}]}`)
	fmtSSE(w, "[DONE]")
}

func TestSectionDocRoundTripAndFenceAwareness(t *testing.T) {
	t.Parallel()
	raw := strings.Join([]string{
		"# Memory Summary",
		"",
		"前导说明段。",
		"",
		"## User Profile",
		"",
		"- dev-user",
		"",
		"## User Preferences",
		"",
		"```markdown",
		"## General Tips",
		"- 代码块里的假标题不该被解析成顶层板块",
		"```",
		"",
		"~~~md",
		"## Fake Tilde Heading",
		"~~~",
		"",
		"## General Tips",
		"",
		"- 真实通用技巧",
		"",
		"## What's in Memory",
		"",
		"- **old-card**（旧卡）：旧描述 [topics/old-card.md]",
	}, "\n")

	doc := parseSectionDoc(raw, "Fallback")
	if doc.Title != "Memory Summary" {
		t.Fatalf("Title = %q, want Memory Summary", doc.Title)
	}
	if doc.Preamble != "前导说明段。" {
		t.Fatalf("Preamble = %q", doc.Preamble)
	}
	if len(doc.Sections) != 4 {
		t.Fatalf("expected 4 top-level sections (ignoring fenced headings), got %d: %+v", len(doc.Sections), doc.Sections)
	}
	if err := validateMemorySummary(doc.Render()); err != nil {
		t.Fatalf("validateMemorySummary rejected valid doc: %v", err)
	}

	// Only fenced "## General Tips" must NOT satisfy validateMemorySummary.
	fencedOnly := "# Memory Summary\n\n## User Profile\n- ok\n\n## User Preferences\n```md\n## General Tips\n```\n\n## Topic Map\n- ok\n"
	if err := validateMemorySummary(fencedOnly); err == nil {
		t.Fatal("expected validateMemorySummary to reject heading hidden inside fenced code block")
	}

	// Zero active cards must clear stale topic links in ## What's in Memory and pass validation.
	cleared := syncMemorySummaryTopicMap(doc.Render(), nil)
	if strings.Contains(cleared, "topics/old-card.md") {
		t.Fatalf("expected zero active cards to clear stale Topic Map link, got:\n%s", cleared)
	}
	if err := validateMemorySummary(cleared); err != nil {
		t.Fatalf("cleared summary must keep required What's in Memory heading: %v\n%s", err, cleared)
	}
	if err := validateMemorySummaryTopicMap(cleared, nil); err != nil {
		t.Fatalf("validateMemorySummaryTopicMap failed after clearing: %v\n%s", err, cleared)
	}
	// Stale link under zero active cards must fail validation.
	if err := validateMemorySummaryTopicMap(doc.Render(), nil); err == nil {
		t.Fatal("expected validateMemorySummaryTopicMap to reject stale link when activeCards is empty")
	}
}

func TestBoardLatchedHysteresisAndPreambleEditing(t *testing.T) {
	t.Parallel()
	// Initial card exceeds 10,000B trigger with a bloated preamble and two sections.
	bloatedInitial := "# 运维卡\n\n" +
		strings.Repeat("前导历史流水账", 200) + "\n\n" +
		"## 惯例\n\n- 保留核心惯例。\n\n" +
		"## 历史排查\n\n" + strings.Repeat("- 过时排查细节记录。\n", 240)

	if len(bloatedInitial) <= memoryTopicTriggerBytes {
		t.Fatalf("fixture must exceed trigger %d, got %d", memoryTopicTriggerBytes, len(bloatedInitial))
	}

	var step atomic.Int32
	var sawLatchedRejection bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		n := step.Add(1)
		switch n {
		case 1:
			// Trim just under 10,000B (~8,500B), still > 7,000B target, then attempt finish.
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{
					"heading": "历史排查",
					"body":    strings.Repeat("- 稍微删短一点的历史细节。\n", 110),
				}},
				testToolCallSpec{Name: "finish"},
			)
		case 2:
			// Verify finish was rejected because hysteresis compacting is latched until <= 7,000B.
			last := req.Messages[len(req.Messages)-1].Content
			if strings.Contains(last, `"accepted":false`) && strings.Contains(last, "滞回精简") {
				sawLatchedRejection = true
			}
			// Now shrink _preamble and 历史排查 well below 7,000B target and finish.
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "delete_section", Args: map[string]any{"heading": "_preamble"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{
					"heading": "历史排查",
					"body":    "- 归档历史，仅保留当前基线。",
				}},
				testToolCallSpec{Name: "finish"},
			)
		default:
			t.Errorf("unexpected extra step %d", n)
			writeBoardTextSSE(w, "done")
		}
	}))
	defer server.Close()

	client := newChatClient(server.URL, "", "test/chat")
	got, calls, err := editMarkdownWithBoard(
		context.Background(),
		client,
		stage2TopicInstructions,
		"请精简此卡",
		bloatedInitial,
		boardConfig{
			Label:         "主题卡 ops",
			FallbackTitle: "运维卡",
			TargetBytes:   memoryTopicTargetBytes,
			TriggerBytes:  memoryTopicTriggerBytes,
			HardBytes:     memoryTopicHardBytes,
			MaxSteps:      6,
			Validate:      validateTopicCardBody,
		},
	)
	if err != nil {
		t.Fatalf("editMarkdownWithBoard failed: %v", err)
	}
	if !sawLatchedRejection {
		t.Fatal("expected finish at ~8,500B to be rejected while hysteresis compacting is latched")
	}
	if calls != 2 {
		t.Fatalf("expected 2 steps (short-circuited on finish), got %d", calls)
	}
	if len(got) > memoryTopicTargetBytes {
		t.Fatalf("expected final card <= %dB, got %dB", memoryTopicTargetBytes, len(got))
	}
	if strings.Contains(got, "前导历史流水账") {
		t.Fatalf("expected _preamble to be deleted, got:\n%s", got)
	}
}

func TestBoardFinalStepDegradedFinishAllowsUnderHardButRejectsOverHard(t *testing.T) {
	t.Parallel()
	// Card at 10,800B (> Trigger 10KB, <= Hard 12KB): on final step (MaxSteps=1),
	// finish() may accept with degraded warning, whereas > 12KB must still fail.
	underHard := "# 降级卡\n\n## 主干\n\n" + strings.Repeat("甲", 3600) // ~10,820B
	if len(underHard) <= memoryTopicTriggerBytes || len(underHard) > memoryTopicHardBytes {
		t.Fatalf("unexpected fixture size %d", len(underHard))
	}
	srvOK := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeBoardToolCallsSSE(w, testToolCallSpec{Name: "finish"})
	}))
	defer srvOK.Close()
	got, _, err := editMarkdownWithBoard(
		context.Background(),
		newChatClient(srvOK.URL, "", "test/chat"),
		stage2TopicInstructions,
		"试提交",
		underHard,
		boardConfig{
			Label:         "主题卡 degraded",
			FallbackTitle: "降级卡",
			TargetBytes:   memoryTopicTargetBytes,
			TriggerBytes:  memoryTopicTriggerBytes,
			HardBytes:     memoryTopicHardBytes,
			MaxSteps:      1,
			Validate:      validateTopicCardBody,
		},
	)
	if err != nil || len(got) != len(underHard) {
		t.Fatalf("expected final-step degraded finish under HardBytes to succeed, got len=%d err=%v", len(got), err)
	}

	overHard := "# 超硬限卡\n\n## 主干\n\n" + strings.Repeat("乙", 4500) // ~13,520B > 12KB
	srvFail := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeBoardToolCallsSSE(w, testToolCallSpec{Name: "finish"})
	}))
	defer srvFail.Close()
	if _, _, err := editMarkdownWithBoard(
		context.Background(),
		newChatClient(srvFail.URL, "", "test/chat"),
		stage2TopicInstructions,
		"试提交",
		overHard,
		boardConfig{
			Label:         "主题卡 overhard",
			FallbackTitle: "超硬限卡",
			TargetBytes:   memoryTopicTargetBytes,
			TriggerBytes:  memoryTopicTriggerBytes,
			HardBytes:     memoryTopicHardBytes,
			MaxSteps:      1,
			Validate:      validateTopicCardBody,
		},
	); err == nil || !strings.Contains(err.Error(), "超出硬上限") {
		t.Fatalf("expected hard-limit rejection even on final step, got err=%v", err)
	}
}

func TestBoardRejectsPlainTextFinishAndProtectsMergeSource(t *testing.T) {
	t.Parallel()
	engine, _, _ := sessionEngine(t)
	for _, card := range []MemoryTopicCard{
		{Slug: "src-only", Title: "唯一来源卡", Body: "# 唯一来源卡\n\n## 独有事实\n\n- 只存在于源卡的关键决策。"},
		{Slug: "dst-card", Title: "目标卡", Body: "# 目标卡\n\n## 现状\n\n- 目标卡原有基线。"},
	} {
		if _, err := engine.writeTopicCard(card); err != nil {
			t.Fatal(err)
		}
	}

	// Case 1: Model only returns plain text "已完成" without calling finish -> merge must fail and src-only stays active.
	plainServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeBoardTextSSE(w, "已完成合并，目标卡已经包含了所有信息。")
	}))
	defer plainServer.Close()
	engine.UpdateConfig(Config{APIBaseURL: plainServer.URL, AgentModel: "test/chat"})

	if _, _, _, err := engine.MergeTopicCards(context.Background(), "src-only", "dst-card", "合并", false, true, mustTime(t, "2026-12-08T12:00:00Z")); err == nil {
		t.Fatal("expected plain-text merge reply without finish tool call to fail")
	}
	active, err := engine.ListTopicCards()
	if err != nil {
		t.Fatal(err)
	}
	if _, stillActive := topicCardsBySlug(active)["src-only"]; !stillActive {
		t.Fatal("src-only must remain active when model replied with plain text without calling finish")
	}

	// Case 2: Model calls finish() with zero edits and no per-source no_change_reason -> rejected;
	// after providing explicit per-source verification naming "src-only", it succeeds.
	var step atomic.Int32
	var sawMergeGuard bool
	zeroEditServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if step.Add(1) == 1 {
			writeBoardToolCallsSSE(w, testToolCallSpec{Name: "finish", Args: map[string]any{"no_change_reason": "已检查"}})
			return
		}
		if strings.Contains(req.Messages[len(req.Messages)-1].Content, "src-only") {
			sawMergeGuard = true
		}
		writeBoardToolCallsSSE(w, testToolCallSpec{
			Name: "finish",
			Args: map[string]any{"no_change_reason": "已逐条核对 src-only 全部事实，均已被 dst-card 完整覆盖，无需重复写入。"},
		})
	}))
	defer zeroEditServer.Close()
	engine.UpdateConfig(Config{APIBaseURL: zeroEditServer.URL, AgentModel: "test/chat"})

	if _, _, _, err := engine.MergeTopicCards(context.Background(), "src-only", "dst-card", "合并", false, true, mustTime(t, "2026-12-08T12:05:00Z")); err != nil {
		t.Fatalf("expected explicit per-source verification to succeed: %v", err)
	}
	if !sawMergeGuard {
		t.Fatal("expected merge guard to reject missing per-source slug in no_change_reason")
	}
}

func TestBoardFreezesAfterFinishAndSkipsSameTurnDelete(t *testing.T) {
	t.Parallel()
	initial := "# 冻结测试\n\n## 核心\n\n- 不可被同批后续 delete_section 删除。\n\n## 次要\n\n- 辅助说明。"
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		// Same assistant turn emits finish followed immediately by a destructive delete_section.
		writeBoardToolCallsSSE(w,
			testToolCallSpec{Name: "finish"},
			testToolCallSpec{Name: "delete_section", Args: map[string]any{"heading": "核心"}},
		)
	}))
	defer server.Close()

	got, calls, err := editMarkdownWithBoard(
		context.Background(),
		newChatClient(server.URL, "", "test/chat"),
		stage2TopicInstructions,
		"核对并提交",
		initial,
		boardConfig{
			Label:         "主题卡 freeze",
			FallbackTitle: "冻结测试",
			TargetBytes:   memoryTopicTargetBytes,
			TriggerBytes:  memoryTopicTriggerBytes,
			HardBytes:     memoryTopicHardBytes,
			MaxSteps:      5,
			Validate:      validateTopicCardBody,
		},
	)
	if err != nil {
		t.Fatalf("editMarkdownWithBoard failed: %v", err)
	}
	if calls != 1 || requests.Load() != 1 {
		t.Fatalf("expected immediate short-circuit after finish (1 request), got calls=%d requests=%d", calls, requests.Load())
	}
	if !strings.Contains(got, "## 核心") || !strings.Contains(got, "不可被同批后续 delete_section 删除") {
		t.Fatalf("post-finish delete_section mutated finalized board:\n%s", got)
	}
}

func TestStage2SnapshotDetectsConcurrentSummaryAndNewTopicCard(t *testing.T) {
	t.Parallel()
	runCase := func(t *testing.T, mutate func(engine *MemoryEngine, memRoot string)) {
		t.Helper()
		engine, store, memRoot := sessionEngine(t)
		summaryPath := filepath.Join(memRoot, filepath.FromSlash(memorySummaryFile))
		if err := os.MkdirAll(filepath.Dir(summaryPath), 0o700); err != nil {
			t.Fatal(err)
		}
		baseSummary := "# Memory Summary\n\n## User Profile\n- dev-user\n\n## User Preferences\n- ok\n\n## General Tips\n- ok\n\n## Topic Map\n- **gopi**（Dura）：现状 [topics/gopi.md]\n"
		if err := os.WriteFile(summaryPath, []byte(baseSummary), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := engine.writeTopicCard(MemoryTopicCard{
			Slug: "gopi", Title: "Dura", Body: "# Dura\n\n## 现状\n\n- 旧基线。",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, ts, body, created_at)
			VALUES ('ev_race', 'cli', 'fact', 'project:github.com/tsukisic/dura', '2026-12-08T10:00:00Z', '并发更新测试', '2026-12-08T10:00:00Z')`); err != nil {
			t.Fatal(err)
		}

		var mutated atomic.Bool
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Messages []ChatMessage `json:"messages"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			sys := req.Messages[0].Content
			if strings.Contains(sys, "Stage 2A") {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"choices": []map[string]any{{"message": map[string]string{
						"content": `{"update_summary":false,"topic_updates":[{"slug":"gopi","notes":"更新现状"}]}`,
					}}},
				})
				return
			}
			if mutated.CompareAndSwap(false, true) {
				mutate(engine, memRoot)
			}
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "现状", "body": "- 竞态新值。"}},
				testToolCallSpec{Name: "finish"},
			)
		}))
		defer server.Close()

		client := newChatClient(server.URL, "", "test/chat")
		_, _, _, err := engine.runStage2MemorySummaryPass(context.Background(), client, mustTime(t, "2026-12-08T12:00:00Z"), false, nil)
		if !errors.Is(err, errTopicConcurrentConflict) {
			t.Fatalf("expected errTopicConcurrentConflict, got %v", err)
		}
	}

	t.Run("concurrent_summary_edit", func(t *testing.T) {
		runCase(t, func(_ *MemoryEngine, memRoot string) {
			p := filepath.Join(memRoot, filepath.FromSlash(memorySummaryFile))
			_ = os.WriteFile(p, []byte("# Memory Summary\n\n## User Profile\n- 外部并发改写\n\n## User Preferences\n- ok\n\n## General Tips\n- ok\n\n## Topic Map\n- **gopi**（Dura）：现状 [topics/gopi.md]\n"), 0o600)
		})
	})

	t.Run("concurrent_new_topic_card", func(t *testing.T) {
		runCase(t, func(engine *MemoryEngine, _ string) {
			_, _ = engine.writeTopicCard(MemoryTopicCard{
				Slug: "sneaky-new", Title: "并发新卡", Body: "# 并发新卡\n\n## 内容\n\n- 外部新建。",
			})
		})
	})
}

func TestStage2UpdateSummaryFalseStillSyncsTopicMapAndClearsLastArchived(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := sessionEngine(t)
	summaryPath := filepath.Join(memRoot, filepath.FromSlash(memorySummaryFile))
	if err := os.MkdirAll(filepath.Dir(summaryPath), 0o700); err != nil {
		t.Fatal(err)
	}
	baseSummary := "# Memory Summary\n\n## User Profile\n- dev-user\n\n## User Preferences\n- 简洁\n\n## General Tips\n- 稳健\n\n## Topic Map\n- **only-card**（唯一旧卡）：停滞 [topics/only-card.md]\n"
	if err := os.WriteFile(summaryPath, []byte(baseSummary), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug: "only-card", Title: "唯一旧卡", Body: "# 唯一旧卡\n\n## 状态\n\n- 停滞。",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, ts, body, created_at)
		VALUES ('ev_retire_last', 'cli', 'fact', 'global', '2026-12-08T10:00:00Z', '清理停滞主题卡', '2026-12-08T10:00:00Z')`); err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]string{
				"content": `{"update_summary":false,"retire_topics":[{"slug":"only-card","reason":"长期停滞"}],"topic_updates":[]}`,
			}}},
		})
	}))
	defer server.Close()

	updated, _, usedCalls, err := engine.runStage2MemorySummaryPass(
		context.Background(), newChatClient(server.URL, "", "test/chat"), mustTime(t, "2026-12-08T12:00:00Z"), false, nil,
	)
	if err != nil || !updated {
		t.Fatalf("Stage 2 retire-last pass failed: updated=%v err=%v", updated, err)
	}
	if calls.Load() != 1 || usedCalls != 1 {
		t.Fatalf("expected 0 extra summary LLM calls when update_summary=false, got calls=%d/%d", usedCalls, calls.Load())
	}
	after, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(after), "topics/only-card.md") {
		t.Fatalf("stale link remained after archiving last card:\n%s", string(after))
	}
	if err := validateMemorySummary(string(after)); err != nil {
		t.Fatalf("summary lost required structure: %v\n%s", err, string(after))
	}
	if err := validateMemorySummaryTopicMap(string(after), nil); err != nil {
		t.Fatalf("Topic Map invalid with zero active cards: %v\n%s", err, string(after))
	}
}

func TestStage2ParallelCompileZeroPublishOnPartialFailure(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := sessionEngine(t)
	summaryPath := filepath.Join(memRoot, filepath.FromSlash(memorySummaryFile))
	if err := os.MkdirAll(filepath.Dir(summaryPath), 0o700); err != nil {
		t.Fatal(err)
	}
	baseSummary := "# Memory Summary\n\n## User Profile\n- dev-user\n\n## User Preferences\n- 简洁\n\n## General Tips\n- 稳健\n\n## Topic Map\n- **card-a**（A）：旧A [topics/card-a.md]\n- **card-b**（B）：旧B [topics/card-b.md]\n- **card-c**（C）：旧C [topics/card-c.md]\n"
	if err := os.WriteFile(summaryPath, []byte(baseSummary), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, slug := range []string{"card-a", "card-b", "card-c"} {
		if _, err := engine.writeTopicCard(MemoryTopicCard{
			Slug: slug, Title: slug, Body: "# " + slug + "\n\n## 状态\n\n- 原版本。",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, ts, body, created_at)
		VALUES ('ev_par', 'cli', 'fact', 'global', '2026-12-08T10:00:00Z', '多卡并发更新测试', '2026-12-08T10:00:00Z')`); err != nil {
		t.Fatal(err)
	}

	var (
		mu          sync.Mutex
		inFlight    int
		maxInFlight int
		progressLog []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		sys, user := req.Messages[0].Content, req.Messages[1].Content
		if strings.Contains(sys, "Stage 2A") {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]string{
					"content": `{"update_summary":false,"topic_updates":[{"slug":"card-a","notes":"改A"},{"slug":"card-b","notes":"改B"},{"slug":"card-c","notes":"改C"}]}`,
				}}},
			})
			return
		}
		mu.Lock()
		inFlight++
		if inFlight > maxInFlight {
			maxInFlight = inFlight
		}
		mu.Unlock()
		time.Sleep(40 * time.Millisecond)
		mu.Lock()
		inFlight--
		mu.Unlock()

		if strings.Contains(user, "主题 slug：card-c") {
			http.Error(w, "card-c upstream failed", http.StatusBadGateway)
			return
		}
		writeBoardToolCallsSSE(w,
			testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "状态", "body": "- 新版本。"}},
			testToolCallSpec{Name: "finish"},
		)
	}))
	defer server.Close()

	updated, _, _, err := engine.runStage2MemorySummaryPass(
		context.Background(),
		newChatClient(server.URL, "", "test/chat"),
		mustTime(t, "2026-12-08T12:00:00Z"),
		false,
		func(done, total int, scope string) {
			progressLog = append(progressLog, fmt.Sprintf("%d/%d:%s", done, total, scope))
		},
	)
	if err == nil || updated {
		t.Fatalf("expected partial failure to abort pass, got updated=%v err=%v", updated, err)
	}
	if maxInFlight < 2 {
		t.Fatalf("expected concurrent topic compilation (maxInFlight>=2), got %d", maxInFlight)
	}
	// Zero publishing: card-a and card-b must remain untouched at 原版本, summary unchanged, watermark not advanced.
	cards, err := engine.ListTopicCards()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cards {
		if strings.Contains(c.Body, "新版本") {
			t.Fatalf("card %s was published despite card-c failure:\n%s", c.Slug, c.Body)
		}
	}
	wm, ok, err := loadWatermark(t.Context(), store, stage2SummaryJob, stage2SummaryKey)
	if err != nil || !ok || wm.Status != "error" || wm.CursorTS != "" {
		t.Fatalf("expected error watermark without advancing cursor, got ok=%v wm=%+v err=%v", ok, wm, err)
	}
}

func TestConsolidateClientOmitsMaxTokensAndReasoningEffort(t *testing.T) {
	t.Parallel()
	var rawBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&rawBody)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]string{"content": "ok"}}},
		})
	}))
	defer server.Close()

	engine, _, _ := sessionEngine(t)
	engine.UpdateConfig(Config{APIBaseURL: server.URL, AgentModel: defaultAgentModel})
	client := engine.consolidateClient()
	if client.MaxTokens != 0 || client.ReasoningEffort != "" {
		t.Fatalf("consolidateClient must set MaxTokens=0 and ReasoningEffort=\"\", got MaxTokens=%d Effort=%q", client.MaxTokens, client.ReasoningEffort)
	}
	if _, err := client.Complete(context.Background(), []ChatMessage{{Role: "user", Content: "ping"}}); err != nil {
		t.Fatal(err)
	}
	if _, hasMax := rawBody["max_tokens"]; hasMax {
		t.Fatalf("expected max_tokens omitted from payload, got %#v", rawBody)
	}
	if _, hasEffort := rawBody["reasoning_effort"]; hasEffort {
		t.Fatalf("expected reasoning_effort omitted from payload, got %#v", rawBody)
	}
}

func TestBoardGrantsFinishOnlyFinalStepWhenEditedUnderHardLimit(t *testing.T) {
	t.Parallel()
	// Simulate a model that spends its final edit step shrinking from >10KB down to
	// ~7,800B (>7,000B target, <=12KB hard) without bundling finish in the same turn.
	initial := "# 压线卡\n\n## 主干\n\n" + strings.Repeat("甲", 3500) // ~10,520B > Trigger
	var step atomic.Int32
	var sawFinishOnlyTools atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Tools []struct {
				Function struct {
					Name string `json:"name"`
				} `json:"function"`
			} `json:"tools"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if step.Add(1) == 1 {
			// MaxSteps=1: model edits down to ~7,800B without calling finish.
			writeBoardToolCallsSSE(w, testToolCallSpec{
				Name: "upsert_section",
				Args: map[string]any{"heading": "主干", "body": strings.Repeat("乙", 2600)},
			})
			return
		}
		if len(req.Tools) == 1 && req.Tools[0].Function.Name == "finish" {
			sawFinishOnlyTools.Store(true)
		}
		writeBoardToolCallsSSE(w, testToolCallSpec{Name: "finish"})
	}))
	defer server.Close()

	got, calls, err := editMarkdownWithBoard(
		context.Background(),
		newChatClient(server.URL, "", "test/chat"),
		stage2TopicInstructions,
		"请精简此卡",
		initial,
		boardConfig{
			Label:         "主题卡 final-step",
			FallbackTitle: "压线卡",
			TargetBytes:   memoryTopicTargetBytes,
			TriggerBytes:  memoryTopicTriggerBytes,
			HardBytes:     memoryTopicHardBytes,
			MaxSteps:      1,
			Validate:      validateTopicCardBody,
		},
	)
	if err != nil {
		t.Fatalf("expected finish-only finalization step to commit cleanly, got err=%v", err)
	}
	if !sawFinishOnlyTools.Load() {
		t.Fatal("expected finalization step to expose only finish tool")
	}
	if calls != 2 || !strings.Contains(got, "乙") || len(got) > memoryTopicHardBytes {
		t.Fatalf("unexpected finalization result: calls=%d len=%d", calls, len(got))
	}
}
