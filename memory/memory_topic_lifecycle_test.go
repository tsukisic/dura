package memory

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

func TestEnsureBudgetedMarkdownRunsSecondRoundUntilUnderSoftLimit(t *testing.T) {
	round := 0
	var seenPrompts []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode compact request: %v", err)
		}
		if len(req.Messages) > 1 {
			seenPrompts = append(seenPrompts, req.Messages[1].Content)
		}
		round++
		var reply string
		if round == 1 {
			// Still > softBytes (10000) but <= hardBytes (14000): the old loop
			// broke out early here and left the file stranded above softBytes.
			reply = "# Memory Summary\n\n## User Profile\n- akane\n\n## User Preferences\n- 简洁\n\n## General Tips\n- 通用\n\n## Topic Map\n- **toolchain-ops**：" + strings.Repeat("版本细节参数记录", 440) + " [topics/toolchain-ops.md]\n"
		} else {
			reply = "# Memory Summary\n\n## User Profile\n- akane\n\n## User Preferences\n- 简洁\n\n## General Tips\n- 通用\n\n## Topic Map\n- **toolchain-ops**：本机工具链与代理运维基线 [topics/toolchain-ops.md]\n"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]string{"content": reply}}},
		})
	}))
	defer server.Close()

	client := &ChatClient{BaseURL: server.URL, Model: "test", HTTPClient: server.Client()}
	bloated := "# Memory Summary\n\n## User Profile\n- akane\n\n## User Preferences\n- 简洁\n\n## General Tips\n- 通用\n\n## Topic Map\n- **toolchain-ops**：" + strings.Repeat("超长工具链细节参数", 450) + " [topics/toolchain-ops.md]\n"
	got, calls, err := ensureBudgetedMarkdown(
		context.Background(), client, stage2CompactInstructions, "全局总览 memory_summary.md",
		bloated, memorySummarySoftBytes, memorySummaryBytes, validateMemorySummary,
	)
	if err != nil {
		t.Fatalf("ensureBudgetedMarkdown failed: %v", err)
	}
	if calls != 2 {
		t.Fatalf("expected 2 compaction rounds to converge under softBytes, got %d", calls)
	}
	if len(got) > memorySummarySoftBytes {
		t.Fatalf("expected compacted summary <= %d bytes, got %d", memorySummarySoftBytes, len(got))
	}
	if len(seenPrompts) < 2 || !strings.Contains(seenPrompts[0], "toolchain-ops") || !strings.Contains(seenPrompts[1], "上一轮压缩后仍高于软上限") {
		t.Fatalf("expected oversized Topic Map hint and round-2 escalation in prompts, got: %#v", seenPrompts)
	}
}

func TestTopicArchiveRestoreAndReadFallback(t *testing.T) {
	engine, _, memRoot := sessionEngine(t)
	now := mustTime(t, "2026-12-02T10:00:00Z")

	// Append-only truth must stay untouched across topic lifecycle ops.
	sumPath := filepath.Join(memRoot, memorySummariesDir, "2026-12-02-antigravity-s1-poem.md")
	if err := os.MkdirAll(filepath.Dir(sumPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sumPath, []byte("# raw summary\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:      "llmexp",
		Title:     "写诗实验",
		Scopes:    []string{"project:dir:/Users/akane/.t3/projects/llmexp"},
		UpdatedAt: "2026-12-01T10:00:00Z",
		Body:      "# 写诗实验\n\n- 7810 条真人语料与双骨干分析。",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:      "pinned",
		Title:     "常驻核心",
		Always:    true,
		UpdatedAt: "2026-12-01T10:00:00Z",
		Body:      "# 常驻核心\n\n- 禁止自动归档。",
	}); err != nil {
		t.Fatal(err)
	}

	// always: true card cannot be archived without force.
	if _, err := engine.ArchiveTopicCard("pinned", "test", "", false, now); err == nil {
		t.Fatal("expected always:true card to resist automatic archive")
	}

	archived, err := engine.ArchiveTopicCard("llmexp", "与 life-writing 重合", "life-writing", false, now)
	if err != nil {
		t.Fatalf("ArchiveTopicCard failed: %v", err)
	}
	if archived.ReadKey != "topics/archive/llmexp.md" || archived.MergedInto != "life-writing" {
		t.Fatalf("unexpected archived card metadata: %+v", archived)
	}
	active, err := engine.ListTopicCards()
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 1 || active[0].Slug != "pinned" {
		t.Fatalf("expected only pinned active after archive, got %+v", active)
	}
	// Old pointer topics/llmexp.md transparently falls back to archive.
	fb, err := engine.Read("topics/llmexp.md")
	if err != nil || !strings.Contains(fb.Content, "7810 条真人语料") || !strings.Contains(fb.Path, "archive/llmexp.md") {
		t.Fatalf("expected read fallback to archive, got res=%+v err=%v", fb, err)
	}
	direct, err := engine.Read("topics/archive/llmexp.md")
	if err != nil || !strings.Contains(direct.Content, "merged_into: life-writing") {
		t.Fatalf("direct archive read failed: res=%+v err=%v", direct, err)
	}
	if _, err := engine.Read("topics/archive/../profile.md"); err == nil {
		t.Fatal("expected traversal rejection for topics/archive/../profile.md")
	}
	// Append-only summary remains intact.
	if _, err := os.Stat(sumPath); err != nil {
		t.Fatalf("append-only summary disappeared: %v", err)
	}

	restored, err := engine.RestoreTopicCard("llmexp", now.Add(time.Minute))
	if err != nil {
		t.Fatalf("RestoreTopicCard failed: %v", err)
	}
	if restored.ReadKey != "topics/llmexp.md" || restored.ArchivedAt != "" || restored.MergedInto != "" {
		t.Fatalf("unexpected restored metadata: %+v", restored)
	}
}

func TestStage2LifecycleMergeAndRetireFreesSlotAtomically(t *testing.T) {
	engine, _, memRoot := sessionEngine(t)

	// Fill all 10 active slots, with a sibling card referencing llmexp in related.
	for i := 0; i < memoryMaxTopics-2; i++ {
		slug := "slot-" + string(rune('a'+i))
		rel := []string(nil)
		if i == 0 {
			rel = []string{"llmexp"}
		}
		if _, err := engine.writeTopicCard(MemoryTopicCard{
			Slug:      slug,
			Title:     slug,
			Related:   rel,
			UpdatedAt: "2026-12-01T08:00:00Z",
			Body:      "# " + slug + "\n\n- 占位。",
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, card := range []MemoryTopicCard{
		{
			Slug:      "llmexp",
			Title:     "写诗实验",
			Scopes:    []string{"project:dir:/Users/akane/.t3/projects/llmexp"},
			UpdatedAt: "2026-12-01T09:00:00Z",
			Body:      "# 写诗实验\n\n- 语料工程与作息相位审计。",
		},
		{
			Slug:      "life-writing",
			Title:     "诗歌与创作",
			Scopes:    []string{"project:github.com/tsukisic/obsidian_lib"},
			UpdatedAt: "2026-12-01T09:30:00Z",
			Body:      "# 诗歌与创作\n\n- 46 首诗歌审美与观影。",
		},
	} {
		if _, err := engine.writeTopicCard(card); err != nil {
			t.Fatal(err)
		}
	}

	sumDir := filepath.Join(memRoot, memorySummariesDir)
	if err := os.MkdirAll(sumDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sumBody := "---\nsession_id: s-merge\nagent: antigravity\ndomain: project\nscope: project:github.com/tsukisic/new-proj\ntopic: 新主线\nupdated_at: \"2026-12-02T10:00:00Z\"\n---\n\n# 新主线\n\n开启新项目并合并重合诗歌卡。\n"
	if err := os.WriteFile(filepath.Join(sumDir, "2026-12-02-antigravity-smerge-new.md"), []byte(sumBody), 0o600); err != nil {
		t.Fatal(err)
	}

	// First test failure atomicity: if Stage 2B fails for target card, llmexp must NOT be archived.
	failCall := 0
	failServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		failCall++
		if failCall == 1 {
			plan := `{
  "memory_summary": "# Memory Summary\n\n## User Profile\n- akane\n\n## User Preferences\n- ok\n\n## General Tips\n- ok\n\n## Topic Map\n- **life-writing**：合并诗歌与写诗实验 [topics/life-writing.md]\n",
  "merge_topics": [{"from": "llmexp", "into": "life-writing", "reason": "语义重合"}],
  "topic_updates": []
}`
			_ = json.NewEncoder(w).Encode(map[string]any{"choices": []map[string]any{{"message": map[string]string{"content": plan}}}})
			return
		}
		http.Error(w, "upstream failure", http.StatusBadGateway)
	}))
	defer failServer.Close()

	failClient := &ChatClient{BaseURL: failServer.URL, Model: "test", HTTPClient: failServer.Client()}
	if _, _, _, err := engine.runStage2MemorySummaryPass(context.Background(), failClient, mustTime(t, "2026-12-02T11:00:00Z"), false, nil); err == nil {
		t.Fatal("expected Stage 2B failure to abort pass")
	}
	activeAfterFail, err := engine.ListTopicCards()
	if err != nil {
		t.Fatal(err)
	}
	if len(activeAfterFail) != memoryMaxTopics {
		t.Fatalf("expected all %d active cards preserved on failure, got %d", memoryMaxTopics, len(activeAfterFail))
	}

	// Now run a succeeding pass that merges llmexp -> life-writing AND creates new-tenth in the freed slot.
	var sawMergeSource bool
	okCall := 0
	okServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		okCall++
		var reply string
		switch {
		case okCall == 1:
			reply = `{
  "memory_summary": "# Memory Summary\n\n## User Profile\n- akane\n\n## User Preferences\n- ok\n\n## General Tips\n- ok\n\n## Topic Map\n- **life-writing**：诗歌与写诗实验合卡 [topics/life-writing.md]\n- **new-tenth**：新项目主线 [topics/new-tenth.md]\n",
  "merge_topics": [{"from": "llmexp", "into": "life-writing", "reason": "语义重合"}],
  "topic_updates": [{"slug": "new-tenth", "title": "新项目主线", "scopes": ["project:github.com/tsukisic/new-proj"], "source_files": ["summaries/2026-12-02-antigravity-smerge-new.md"]}]
}`
		case strings.Contains(req.Messages[1].Content, "主题 slug：life-writing"):
			if strings.Contains(req.Messages[1].Content, "语料工程与作息相位审计") {
				sawMergeSource = true
			}
			reply = "# 诗歌与创作\n\n- 46 首诗歌审美 + 7810 条语料相位审计（并入自 llmexp）。"
		default:
			reply = "# 新项目主线\n\n- 占据腾出的第 10 卡槽。"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []map[string]any{{"message": map[string]string{"content": reply}}}})
	}))
	defer okServer.Close()

	okClient := &ChatClient{BaseURL: okServer.URL, Model: "test", HTTPClient: okServer.Client()}
	updated, _, _, err := engine.runStage2MemorySummaryPass(context.Background(), okClient, mustTime(t, "2026-12-02T11:05:00Z"), false, nil)
	if err != nil || !updated {
		t.Fatalf("Stage 2 merge+new pass failed: updated=%v err=%v", updated, err)
	}
	if !sawMergeSource {
		t.Fatal("expected Stage 2B compileTopicCard for life-writing to receive llmexp body")
	}
	active, err := engine.ListTopicCards()
	if err != nil {
		t.Fatal(err)
	}
	bySlug := topicCardsBySlug(active)
	if len(active) != memoryMaxTopics {
		t.Fatalf("expected %d active topics after merge+new, got %d", memoryMaxTopics, len(active))
	}
	if _, stillActive := bySlug["llmexp"]; stillActive {
		t.Fatal("expected llmexp archived out of active slots")
	}
	if _, hasNew := bySlug["new-tenth"]; !hasNew {
		t.Fatal("expected new-tenth created in freed slot")
	}
	if lw := bySlug["life-writing"]; !strings.Contains(strings.Join(lw.Scopes, ","), "llmexp") {
		t.Fatalf("expected life-writing to inherit llmexp scope, got %v", lw.Scopes)
	}
	if slotA := bySlug["slot-a"]; len(slotA.Related) != 1 || slotA.Related[0] != "life-writing" {
		t.Fatalf("expected slot-a related remapped from llmexp -> life-writing, got %v", slotA.Related)
	}
}

func TestFirstTurnJevTopicRoutingAndAmbiguousSessionDefer(t *testing.T) {
	engine, _, _ := sessionEngine(t)

	for _, card := range []MemoryTopicCard{
		{
			Slug:      "job-dsa",
			Title:     "求职与刷题",
			Scopes:    []string{"project:github.com/tsukisic/obsidian_lib"},
			UpdatedAt: "2026-12-02T09:00:00Z",
			Body:      "# 求职与刷题\n\n- 104 题题单与滑动窗口模板。",
		},
		{
			Slug:      "life-writing",
			Title:     "诗歌与形象",
			Scopes:    []string{"project:github.com/tsukisic/obsidian_lib"},
			UpdatedAt: "2026-12-02T09:30:00Z",
			Body:      "# 诗歌与形象\n\n- 46 首诗与 143 个视频多设备人脸镜像对齐基线。",
		},
		{
			Slug:      "gateway",
			Title:     "Gateway 网关",
			Scopes:    []string{"project:github.com/tsukisic/gateway"},
			UpdatedAt: "2026-12-02T08:00:00Z",
			Body:      "# Gateway 网关\n\n- v1.3.0 冻结，流式协议与异步对账。",
		},
		{
			Slug:      "toolchain-ops",
			Title:     "工具链与运维",
			Scopes:    []string{"global"},
			UpdatedAt: "2026-12-02T10:00:00Z",
			Body:      "# 工具链与运维\n\n- 代理出口 DNS 204 量化探针。",
		},
	} {
		if _, err := engine.writeTopicCard(card); err != nil {
			t.Fatal(err)
		}
	}

	var jevCalls atomic.Int32
	var sawFullBody atomic.Bool
	jevServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		jevCalls.Add(1)
		var req struct {
			Model     string                 `json:"model"`
			State     map[string]string      `json:"state"`
			Questions map[string]JevQuestion `json:"questions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode jev request: %v", err)
		}
		if strings.Contains(req.State["topic_life-writing"], "143 个视频多设备人脸镜像对齐") {
			sawFullBody.Store(true)
		}
		answers := make(map[string]JevAnswer, len(req.Questions))
		prompt := req.State["user_prompt"]
		for slug := range req.Questions {
			score := 0.05
			switch {
			case slug == "life-writing" && strings.Contains(prompt, "人脸镜像"):
				score = 0.64
			case slug == "toolchain-ops" && strings.Contains(prompt, "代理 DNS"):
				score = 0.81
			}
			answers[slug] = JevAnswer{Type: "noul", Noul: score}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"model": "typesafe/jev-latest", "answers": answers})
	}))
	defer jevServer.Close()
	engine.JevEndpoint = jevServer.URL

	// 1. Ambiguous multi-topic workspace (obsidian_lib matches job-dsa + life-writing):
	//    SessionStart defers cards so unrelated topics are not dumped upfront.
	ctxRes, err := engine.ContextForSession(ContextInput{
		Scope:                "project:github.com/tsukisic/obsidian_lib",
		SessionID:            "sess-obsidian",
		DeferAmbiguousTopics: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !ctxRes.TopicsDeferred || ctxRes.PrimaryTopicCount != 2 || len(ctxRes.Topics) != 0 {
		t.Fatalf("expected ambiguous obsidian_lib deferred at SessionStart, got deferred=%v primary=%d topics=%d",
			ctxRes.TopicsDeferred, ctxRes.PrimaryTopicCount, len(ctxRes.Topics))
	}

	// First prompt routes via Jev tier-C full card body and admits only life-writing.
	route1, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-obsidian",
		Scope:     "project:github.com/tsukisic/obsidian_lib",
		Prompt:    "帮我核对 143 个视频的人脸镜像对齐基线",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !route1.JevUsed || !route1.ShouldInject || len(route1.Hits) != 1 || route1.Hits[0].Slug != "life-writing" {
		t.Fatalf("unexpected first-turn route result: %+v", route1)
	}
	if !sawFullBody.Load() {
		t.Fatal("expected full card body inside Jev shared state")
	}

	// Second turn in the same session must be frozen (zero Jev calls).
	route2, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-obsidian",
		Scope:     "project:github.com/tsukisic/obsidian_lib",
		Prompt:    "再来聊聊代理 DNS 204 超时",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !route2.AlreadyRouted || route2.ShouldInject || jevCalls.Load() != 1 {
		t.Fatalf("expected session frozen after first turn, got route2=%+v calls=%d", route2, jevCalls.Load())
	}

	// 2. Unambiguous single-repo workspace (gateway): SessionStart loads gateway,
	//    and first-turn Jev incrementally supplements toolchain-ops without repeating gateway.
	gwCtx, err := engine.ContextForSession(ContextInput{
		Scope:                "project:github.com/tsukisic/gateway",
		SessionID:            "sess-gateway",
		DeferAmbiguousTopics: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if gwCtx.TopicsDeferred || len(gwCtx.Topics) != 1 || gwCtx.Topics[0].Slug != "gateway" {
		t.Fatalf("expected unambiguous gateway card admitted at SessionStart, got %+v", gwCtx)
	}
	gwRoute, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-gateway",
		Scope:     "project:github.com/tsukisic/gateway",
		Prompt:    "网关请求走代理 DNS 超时怎么排查",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !gwRoute.ShouldInject || len(gwRoute.Hits) != 1 || gwRoute.Hits[0].Slug != "toolchain-ops" {
		t.Fatalf("expected incremental toolchain-ops supplement, got %+v", gwRoute)
	}
	if _, scoredGateway := gwRoute.Scores["gateway"]; scoredGateway {
		t.Fatalf("already-injected gateway card should not be re-queried by Jev: %+v", gwRoute.Scores)
	}

	// 3. Degradation fallback: when Jev is down and SessionStart deferred obsidian_lib,
	//    first turn falls back to static cwd cards so workspace memory is not lost.
	engine.JevEndpoint = "http://127.0.0.1:1"
	_, err = engine.ContextForSession(ContextInput{
		Scope:                "project:github.com/tsukisic/obsidian_lib",
		SessionID:            "sess-degraded",
		DeferAmbiguousTopics: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	fbRoute, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-degraded",
		Scope:     "project:github.com/tsukisic/obsidian_lib",
		Prompt:    "帮我看看题单",
		TimeoutMs: 200,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !fbRoute.FallbackUsed || !fbRoute.ShouldInject || len(fbRoute.Hits) == 0 {
		t.Fatalf("expected static fallback on Jev failure, got %+v", fbRoute)
	}

	// 4. End-to-end hook wire format for Codex UserPromptSubmit & Antigravity PreInvocation.
	engine.JevEndpoint = jevServer.URL
	access := &memoryAccess{engine: engine}
	var stderr bytes.Buffer
	codexOut := hookDispatch(context.Background(), access,
		hookRequest{host: hookHostCodex, event: hookUserPrompt},
		hookPayload{SessionID: "sess-codex-hook", Cwd: "/tmp", Prompt: "代理 DNS 204 超时"},
		&stderr,
	)
	spec, _ := codexOut["hookSpecificOutput"].(map[string]any)
	if spec == nil || spec["hookEventName"] != "UserPromptSubmit" || !strings.Contains(spec["additionalContext"].(string), "toolchain-ops") {
		t.Fatalf("unexpected codex UserPromptSubmit hook output: %#v stderr=%s", codexOut, stderr.String())
	}

	agyOut := hookDispatch(context.Background(), access,
		hookRequest{host: hookHostAntigravity, event: hookPreInvocation, window: 50},
		hookPayload{ConversationID: "conv-agy-hook", WorkspacePaths: []string{"/tmp"}, InvocationNum: 1, LastUserInput: "人脸镜像对齐"},
		&stderr,
	)
	steps, _ := agyOut["injectSteps"].([]any)
	if len(steps) != 1 {
		t.Fatalf("expected 1 injectStep on agy first PreInvocation, got %#v", agyOut)
	}
}

func TestTopicArchiveAndRestoreRejectSymlinksProtectingAppendOnlySource(t *testing.T) {
	engine, _, memRoot := sessionEngine(t)
	now := mustTime(t, "2026-12-02T12:00:00Z")

	sumDir := filepath.Join(memRoot, memorySummariesDir)
	if err := os.MkdirAll(sumDir, 0o700); err != nil {
		t.Fatal(err)
	}
	keepSummary := filepath.Join(sumDir, "2026-12-02-keep.md")
	keepContent := "# append-only truth\n\nnever delete me\n"
	if err := os.WriteFile(keepSummary, []byte(keepContent), 0o600); err != nil {
		t.Fatal(err)
	}

	// Case A: Symlink inside core/topics pointing to an append-only summary in the same memory root.
	topicsDir := filepath.Join(memRoot, filepath.FromSlash(memoryTopicsDir))
	if err := os.MkdirAll(topicsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	evilActive := filepath.Join(topicsDir, "evil.md")
	if err := os.Symlink(keepSummary, evilActive); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ArchiveTopicCard("evil", "test", "", true, now); !errors.Is(err, errSymlinkPath) {
		t.Fatalf("expected symlink rejection on ArchiveTopicCard, got err=%v", err)
	}
	if got, err := os.ReadFile(keepSummary); err != nil || string(got) != keepContent {
		t.Fatalf("append-only summary damaged after rejected symlink archive: err=%v content=%q", err, string(got))
	}
	_ = os.Remove(evilActive)

	// Case B: Symlink inside core/topics/archive pointing to an append-only summary.
	archiveDir := filepath.Join(memRoot, filepath.FromSlash(memoryTopicsArchiveDir))
	if err := os.MkdirAll(archiveDir, 0o700); err != nil {
		t.Fatal(err)
	}
	evilArchive := filepath.Join(archiveDir, "evil2.md")
	if err := os.Symlink(keepSummary, evilArchive); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.RestoreTopicCard("evil2", now); !errors.Is(err, errSymlinkPath) {
		t.Fatalf("expected symlink rejection on RestoreTopicCard, got err=%v", err)
	}
	if got, err := os.ReadFile(keepSummary); err != nil || string(got) != keepContent {
		t.Fatalf("append-only summary damaged after rejected symlink restore: err=%v", err)
	}
	_ = os.Remove(evilArchive)

	// Case C: Archive directory itself replaced with a symlink to summaries/.
	if err := os.Remove(archiveDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(sumDir, archiveDir); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug:      "legit",
		Title:     "合法卡",
		UpdatedAt: "2026-12-02T10:00:00Z",
		Body:      "# 合法卡\n\n- ok",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ArchiveTopicCard("legit", "test", "", false, now); !errors.Is(err, errSymlinkPath) {
		t.Fatalf("expected symlinked archive dir rejection, got err=%v", err)
	}
}

func TestReadArchiveFallbackEnforcesSafeFSBoundary(t *testing.T) {
	engine, _, memRoot := sessionEngine(t)
	outsideDir := t.TempDir()
	secretPath := filepath.Join(outsideDir, "secret.md")
	if err := os.WriteFile(secretPath, []byte("TOP_SECRET_OUTSIDE_ROOT"), 0o600); err != nil {
		t.Fatal(err)
	}
	archiveDir := filepath.Join(memRoot, filepath.FromSlash(memoryTopicsArchiveDir))
	if err := os.MkdirAll(archiveDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secretPath, filepath.Join(archiveDir, "escaped.md")); err != nil {
		t.Fatal(err)
	}
	res, err := engine.Read("topics/escaped.md")
	if err == nil {
		t.Fatalf("expected SafeFS rejection on archive fallback symlink outside root, got content=%q", res.Content)
	}
	if !errors.Is(err, errOutsideRoots) {
		t.Fatalf("expected errOutsideRoots, got %v", err)
	}
}

func TestStage2MergeCarriesNewEvidenceRejectsConflictingRetireAndSyncsTopicMap(t *testing.T) {
	engine, _, memRoot := sessionEngine(t)

	for i := 0; i < 6; i++ {
		slug := fmt.Sprintf("slot-%c", rune('a'+i))
		if _, err := engine.writeTopicCard(MemoryTopicCard{
			Slug:      slug,
			Title:     "主题 " + slug,
			UpdatedAt: "2026-12-01T08:00:00Z",
			Body:      "# " + slug + "\n\n- 长期主线。",
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, card := range []MemoryTopicCard{
		{
			Slug:      "llmexp",
			Title:     "写诗实验",
			Scopes:    []string{"project:dir:/Users/akane/.t3/projects/llmexp"},
			UpdatedAt: "2026-12-01T09:00:00Z",
			Body:      "# 写诗实验\n\n- 旧语料结论。",
		},
		{
			Slug:      "life-writing",
			Title:     "诗歌与创作",
			Scopes:    []string{"project:github.com/tsukisic/obsidian_lib"},
			UpdatedAt: "2026-12-01T09:30:00Z",
			Body:      "# 诗歌与创作\n\n- 旧诗歌审美。",
		},
		{
			Slug:      "retire-me",
			Title:     "有新证据的卡",
			UpdatedAt: "2026-12-01T08:30:00Z",
			Body:      "# 有新证据的卡\n\n- 旧记录。",
		},
		{
			Slug:      "sibling",
			Title:     "兄弟主题卡",
			Related:   []string{"llmexp"},
			UpdatedAt: "2026-12-01T08:40:00Z",
			Body:      "# 兄弟主题卡\n\n- 关联 llmexp。",
		},
	} {
		if _, err := engine.writeTopicCard(card); err != nil {
			t.Fatal(err)
		}
	}

	sumDir := filepath.Join(memRoot, memorySummariesDir)
	if err := os.MkdirAll(sumDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sumFile := "2026-12-02-antigravity-sev-poem.md"
	sumBody := "---\nsession_id: sev\nagent: antigravity\ndomain: project\nscope: project:dir:/Users/akane/.t3/projects/llmexp\ntopic: 新写诗实验\ntopic_slug: llmexp\nupdated_at: \"2026-12-02T10:00:00Z\"\n---\n\n# 新写诗实验\n\nEVIDENCE_FROM_MERGED_SOURCE_CARD\n"
	if err := os.WriteFile(filepath.Join(sumDir, sumFile), []byte(sumBody), 0o600); err != nil {
		t.Fatal(err)
	}
	expRes, err := engine.AddMemory(context.Background(), MemoryAddInput{
		Scope: "global",
		Kind:  "decision",
		Title: "保留该主题",
		Text:  "EVIDENCE_FOR_RETIRE_CANDIDATE",
	})
	if err != nil {
		t.Fatal(err)
	}

	var lifeSawMergedEvidence bool
	var retireSawExplicit bool
	callNum := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		callNum++
		var reply string
		switch {
		case callNum == 1:
			// Deliberately list only 1 bloated line in Topic Map, route new evidence to llmexp
			// (being merged into life-writing) and retire-me (conflicting retire), and update sibling
			// with related:["llmexp"].
			reply = fmt.Sprintf(`{
  "memory_summary": "# Memory Summary\n\n## User Profile\n- akane\n\n## User Preferences\n- 简洁\n\n## General Tips\n- 稳健\n\n## Topic Map\n- **life-writing**：%s [topics/life-writing.md]\n",
  "merge_topics": [{"from": "llmexp", "into": "life-writing", "reason": "合并写诗与创作"}],
  "retire_topics": [{"slug": "retire-me", "reason": "误判不活跃"}],
  "topic_updates": [
    {"slug": "llmexp", "source_files": ["summaries/%s"], "notes": "本轮写诗新发现"},
    {"slug": "retire-me", "explicit_ids": [%q], "notes": "新决策"},
    {"slug": "sibling", "related": ["llmexp"], "notes": "同轮更新兄弟卡"}
  ]
}`, strings.Repeat("超长路标描述", 40), sumFile, expRes.ID)
		case strings.Contains(req.Messages[1].Content, "主题 slug：life-writing"):
			if strings.Contains(req.Messages[1].Content, "EVIDENCE_FROM_MERGED_SOURCE_CARD") &&
				strings.Contains(req.Messages[1].Content, "本轮写诗新发现") {
				lifeSawMergedEvidence = true
			}
			reply = "# 诗歌与创作\n\n- 已吸收旧 llmexp 与本轮新证据。"
		case strings.Contains(req.Messages[1].Content, "主题 slug：retire-me"):
			if strings.Contains(req.Messages[1].Content, "EVIDENCE_FOR_RETIRE_CANDIDATE") {
				retireSawExplicit = true
			}
			reply = "# 有新证据的卡\n\n- 吸收了本轮新显式记忆。"
		default:
			reply = "# 兄弟主题卡\n\n- 同轮更新完成。"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []map[string]any{{"message": map[string]string{"content": reply}}}})
	}))
	defer server.Close()

	client := &ChatClient{BaseURL: server.URL, Model: "test", HTTPClient: server.Client()}
	updated, _, _, err := engine.runStage2MemorySummaryPass(context.Background(), client, mustTime(t, "2026-12-02T11:30:00Z"), false, nil)
	if err != nil || !updated {
		t.Fatalf("Stage 2 pass failed: updated=%v err=%v", updated, err)
	}
	if !lifeSawMergedEvidence {
		t.Fatal("expected merge target life-writing to receive new evidence routed to merged source llmexp")
	}
	if !retireSawExplicit {
		t.Fatal("expected conflicting retire-me to stay active and consume its new explicit evidence")
	}
	active, err := engine.ListTopicCards()
	if err != nil {
		t.Fatal(err)
	}
	bySlug := topicCardsBySlug(active)
	if _, ok := bySlug["llmexp"]; ok {
		t.Fatal("expected llmexp archived after merge")
	}
	if _, ok := bySlug["retire-me"]; !ok {
		t.Fatal("expected retire-me NOT archived when new evidence existed in same pass")
	}
	if sib := bySlug["sibling"]; len(sib.Related) != 1 || sib.Related[0] != "life-writing" {
		t.Fatalf("expected sibling updated in same pass to keep remapped related [life-writing], got %v", sib.Related)
	}
	summaryRaw, err := os.ReadFile(filepath.Join(memRoot, filepath.FromSlash(memorySummaryFile)))
	if err != nil {
		t.Fatal(err)
	}
	if err := validateMemorySummaryTopicMap(string(summaryRaw), active); err != nil {
		t.Fatalf("published Topic Map failed strict parity/180B check: %v\n%s", err, string(summaryRaw))
	}

	// CLI retire must also keep memory_summary.md Topic Map in sync.
	if _, err := engine.ManageTopic(context.Background(), TopicManageInput{Action: "retire", Slug: "slot-f", Reason: "cli retire"}); err != nil {
		t.Fatalf("CLI retire failed: %v", err)
	}
	activeAfterCLI, _ := engine.ListTopicCards()
	summaryAfterCLI, _ := os.ReadFile(filepath.Join(memRoot, filepath.FromSlash(memorySummaryFile)))
	if err := validateMemorySummaryTopicMap(string(summaryAfterCLI), activeAfterCLI); err != nil {
		t.Fatalf("Topic Map out of sync after CLI retire: %v", err)
	}
	if strings.Contains(string(summaryAfterCLI), "topics/slot-f.md") {
		t.Fatalf("retired slug slot-f still listed in memory_summary.md")
	}

	// CLI merge --no-llm must reject combining oversized cards (> 10,000 B) BEFORE writing or archiving.
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug: "big-a", Title: "大卡A", Body: "# 大卡A\n\n" + strings.Repeat("甲", 2000),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug: "big-b", Title: "大卡B", Body: "# 大卡B\n\n" + strings.Repeat("乙", 2000),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ManageTopic(context.Background(), TopicManageInput{
		Action: "merge", From: "big-a", Into: "big-b", NoLLM: true,
	}); err == nil {
		t.Fatal("expected --no-llm merge exceeding 10,000 B hard limit to fail before writing")
	}
	activeAfterOversize, _ := engine.ListTopicCards()
	if _, ok := topicCardsBySlug(activeAfterOversize)["big-a"]; !ok {
		t.Fatal("expected big-a to remain active when --no-llm merge was rejected")
	}
}

func TestConcurrentMergeDetectsStaleSnapshotWithoutOverwriting(t *testing.T) {
	engine, _, _ := sessionEngine(t)
	for _, card := range []MemoryTopicCard{
		{Slug: "src-a", Title: "源A", Body: "# 源A\n\n- A独有结论。"},
		{Slug: "src-b", Title: "源B", Body: "# 源B\n\n- B独有结论。"},
		{Slug: "dst", Title: "目标", Body: "# 目标\n\n- 原始基线。"},
	} {
		if _, err := engine.writeTopicCard(card); err != nil {
			t.Fatal(err)
		}
	}

	aEntered := make(chan struct{})
	releaseA := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		prompt := req.Messages[1].Content
		if strings.Contains(prompt, "A独有结论") {
			close(aEntered)
			<-releaseA
			_ = json.NewEncoder(w).Encode(map[string]any{"choices": []map[string]any{{"message": map[string]string{"content": "# 目标\n\n- 仅含A（旧基线）。"}}}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []map[string]any{{"message": map[string]string{"content": "# 目标\n\n- 已并入B独有结论。"}}}})
	}))
	defer server.Close()

	engine.UpdateConfig(Config{APIBaseURL: server.URL, AgentModel: "test"})

	var errA error
	doneA := make(chan struct{})
	go func() {
		defer close(doneA)
		_, _, _, errA = engine.MergeTopicCards(context.Background(), "src-a", "dst", "merge A", false, true, mustTime(t, "2026-12-02T12:00:00Z"))
	}()

	<-aEntered
	// While A is mid-LLM, B merges into dst and commits first.
	if _, _, _, err := engine.MergeTopicCards(context.Background(), "src-b", "dst", "merge B", false, true, mustTime(t, "2026-12-02T12:00:01Z")); err != nil {
		t.Fatalf("merge B failed: %v", err)
	}
	close(releaseA)
	<-doneA

	if !errors.Is(errA, errTopicConcurrentConflict) {
		t.Fatalf("expected concurrent merge A to abort with errTopicConcurrentConflict, got %v", errA)
	}
	active, _ := engine.ListTopicCards()
	bySlug := topicCardsBySlug(active)
	if _, ok := bySlug["src-a"]; !ok {
		t.Fatal("expected src-a NOT archived when its merge aborted due to conflict")
	}
	if _, ok := bySlug["src-b"]; ok {
		t.Fatal("expected src-b archived after winning merge")
	}
	if !strings.Contains(bySlug["dst"].Body, "已并入B独有结论") {
		t.Fatalf("expected dst to preserve B's merged content, got: %s", bySlug["dst"].Body)
	}
}

func TestSessionBudgetRecordsOnlyAdmittedCardsPreservesAlwaysAndRespectsHostLimits(t *testing.T) {
	engine, _, memRoot := sessionEngine(t)
	if err := os.MkdirAll(filepath.Join(memRoot, "core"), 0o700); err != nil {
		t.Fatal(err)
	}
	// Write a 9 KB summary so 3 large cards cannot all fit inside hookContextBytes (28 KB).
	summary := "# Memory Summary\n\n## User Profile\n- akane\n\n## User Preferences\n- ok\n\n## General Tips\n- " + strings.Repeat("长基线规则", 580) + "\n\n## Topic Map\n- ok\n"
	if err := os.WriteFile(filepath.Join(memRoot, filepath.FromSlash(memorySummaryFile)), []byte(summary), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Ambiguous obsidian_lib with 3 matching primaries + 1 always:true card that ALSO matches obsidian_lib.
	for _, card := range []MemoryTopicCard{
		{Slug: "obs-1", Title: "Obs 1", Scopes: []string{"project:github.com/tsukisic/obsidian_lib", "obsidian_lib"}, UpdatedAt: "2026-12-02T10:00:00Z", Body: "# Obs 1\n\n- card1"},
		{Slug: "obs-2", Title: "Obs 2", Scopes: []string{"project:github.com/tsukisic/obsidian_lib", "obsidian_lib"}, UpdatedAt: "2026-12-02T09:50:00Z", Body: "# Obs 2\n\n- card2"},
		{Slug: "obs-3", Title: "Obs 3", Scopes: []string{"project:github.com/tsukisic/obsidian_lib", "obsidian_lib"}, UpdatedAt: "2026-12-02T09:40:00Z", Body: "# Obs 3\n\n- card3"},
		{Slug: "pinned", Title: "常驻卡", Scopes: []string{"project:github.com/tsukisic/obsidian_lib", "obsidian_lib"}, Always: true, UpdatedAt: "2026-12-01T08:00:00Z", Body: "# 常驻卡\n\n- 永远注入"},
		// Unambiguous repo with 1 primary (9 KB) + 2 related (9 KB each): 2nd related overflows 28 KB.
		{Slug: "repo-main", Title: "主仓", Scopes: []string{"project:github.com/tsukisic/single"}, Related: []string{"rel-1", "rel-2"}, Body: "# 主仓\n\n" + strings.Repeat("主", 3000) + " TAIL_MAIN"},
		{Slug: "rel-1", Title: "关联1", Body: "# 关联1\n\n" + strings.Repeat("甲", 3000) + " TAIL_REL1"},
		{Slug: "rel-2", Title: "关联2", Body: "# 关联2\n\n" + strings.Repeat("乙", 3000) + " TAIL_REL2"},
	} {
		if _, err := engine.writeTopicCard(card); err != nil {
			t.Fatal(err)
		}
	}

	// P1-6: Ambiguous deferred session MUST still keep always:true even though it matched scope and 3 primaries existed.
	obsCtx, err := engine.ContextForSession(ContextInput{
		Scope:                "project:github.com/tsukisic/obsidian_lib",
		SessionID:            "sess-always",
		DeferAmbiguousTopics: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !obsCtx.TopicsDeferred || len(obsCtx.Topics) != 1 || obsCtx.Topics[0].Slug != "pinned" {
		t.Fatalf("expected pinned always:true card preserved in deferred branch, got %+v", obsCtx.Topics)
	}

	// P1-4: Only cards that actually fit in 28 KB budget get recorded in hook_windows.InjectedTopics.
	singleCtx, err := engine.ContextForSession(ContextInput{
		Scope:                "project:github.com/tsukisic/single",
		SessionID:            "sess-budget",
		DeferAmbiguousTopics: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(singleCtx.InjectedTopics) >= 3 {
		t.Fatalf("expected budget to omit at least one 9KB related card, got injected=%v", singleCtx.InjectedTopics)
	}
	win, err := engine.loadHookWindow("sess-budget", "project:github.com/tsukisic/single")
	if err != nil {
		t.Fatal(err)
	}
	if len(win.InjectedTopics) != len(singleCtx.InjectedTopics) {
		t.Fatalf("hook_windows recorded %v != actually injected %v", win.InjectedTopics, singleCtx.InjectedTopics)
	}

	// P1-4b: When 3 cards are already injected, RouteTopics must NOT inject a 4th card or call Jev.
	var jevCalls atomic.Int32
	jevServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		jevCalls.Add(1)
		var req struct {
			Questions map[string]JevQuestion `json:"questions"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		ans := make(map[string]JevAnswer, len(req.Questions))
		for slug := range req.Questions {
			ans[slug] = JevAnswer{Type: "noul", Noul: 0.9}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"model": "jev-test", "answers": ans})
	}))
	defer jevServer.Close()
	engine.JevEndpoint = jevServer.URL

	if err := engine.recordSessionInjectedTopics("sess-full3", "global", []string{"obs-1", "obs-2", "obs-3"}); err != nil {
		t.Fatal(err)
	}
	fullRes, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-full3",
		Scope:     "global",
		Prompt:    "任何问题",
	})
	if err != nil {
		t.Fatal(err)
	}
	if fullRes.ShouldInject || jevCalls.Load() != 0 {
		t.Fatalf("expected 0 Jev calls and no 4th card when 3 already injected, got res=%+v calls=%d", fullRes, jevCalls.Load())
	}

	// P1-5: Claude Code 10,000-rune limit: 2 ASCII cards of 6,000 runes each -> only 1 whole card admitted with intact tail.
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug: "ascii-a", Title: "ASCII A", Body: "# ASCII A\n\n" + strings.Repeat("a", 5800) + " END_ASCII_A",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug: "ascii-b", Title: "ASCII B", Body: "# ASCII B\n\n" + strings.Repeat("b", 5800) + " END_ASCII_B",
	}); err != nil {
		t.Fatal(err)
	}
	claudeRes, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-claude-rune",
		Host:      hookHostClaude,
		Scope:     "global",
		Prompt:    "check ascii cards",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !claudeRes.ShouldInject {
		t.Fatal("expected at least 1 card admitted for Claude")
	}
	if runes := utf8.RuneCountInString(claudeRes.AdditionalContext); runes > 10000 {
		t.Fatalf("Claude additionalContext exceeded 10,000 runes: %d", runes)
	}
	for _, hit := range claudeRes.Hits {
		if hit.Slug == "ascii-a" && !strings.Contains(claudeRes.AdditionalContext, "END_ASCII_A") {
			t.Fatal("admitted card ascii-a tail was truncated")
		}
		if hit.Slug == "ascii-b" && !strings.Contains(claudeRes.AdditionalContext, "END_ASCII_B") {
			t.Fatal("admitted card ascii-b tail was truncated")
		}
	}

	// P1-8: Old hook config without --route-topics keeps static cards on ambiguous directory.
	access := &memoryAccess{engine: engine}
	var stderr bytes.Buffer
	oldOut := hookDispatch(context.Background(), access,
		hookRequest{host: hookHostCodex, event: hookSessionStart, routeTopics: false},
		hookPayload{SessionID: "sess-legacy", Cwd: "/Users/akane/project/obsidian_lib"},
		&stderr,
	)
	oldSpec, _ := oldOut["hookSpecificOutput"].(map[string]any)
	if oldSpec == nil || !strings.Contains(oldSpec["additionalContext"].(string), "Obs 1") {
		t.Fatalf("expected legacy session-start without --route-topics to keep static workspace cards, got %#v", oldOut)
	}
	newOut := hookDispatch(context.Background(), access,
		hookRequest{host: hookHostCodex, event: hookSessionStart, routeTopics: true},
		hookPayload{SessionID: "sess-modern", Cwd: "/Users/akane/project/obsidian_lib"},
		&stderr,
	)
	newSpec, _ := newOut["hookSpecificOutput"].(map[string]any)
	if newSpec == nil || strings.Contains(newSpec["additionalContext"].(string), "Obs 1") || !strings.Contains(newSpec["additionalContext"].(string), "常驻卡") {
		t.Fatalf("expected --route-topics session-start to defer obs cards while keeping always:true, got %#v", newOut)
	}
}

func TestConcurrentRouteTopicsClaimsOnceBatchesFullBodiesAndRejectsMalformedJev(t *testing.T) {
	engine, _, _ := sessionEngine(t)

	// Create 10 near-10KB cards (total ~95KB > 90KB JSON cap) with a unique needle at the very tail of card-10.
	for i := 1; i <= memoryMaxTopics; i++ {
		slug := fmt.Sprintf("card-%02d", i)
		tail := fmt.Sprintf(" TAIL_MARKER_%02d", i)
		body := fmt.Sprintf("# Card %02d\n\n%s%s", i, strings.Repeat("x", 9400), tail)
		if _, err := engine.writeTopicCard(MemoryTopicCard{
			Slug:   slug,
			Title:  fmt.Sprintf("Card %02d", i),
			Scopes: []string{"project:github.com/tsukisic/obsidian_lib"},
			Body:   body,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// P1-9: Batching preserves full bodies (including TAIL_MARKER_10) while keeping every JSON payload <= 90,000 B.
	var batchCount atomic.Int32
	var sawCard10Tail atomic.Bool
	var maxSeenPayload atomic.Int64
	batchServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if int64(len(raw)) > maxSeenPayload.Load() {
			maxSeenPayload.Store(int64(len(raw)))
		}
		batchCount.Add(1)
		var req struct {
			State     map[string]string      `json:"state"`
			Questions map[string]JevQuestion `json:"questions"`
		}
		_ = json.Unmarshal(raw, &req)
		if strings.Contains(req.State["topic_card-10"], "TAIL_MARKER_10") {
			sawCard10Tail.Store(true)
		}
		ans := make(map[string]JevAnswer, len(req.Questions))
		for slug := range req.Questions {
			score := 0.05
			if slug == "card-10" {
				score = 0.88
			}
			ans[slug] = JevAnswer{Type: "noul", Noul: score}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"model": "jev-1.14.0", "answers": ans})
	}))
	defer batchServer.Close()
	engine.JevEndpoint = batchServer.URL

	res, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-batch",
		Scope:     "project:github.com/tsukisic/obsidian_lib",
		Prompt:    "find TAIL_MARKER_10",
		TimeoutMs: 4000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if batchCount.Load() < 2 {
		t.Fatalf("expected >=2 full-body Jev batches for 10x9.4KB cards, got %d", batchCount.Load())
	}
	if maxSeenPayload.Load() > topicRouteMaxPayloadBytes {
		t.Fatalf("Jev JSON payload exceeded %d bytes: %d", topicRouteMaxPayloadBytes, maxSeenPayload.Load())
	}
	if !sawCard10Tail.Load() || !res.ShouldInject || len(res.Hits) != 1 || res.Hits[0].Slug != "card-10" {
		t.Fatalf("expected untruncated card-10 tail to route cleanly, sawTail=%v res=%+v", sawCard10Tail.Load(), res)
	}

	// P1-7: Concurrent RouteTopics calls for the same session must fire Jev ONLY ONCE.
	var concurrentJevCalls atomic.Int32
	slowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		concurrentJevCalls.Add(1)
		time.Sleep(80 * time.Millisecond)
		var req struct {
			Questions map[string]JevQuestion `json:"questions"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		ans := make(map[string]JevAnswer, len(req.Questions))
		for slug := range req.Questions {
			score := 0.05
			if slug == "card-01" {
				score = 0.77
			}
			ans[slug] = JevAnswer{Type: "noul", Noul: score}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"model": "jev-1.14.0", "answers": ans})
	}))
	defer slowServer.Close()
	engine.JevEndpoint = slowServer.URL

	// Use 1 small card to test single-batch concurrent claim cleanly.
	engine2, _, _ := sessionEngine(t)
	engine2.JevEndpoint = slowServer.URL
	if _, err := engine2.writeTopicCard(MemoryTopicCard{Slug: "card-01", Title: "Card 01", Body: "# Card 01\n\n- body"}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	results := make([]TopicRouteResult, 2)
	errs := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = engine2.RouteTopics(context.Background(), TopicRouteInput{
				SessionID: "sess-race",
				Scope:     "global",
				Prompt:    "trigger card-01",
				TimeoutMs: 2000,
			})
		}(i)
	}
	wg.Wait()
	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("concurrent RouteTopics errors: %v, %v", errs[0], errs[1])
	}
	if concurrentJevCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 Jev call across concurrent session requests, got %d", concurrentJevCalls.Load())
	}
	injectedCount := 0
	for _, r := range results {
		if r.ShouldInject {
			injectedCount++
		}
	}
	if injectedCount != 1 {
		t.Fatalf("expected exactly 1 injection across concurrent requests, got %d (%+v)", injectedCount, results)
	}

	// P2-3: HTTP 200 with missing or wrong-type answers must degrade to static fallback instead of freezing calibrated 0.
	badJev := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model":   "jev-1.14.0",
			"answers": map[string]any{"card-01": map[string]any{"type": "score", "score": 0.9}},
		})
	}))
	defer badJev.Close()
	engine2.JevEndpoint = badJev.URL
	if _, err := engine2.writeTopicCard(MemoryTopicCard{
		Slug: "card-01", Title: "Card 01", Scopes: []string{"project:github.com/tsukisic/obsidian_lib"}, Body: "# Card 01\n\n- body",
	}); err != nil {
		t.Fatal(err)
	}
	badRes, err := engine2.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-malformed-jev",
		Scope:     "project:github.com/tsukisic/obsidian_lib",
		Prompt:    "check fallback",
	})
	if err != nil {
		t.Fatal(err)
	}
	if badRes.JevUsed || badRes.JevDegraded == "" || !badRes.FallbackUsed || !badRes.ShouldInject {
		t.Fatalf("expected malformed HTTP 200 Jev response to trigger static fallback, got %+v", badRes)
	}
}

func TestMultiArchiveVersionSelectsLatestAndConcurrentMigrationSafe(t *testing.T) {
	engine, _, _ := sessionEngine(t)

	// P2-1: Archive v1 (foo.md at T1), recreate and archive v2 (foo-20261202-120500.md at T2).
	if _, err := engine.writeTopicCard(MemoryTopicCard{Slug: "foo", Title: "Foo", Body: "# Foo\n\n- VERSION_ONE"}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ArchiveTopicCard("foo", "first archive", "", false, mustTime(t, "2026-12-02T12:00:00Z")); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.writeTopicCard(MemoryTopicCard{Slug: "foo", Title: "Foo", Body: "# Foo\n\n- VERSION_TWO"}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ArchiveTopicCard("foo", "second archive", "", false, mustTime(t, "2026-12-02T12:05:00Z")); err != nil {
		t.Fatal(err)
	}

	readRes, err := engine.Read("topics/foo.md")
	if err != nil || !strings.Contains(readRes.Content, "VERSION_TWO") {
		t.Fatalf("expected Read fallback to return newest archive VERSION_TWO, got res=%+v err=%v", readRes, err)
	}
	restored, err := engine.RestoreTopicCard("foo", mustTime(t, "2026-12-02T12:10:00Z"))
	if err != nil || !strings.Contains(restored.Body, "VERSION_TWO") {
		t.Fatalf("expected RestoreTopicCard to restore newest archive VERSION_TWO, got card=%+v err=%v", restored, err)
	}

	// P2-4: Concurrent ensureColumn on an older database missing the new columns succeeds cleanly.
	dbPath := filepath.Join(t.TempDir(), "legacy.db")
	legacyStore, err := openStore(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = legacyStore.db.Exec(`DROP TABLE hook_windows; CREATE TABLE hook_windows (
		session_id TEXT PRIMARY KEY,
		scope TEXT,
		tool_count INTEGER,
		error_count INTEGER,
		recent_files_json TEXT,
		recent_errors_json TEXT,
		last_injected_json TEXT,
		updated_at TEXT
	);`)
	if err != nil {
		t.Fatal(err)
	}
	_ = legacyStore.close()

	var wg sync.WaitGroup
	openErrs := make([]error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			s, err := openStore(dbPath)
			openErrs[idx] = err
			if s != nil {
				_ = s.close()
			}
		}(i)
	}
	wg.Wait()
	for i, err := range openErrs {
		if err != nil {
			t.Fatalf("concurrent openStore[%d] failed: %v", i, err)
		}
	}
}
