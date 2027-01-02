package memory

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestRouteTopicsLowSignalAndSystemGatesDoNotCallModelOrPolluteHash(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug: "alpha", Title: "Alpha 主题", Scopes: []string{memoryGlobalScope}, Body: "# Alpha\n\n- alpha routing body",
	}); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	var lastPrompt atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var req struct {
			State map[string]string `json:"state"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode jev: %v", err)
		}
		lastPrompt.Store(req.State["user_prompt"])
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model":   "jev-test",
			"answers": map[string]any{"alpha": map[string]any{"type": "noul", "noul": 0.93}},
		})
	}))
	defer server.Close()
	engine.JevEndpoint = server.URL

	gated := []string{
		"",
		"ok",
		"好的！",
		"继续吧",
		"[image]",
		"[Image #1]",
		"/compact",
		"/clear",
		"/reset",
		"/help",
		"Update on pull request #88",
		"Generate a title for this conversation: 测试",
		"<subagent_notification>done</subagent_notification>",
	}
	for i, prompt := range gated {
		session := fmt.Sprintf("sess-gated-%d", i)
		result, err := engine.RouteTopics(context.Background(), TopicRouteInput{
			SessionID: session,
			Scope:     memoryGlobalScope,
			Prompt:    prompt,
		})
		if err != nil {
			t.Fatalf("prompt %q: %v", prompt, err)
		}
		if result.ShouldInject || len(result.Hits) != 0 || len(result.Scores) != 0 || result.AdditionalContext != "" {
			t.Fatalf("gated prompt %q routed: %+v", prompt, result)
		}
		var rows int
		if err := store.db.QueryRow(`SELECT COUNT(*) FROM route_state WHERE session_id = ?`, session).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if rows != 0 {
			t.Fatalf("gated prompt %q polluted route_state", prompt)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("gated prompts called model %d times", calls.Load())
	}

	// Normalize before hashing: two raw variants with the same stripped prompt
	// collapse into one route, and the model sees only the stripped text.
	rawA := "<dura-memory>old injected block</dura-memory>\n请帮我核对记忆路由阈值与降级行为"
	rawB := "<runtime_info>another wrapper</runtime_info>\n请帮我核对记忆路由阈值与降级行为"
	first, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-normalized", Scope: memoryGlobalScope, Prompt: rawA,
	})
	if err != nil || !first.ShouldInject {
		t.Fatalf("normalized prompt did not route: %+v err=%v", first, err)
	}
	if got := lastPrompt.Load().(string); got != "请帮我核对记忆路由阈值与降级行为" {
		t.Fatalf("model saw unstripped prompt: %q", got)
	}
	// Hash includes eventID prefix (empty) plus normalized prompt. Verify
	// dedupe across raw variants, proving raw was not hashed.
	second, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-normalized", Scope: memoryGlobalScope, Prompt: rawB,
	})
	if err != nil || !second.AlreadyRouted || second.ShouldInject {
		t.Fatalf("normalized duplicate should be AlreadyRouted: %+v err=%v", second, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("normalized duplicate called model again: calls=%d", calls.Load())
	}
}

func TestRouteTopicsNormalizedPromptTruncation(t *testing.T) {
	t.Parallel()
	engine, _, _ := sessionEngine(t)
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug: "alpha", Title: "Alpha", Scopes: []string{memoryGlobalScope}, Body: "# Alpha\n\n- body",
	}); err != nil {
		t.Fatal(err)
	}
	var seenLen atomic.Int32
	var seenPrefix atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			State map[string]string `json:"state"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode: %v", err)
		}
		prompt := req.State["user_prompt"]
		seenLen.Store(int32(len(prompt)))
		if len(prompt) > 10 {
			seenPrefix.Store(prompt[:10])
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model":   "jev-test",
			"answers": map[string]any{"alpha": map[string]any{"type": "noul", "noul": 0.9}},
		})
	}))
	defer server.Close()
	engine.JevEndpoint = server.URL

	raw := "<t3_code_instructions>huge noise</t3_code_instructions>\n" + strings.Repeat("路由截断测试", 500)
	if _, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-truncate", Scope: memoryGlobalScope, Prompt: raw, TimeoutMs: 3000,
	}); err != nil {
		t.Fatal(err)
	}
	if got := seenLen.Load(); got <= 0 || got > topicRoutePromptBytes {
		t.Fatalf("routed prompt bytes = %d, want <= %d", got, topicRoutePromptBytes)
	}
	if got := seenPrefix.Load().(string); strings.HasPrefix(got, "<") {
		t.Fatalf("truncated prompt still has envelope prefix: %q", got)
	}
}

func TestRouteTopicsStickySkipsDelegatedSubagentSession(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug: "alpha", Title: "Alpha", Scopes: []string{memoryGlobalScope}, Body: "# Alpha\n\n- body",
	}); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model":   "jev-test",
			"answers": map[string]any{"alpha": map[string]any{"type": "noul", "noul": 0.92}},
		})
	}))
	defer server.Close()
	engine.JevEndpoint = server.URL

	delegated := `[T3 Code: the agent in T3 thread "68fd" sent this message, not the user.] Act as the implementation sub-agent.`
	result, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-subagent", Scope: memoryGlobalScope, Prompt: delegated,
	})
	if err != nil || result.ShouldInject || len(result.Hits) != 0 || calls.Load() != 0 {
		t.Fatalf("delegated prompt should silently skip without model call: %+v calls=%d err=%v", result, calls.Load(), err)
	}
	var skipped int
	if err := store.db.QueryRow(`SELECT skipped FROM route_state WHERE session_id = 'sess-subagent'`).Scan(&skipped); err != nil || skipped != 1 {
		t.Fatalf("delegated prompt did not persist skipped=1: skipped=%d err=%v", skipped, err)
	}
	// Subsequent normal-looking turns in the same subagent session stay skipped.
	followUp, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-subagent", Scope: memoryGlobalScope, Prompt: "请帮我核对一个重要的记忆路由问题",
	})
	if err != nil || followUp.ShouldInject || len(followUp.Hits) != 0 || calls.Load() != 0 {
		t.Fatalf("sticky skipped session routed on follow-up: %+v calls=%d err=%v", followUp, calls.Load(), err)
	}
	// A different session still routes normally.
	human, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-human", Scope: memoryGlobalScope, Prompt: "请帮我核对一个重要的记忆路由问题",
	})
	if err != nil || !human.ShouldInject || len(human.Hits) != 1 || calls.Load() != 1 {
		t.Fatalf("human session should route normally: %+v calls=%d err=%v", human, calls.Load(), err)
	}
}

func TestRouteTopicsThreshold070AndSilentDegradeMetadata(t *testing.T) {
	t.Parallel()
	if topicRouteDefaultThreshold != 0.70 {
		t.Fatalf("default threshold = %v, want 0.70", topicRouteDefaultThreshold)
	}
	engine, _, _ := sessionEngine(t)
	card := MemoryTopicCard{Slug: "alpha", Title: "Alpha", Scopes: []string{memoryGlobalScope}, Body: "# Alpha\n\n- body"}
	if _, err := engine.writeTopicCard(card); err != nil {
		t.Fatal(err)
	}
	systemPrompt := buildTopicRouteChatSystemPrompt("project:x/y", []MemoryTopicCard{card})
	for _, want := range []string{">= 0.70", "< 0.70", "scope_kind: domain"} {
		if !strings.Contains(systemPrompt, want) {
			t.Fatalf("chat route prompt missing %q:\n%s", want, systemPrompt)
		}
	}
	if strings.Contains(systemPrompt, "0.45") {
		t.Fatalf("old threshold leaked into prompt:\n%s", systemPrompt)
	}

	var mode atomic.Value
	mode.Store("low")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			State     map[string]string `json:"state"`
			Questions map[string]struct {
				Prompt string `json:"prompt"`
			} `json:"questions"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		score := 0.69
		if mode.Load().(string) == "high" {
			score = 0.71
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model":   "jev-test",
			"answers": map[string]any{"alpha": map[string]any{"type": "noul", "noul": score}},
		})
	}))
	defer server.Close()
	engine.JevEndpoint = server.URL

	low, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-threshold", Scope: memoryGlobalScope, Prompt: "检查默认阈值下的低分结果",
	})
	if err != nil || low.ShouldInject || len(low.Hits) != 0 {
		t.Fatalf("score 0.69 should not inject: %+v err=%v", low, err)
	}
	mode.Store("high")
	high, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-threshold", Scope: memoryGlobalScope, Prompt: "检查默认阈值下的高分结果",
	})
	if err != nil || !high.ShouldInject || len(high.Hits) != 1 {
		t.Fatalf("score 0.71 should inject: %+v err=%v", high, err)
	}

	// Degraded routing must carry only JevDegraded metadata, never an injected
	// degradation notice in AdditionalContext.
	engine.JevEndpoint = "http://127.0.0.1:1"
	degraded, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-silent-degrade", Scope: memoryGlobalScope, Prompt: "请检查降级时的静默行为", TimeoutMs: 200,
	})
	if err != nil {
		t.Fatal(err)
	}
	if degraded.JevDegraded == "" || degraded.ShouldInject || degraded.AdditionalContext != "" || len(degraded.Hits) != 0 {
		t.Fatalf("degraded route not silent: %+v", degraded)
	}
	if strings.Contains(fmt.Sprintf("%+v", degraded), "主题路由降级") {
		t.Fatalf("degraded route leaked notice text: %+v", degraded)
	}
}

func TestBuildTopicRouteChatCardProfileBoundedBytes(t *testing.T) {
	t.Parallel()
	body := "# Big Card\n\n## 定位与阶段\n" + strings.Repeat("很长正文。", 1500) + "\n## 关键决策\n- d\n## 指针\n- p\nTAIL_SHOULD_NOT_APPEAR\n"
	card := MemoryTopicCard{
		Slug:      "big-card",
		Title:     strings.Repeat("超长标题", 40),
		ScopeKind: "project",
		Scopes:    []string{"project:github.com/example/" + strings.Repeat("x", 200)},
		Related:   []string{"other", "third", strings.Repeat("r", 100)},
		Preview:   strings.Repeat("预览文本", 100),
		Body:      body,
	}
	profile := buildTopicRouteChatCardProfile(card)
	if len(profile) > topicRouteChatCardBytes {
		t.Fatalf("profile bytes = %d, want <= %d", len(profile), topicRouteChatCardBytes)
	}
	for _, want := range []string{"=== TOPIC: big-card ===", "title:", "scope_kind: project", "scopes:", "related:", "preview:", "headings:", "定位与阶段", "关键决策", "指针"} {
		if !strings.Contains(profile, want) {
			t.Fatalf("profile missing %q:\n%s", want, profile)
		}
	}
	if strings.Contains(profile, "TAIL_SHOULD_NOT_APPEAR") {
		t.Fatalf("profile leaked full body tail:\n%s", profile)
	}

	// Normal-sized card keeps every field comfortably inside the bound.
	normal := MemoryTopicCard{
		Slug: "normal", Title: "普通主题", ScopeKind: "personal",
		Scopes: []string{"global"}, Related: []string{"sibling"}, Preview: "一句话预览",
		Body: "# 普通主题\n\n## 背景\n内容\n## 指针\n- p\n",
	}
	np := buildTopicRouteChatCardProfile(normal)
	if len(np) > topicRouteChatCardBytes || !strings.Contains(np, "scope_kind: personal") || !strings.Contains(np, "headings: 背景；指针") {
		t.Fatalf("normal profile wrong (%d bytes):\n%s", len(np), np)
	}
}

func TestRouteTopicsFiltersPersonalCardsInProjectWorkspace(t *testing.T) {
	t.Parallel()
	engine, _, _ := sessionEngine(t)
	scope := "project:github.com/example/routed"
	for _, card := range []MemoryTopicCard{
		{Slug: "personal-card", Title: "个人卡", ScopeKind: "personal", Scopes: []string{"global"}, Body: "# 个人卡\n\n- personal"},
		{Slug: "project-card", Title: "项目卡", Scopes: []string{scope}, Body: "# 项目卡\n\n- project"},
	} {
		if _, err := engine.writeTopicCard(card); err != nil {
			t.Fatal(err)
		}
	}
	var queried atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Questions map[string]any `json:"questions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode: %v", err)
		}
		slugs := make([]string, 0, len(req.Questions))
		for slug := range req.Questions {
			slugs = append(slugs, slug)
		}
		queried.Store(strings.Join(slugs, ","))
		answers := make(map[string]any, len(req.Questions))
		for slug := range req.Questions {
			answers[slug] = map[string]any{"type": "noul", "noul": 0.92}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"model": "jev-test", "answers": answers})
	}))
	defer server.Close()
	engine.JevEndpoint = server.URL

	res, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-project-filter", Scope: scope, Prompt: "请检查当前项目路由行为",
	})
	if err != nil || !res.ShouldInject || len(res.Hits) != 1 || res.Hits[0].Slug != "project-card" {
		t.Fatalf("personal card leaked or project card missed: %+v err=%v", res, err)
	}
	if got := queried.Load().(string); got != "project-card" {
		t.Fatalf("personal card was sent to model: %q", got)
	}
}
