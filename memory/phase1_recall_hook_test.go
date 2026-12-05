package memory

import (
	"context"
	"database/sql"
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

func TestCrossScopeRevisionRecallPositiveAndNegative(t *testing.T) {
	engine, store, _ := testEngine(t)
	scopeA := "project:github.com/tsukisic/project-a"
	scopeB := "project:github.com/tsukisic/project-b"

	// 1. Migrated memory: old global anchor -> superseded global v1 -> active project-a v2.
	seedMemory(t, store, "m_dock", []seedRevision{
		{id: "r_dock_v1", scope: memoryGlobalScope, title: "双 Dock 图标", status: "superseded",
			content: "旧做法：手动 kill 重复进程", from: "2026-11-20T01:00:00Z"},
		{id: "r_dock_v2", parent: "r_dock_v1", scope: scopeA, title: "双 Dock 图标根治", status: "active",
			content: "启动前在 dataRoot 获取 control.lock 文件锁，阻止重复 GUI 实例。", from: "2026-11-28T01:00:00Z"},
	}, []MemoryAnchor{{
		ID: "a_dock_old", RevisionID: "r_dock_v1", Scope: memoryGlobalScope,
		Type: "error_symptom", Signature: "双 Dock 图标同时出现导致 query.sock 被覆盖", Weight: 1.3,
	}})

	// 2. Ambiguous migration: two active descendants from one parent -> must skip, never guess.
	seedMemory(t, store, "m_ambig", []seedRevision{
		{id: "r_amb_v1", scope: memoryGlobalScope, title: "分叉坑", status: "superseded",
			content: "旧假设", from: "2026-11-20T01:00:00Z"},
		{id: "r_amb_v2a", parent: "r_amb_v1", scope: scopeA, title: "分支 A", status: "active",
			content: "方案 A", from: "2026-11-28T01:00:00Z"},
		{id: "r_amb_v2b", parent: "r_amb_v1", scope: scopeB, title: "分支 B", status: "active",
			content: "方案 B", from: "2026-11-28T02:00:00Z"},
	}, []MemoryAnchor{{
		ID: "a_ambig", RevisionID: "r_amb_v1", Scope: memoryGlobalScope,
		Type: "error_symptom", Signature: "ambiguous_fork_symptom_xyz", Weight: 1.3,
	}})

	// 3. Invalidated migration chain: v1 superseded -> v2 invalidated -> must not resolve.
	seedMemory(t, store, "m_dead_chain", []seedRevision{
		{id: "r_inv_v1", scope: memoryGlobalScope, title: "已作废链", status: "superseded",
			content: "旧内容", from: "2026-11-20T01:00:00Z"},
		{id: "r_inv_v2", parent: "r_inv_v1", scope: scopeA, title: "已作废链", status: "invalidated",
			content: "已作废内容", from: "2026-11-28T01:00:00Z"},
	}, []MemoryAnchor{{
		ID: "a_dead_chain", RevisionID: "r_inv_v1", Scope: memoryGlobalScope,
		Type: "error_symptom", Signature: "invalidated_chain_symptom_xyz", Weight: 1.3,
	}})

	// Positive case 1: explicit global recall follows parent_id to active project-a head.
	globalRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: memoryGlobalScope,
		Query: "双 Dock 图标",
		Mode:  "anchor",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(globalRes.Hits) != 1 {
		t.Fatalf("explicit global recall expected 1 hit, got %+v", globalRes.Hits)
	}
	hit := globalRes.Hits[0]
	if hit.HeadRevisionID != "r_dock_v2" || hit.Scope != scopeA || hit.MatchedAnchor.ID != "a_dock_old" || hit.MatchedRevisionID != "r_dock_v1" {
		t.Fatalf("unexpected migrated hit: %+v", hit)
	}
	if !strings.Contains(hit.PromptHint, "global") || !strings.Contains(hit.PromptHint, scopeA) {
		t.Fatalf("PromptHint should show scope migration: %q", hit.PromptHint)
	}

	// Positive case 2: cross-domain mode="all" from project-b also resolves migrated head.
	allRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: scopeB,
		Query: "双 Dock 图标",
		Mode:  "all",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(allRes.Hits) == 0 || allRes.Hits[0].HeadRevisionID != "r_dock_v2" || allRes.Hits[0].MatchedAnchor.ID != "a_dock_old" {
		t.Fatalf("mode=all recall expected migrated head, got %+v", allRes.Hits)
	}

	// Negative case 1: project-b anchor recall must NOT leak project-a migrated head.
	projBRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: scopeB,
		Query: "双 Dock 图标",
		Mode:  "anchor",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(projBRes.Hits) != 0 {
		t.Fatalf("project-b anchor recall leaked project-a memory: %+v", projBRes.Hits)
	}

	// Negative case 2: project-b automatic HookCheck with the same symptom must NOT leak project-a.
	hookRes, err := engine.HookCheck(context.Background(), HookCheckInput{
		SessionID: "sess-project-b",
		Scope:     scopeB,
		ToolName:  "Bash",
		ErrorText: "双 Dock 图标同时出现导致 query.sock 被覆盖",
	})
	if err != nil {
		t.Fatal(err)
	}
	if hookRes.ShouldInject || len(hookRes.Hits) != 0 || strings.Contains(hookRes.AdditionalContext, "control.lock") {
		t.Fatalf("project-b automatic hook leaked project-a memory: %+v", hookRes)
	}

	// Ambiguous active successors must be skipped rather than guessed.
	ambRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: memoryGlobalScope,
		Query: "ambiguous_fork_symptom_xyz",
		Mode:  "anchor",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(ambRes.Hits) != 0 {
		t.Fatalf("ambiguous active successors should be skipped, got %+v", ambRes.Hits)
	}

	// Invalidated successor chain must remain filtered out.
	invRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: memoryGlobalScope,
		Query: "invalidated_chain_symptom_xyz",
		Mode:  "anchor",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(invRes.Hits) != 0 {
		t.Fatalf("invalidated chain should not resolve, got %+v", invRes.Hits)
	}
}

func TestDeadAnchorsDoNotStarveLiveAnchorsInFTSAndLike(t *testing.T) {
	engine, store, _ := testEngine(t)
	scopeA := "project:github.com/tsukisic/project-a"
	scopeB := "project:github.com/tsukisic/project-b"

	// Insert 25 dead anchors that rank ahead of the live anchor in both BM25 and weight.
	for i := 0; i < 25; i++ {
		memID := fmt.Sprintf("m_dead_%02d", i)
		revID := fmt.Sprintf("r_dead_%02d", i)
		anchorID := fmt.Sprintf("a_dead_%02d", i)
		status := "invalidated"
		if i%2 == 1 {
			status = "archived"
		}
		seedMemory(t, store, memID, []seedRevision{{
			id: revID, scope: memoryGlobalScope, title: "死记忆", status: status,
			content: "作废方案", from: "2026-11-29T00:00:00Z",
		}}, []MemoryAnchor{{
			ID: anchorID, RevisionID: revID, Scope: memoryGlobalScope, Type: "failed_hypothesis",
			Signature: "starvation_probe_token starvation_probe_token", Weight: 5.0,
		}})
	}

	// Insert 1 live anchor with lower weight and longer signature (worse BM25).
	seedMemory(t, store, "m_live_survivor", []seedRevision{{
		id: "r_live_survivor", scope: memoryGlobalScope, title: "存活记忆", status: "active",
		content: "真正有效的修复方式", from: "2026-11-20T00:00:00Z",
	}}, []MemoryAnchor{{
		ID: "a_live_survivor", RevisionID: "r_live_survivor", Scope: memoryGlobalScope, Type: "pitfall",
		Signature: "long noisy context prefix before starvation_probe_token suffix words", Weight: 0.5,
	}})

	res, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: memoryGlobalScope,
		Query: "starvation_probe_token",
		Mode:  "anchor",
		Limit: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Hits) != 1 || res.Hits[0].MemoryID != "m_live_survivor" {
		t.Fatalf("live anchor was starved by dead anchors: %+v", res.Hits)
	}

	// Also verify strict project-B anchor recall is not starved by 20 global anchors migrated to project-A.
	for i := 0; i < 20; i++ {
		memID := fmt.Sprintf("m_mig_%02d", i)
		oldID := fmt.Sprintf("r_mig_old_%02d", i)
		newID := fmt.Sprintf("r_mig_new_%02d", i)
		seedMemory(t, store, memID, []seedRevision{
			{id: oldID, scope: memoryGlobalScope, title: "迁出记忆", status: "superseded", content: "old", from: "2026-11-20T00:00:00Z"},
			{id: newID, parent: oldID, scope: scopeA, title: "迁出记忆", status: "active", content: "only for A", from: "2026-11-29T00:00:00Z"},
		}, []MemoryAnchor{{
			ID: fmt.Sprintf("a_mig_%02d", i), RevisionID: oldID, Scope: memoryGlobalScope,
			Type: "error_symptom", Signature: "cross_mig_starve cross_mig_starve", Weight: 5.0,
		}})
	}
	seedMemory(t, store, "m_global_still_active", []seedRevision{{
		id: "r_global_still_active", scope: memoryGlobalScope, title: "全局通用记忆", status: "active",
		content: "适用于所有项目", from: "2026-11-20T00:00:00Z",
	}}, []MemoryAnchor{{
		ID: "a_global_still_active", RevisionID: "r_global_still_active", Scope: memoryGlobalScope,
		Type: "pitfall", Signature: "extra words before cross_mig_starve tail", Weight: 0.5,
	}})

	resB, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: scopeB,
		Query: "cross_mig_starve",
		Mode:  "anchor",
		Limit: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(resB.Hits) != 1 || resB.Hits[0].MemoryID != "m_global_still_active" {
		t.Fatalf("project-b live global anchor was starved or leaked: %+v", resB.Hits)
	}
}

func TestCrossDomainNonAnchorHitsOmitSyntheticMatchedAnchor(t *testing.T) {
	engine, store, memRoot := testEngine(t)
	// Active revision with NO anchor.
	seedMemory(t, store, "m_plain_rev", []seedRevision{{
		id: "r_plain_rev", scope: "project:github.com/tsukisic/other", title: "纯修订无锚点", status: "active",
		content: "遇到 pure_evidence_token 时直接检查配置", from: "2026-11-28T00:00:00Z",
	}}, nil)
	// Topic card.
	topicPath := filepath.Join(memRoot, "core", "topics", "evidence-topic.md")
	topicBody := "---\nslug: evidence-topic\ntitle: 证据纯度主题\nscopes:\n  - global\nupdated_at: 2026-11-28T00:00:00Z\n---\n包含 pure_evidence_token 的主题卡正文。\n"
	if err := os.WriteFile(topicPath, []byte(topicBody), 0600); err != nil {
		t.Fatal(err)
	}
	// Session summary.
	summaryPath := filepath.Join(memRoot, "summaries", "2026-11-28_codex_pure.md")
	summaryBody := "---\nscope: global\ntopic: 证据纯度会话\nupdated_at: 2026-11-28T00:00:00Z\n---\n会话里讨论了 pure_evidence_token。\n"
	if err := os.WriteFile(summaryPath, []byte(summaryBody), 0600); err != nil {
		t.Fatal(err)
	}

	res, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: "project:github.com/tsukisic/caller",
		Query: "pure_evidence_token",
		Mode:  "all",
		Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Hits) < 3 {
		t.Fatalf("expected revision + topic + summary hits, got %+v", res.Hits)
	}
	for _, hit := range res.Hits {
		if hit.MatchedAnchor != (MemoryAnchorRef{}) || hit.MatchedRevisionID != "" {
			t.Fatalf("non-anchor hit carried synthetic anchor evidence: %+v", hit)
		}
		raw, err := json.Marshal(hit)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), `"matchedAnchor"`) || strings.Contains(string(raw), `"matchedRevisionId"`) {
			t.Fatalf("non-anchor hit JSON should omit matchedAnchor/matchedRevisionId: %s", string(raw))
		}
	}
}

func TestRecordStage1LessonsPropagatesActiveRevisionRowError(t *testing.T) {
	engine, store, _ := testEngine(t)
	// Fail ONLY the 2nd lesson's activeRevisionRow lookup inside the shared
	// transaction while keeping the DB open, verifying lesson 1 rolls back cleanly.
	engine.stage1LookupActiveRev = func(tx *sql.Tx, memoryID string) (MemoryRevision, bool, error) {
		if memoryID == "m_fail_second" {
			return MemoryRevision{}, false, fmt.Errorf("injected lookup error for %s", memoryID)
		}
		return activeRevisionRowTx(tx, memoryID)
	}
	batch := stage1SessionBatch{Agent: "codex", SessionID: "s1"}
	out := stage1SessionOutput{
		FailuresAndLessons: []stage1LessonSpec{
			{
				Title:   "第一条普通教训",
				Symptom: "first lesson symptom",
				Lesson:  "若第二条失败，第一条必须随事务一起回滚",
			},
			{
				Title:      "第二条修订失败测试",
				Supersedes: "m_fail_second",
				Lesson:     "不应该吞错创建平行记忆或留下半批脏数据",
				Symptom:    "second lesson lookup error",
			},
		},
	}
	recorded, err := engine.recordStage1Lessons(batch, out, memoryGlobalScope, nil, time.Now().UTC())
	if err == nil {
		t.Fatal("expected error from activeRevisionRow to propagate instead of falling through")
	}
	if len(recorded) != 0 {
		t.Fatalf("expected 0 recorded lessons on rolled-back batch, got %+v", recorded)
	}
	var revCount, anchorCount, ftsCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM revisions`).Scan(&revCount); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM anchors`).Scan(&anchorCount); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM anchors_fts`).Scan(&ftsCount); err != nil {
		t.Fatal(err)
	}
	if revCount != 0 || anchorCount != 0 || ftsCount != 0 {
		t.Fatalf("expected full batch rollback (0 rows), got revisions=%d anchors=%d fts=%d", revCount, anchorCount, ftsCount)
	}

	// Clearing the fault and retrying the same batch commits cleanly with no duplicates.
	engine.stage1LookupActiveRev = nil
	recorded, err = engine.recordStage1Lessons(batch, out, memoryGlobalScope, nil, time.Now().UTC())
	if err != nil {
		t.Fatalf("retry after transient failure should succeed: %v", err)
	}
	if len(recorded) != 2 {
		t.Fatalf("expected 2 recorded lessons on retry, got %d", len(recorded))
	}
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM revisions WHERE status = 'active'`).Scan(&revCount); err != nil {
		t.Fatal(err)
	}
	if revCount != 2 {
		t.Fatalf("expected exactly 2 active revisions after retry, got %d", revCount)
	}
}

func TestHookCheckThreeTierPriorityAndDisableNudge(t *testing.T) {
	engine, store, _ := testEngine(t)
	scope := "project:github.com/tsukisic/three-tier"
	seedMemory(t, store, "m_tier", []seedRevision{{
		id: "t1", scope: scope, title: "缓存失效", status: "active",
		content: "清理 build cache 再重试", from: "2026-11-28T00:00:00Z",
	}}, []MemoryAnchor{{
		ID: "a_tier", RevisionID: "t1", Scope: scope, Type: "error_symptom",
		Signature: "store.go nil map panic build", Files: []string{"store.go"}, Weight: 1.3,
	}})

	var jevCalls atomic.Int32
	jevSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		jevCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"model":"jev-test","answers":{"c0":{"answer":"yes","certainty":0.95}}}`))
	}))
	defer jevSrv.Close()
	engine.JevEndpoint = jevSrv.URL

	base := HookCheckInput{
		SessionID: "sess-tiers", Scope: scope, ToolName: "Bash",
		ToolArgsSummary: "go build store.go", Files: []string{"store.go"},
		WindowSize: 50, UseJev: true,
	}

	// Steps 1..24: no trigger, 0 Jev calls.
	for i := 1; i <= 24; i++ {
		res, err := engine.HookCheck(context.Background(), base)
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if res.Triggered || res.ShouldInject {
			t.Fatalf("step %d unexpectedly triggered: %+v", i, res)
		}
	}
	if jevCalls.Load() != 0 {
		t.Fatalf("steps 1..24 should not call Jev, got %d", jevCalls.Load())
	}

	// Step 25: nudge tier, lightweight context, completely bypasses Recall and Jev!
	res25, err := engine.HookCheck(context.Background(), base)
	if err != nil {
		t.Fatal(err)
	}
	if !res25.Triggered || res25.Reason != "nudge" || !res25.ShouldInject || len(res25.Hits) != 0 ||
		!strings.Contains(res25.AdditionalContext, "memory_recall") {
		t.Fatalf("step 25 nudge mismatch: %+v", res25)
	}
	if jevCalls.Load() != 0 {
		t.Fatalf("nudge tier must bypass Jev completely, got %d calls", jevCalls.Load())
	}

	// Steps 26..49: no trigger.
	for i := 26; i <= 49; i++ {
		res, err := engine.HookCheck(context.Background(), base)
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if res.Triggered || res.ShouldInject {
			t.Fatalf("step %d unexpectedly triggered: %+v", i, res)
		}
	}

	// Step 50: full window overrides nudge (priority 2 > priority 3) and calls Recall+Jev.
	res50, err := engine.HookCheck(context.Background(), base)
	if err != nil {
		t.Fatal(err)
	}
	if !res50.Triggered || res50.Reason != "window" || !res50.ShouldInject || len(res50.Hits) != 1 {
		t.Fatalf("step 50 window mismatch: %+v", res50)
	}
	if jevCalls.Load() != 1 {
		t.Fatalf("step 50 should have invoked Jev once, got %d", jevCalls.Load())
	}

	// Step 50 with a new error: priority 1 (error) overrides window & nudge!
	errSess := HookCheckInput{
		SessionID: "sess-err-at-50", Scope: scope, ToolName: "Bash",
		ToolArgsSummary: "go build store.go", Files: []string{"store.go"}, WindowSize: 50,
	}
	for i := 1; i <= 49; i++ {
		if _, err := engine.HookCheck(context.Background(), errSess); err != nil {
			t.Fatal(err)
		}
	}
	errAt50 := errSess
	errAt50.ErrorText = "store.go nil map panic during build"
	resErr50, err := engine.HookCheck(context.Background(), errAt50)
	if err != nil {
		t.Fatal(err)
	}
	if resErr50.ToolCount != 50 || !resErr50.Triggered || resErr50.Reason != "error" || !resErr50.ShouldInject {
		t.Fatalf("step 50 with new error should take priority 1 (error): %+v", resErr50)
	}

	// --nudge-window 0 disables the step-25 nudge tier.
	zero := 0
	noNudge := HookCheckInput{
		SessionID: "sess-no-nudge", Scope: scope, ToolName: "Bash",
		WindowSize: 50, NudgeWindow: &zero,
	}
	for i := 1; i <= 25; i++ {
		res, err := engine.HookCheck(context.Background(), noNudge)
		if err != nil {
			t.Fatalf("no-nudge step %d: %v", i, err)
		}
		if res.Triggered || res.ShouldInject {
			t.Fatalf("nudge=0 should not trigger at step %d: %+v", i, res)
		}
	}
}

func TestHookEventIdempotencyPostToolAndRouteTopics(t *testing.T) {
	engine, store, memRoot := testEngine(t)
	scope := "project:github.com/tsukisic/idem"
	seedMemory(t, store, "m_idem", []seedRevision{{
		id: "i1", scope: scope, title: "幂等测试", status: "active",
		content: "幂等缓存必须返回同一份结果", from: "2026-11-28T00:00:00Z",
	}}, []MemoryAnchor{{
		ID: "a_idem", RevisionID: "i1", Scope: scope, Type: "error_symptom",
		Signature: "idempotent_error_sig", Weight: 1.3,
	}})

	// 1. post-tool normal step replayed twice -> counts only 1 step.
	in1 := HookCheckInput{
		SessionID: "sess-idem", EventID: "evt-1", Scope: scope, ToolName: "Read",
	}
	r1a, err := engine.HookCheck(context.Background(), in1)
	if err != nil {
		t.Fatal(err)
	}
	r1b, err := engine.HookCheck(context.Background(), in1)
	if err != nil {
		t.Fatal(err)
	}
	if r1a.ToolCount != 1 || r1b.ToolCount != 1 {
		t.Fatalf("replayed post-tool double-counted: first=%+v second=%+v", r1a, r1b)
	}

	// 2. post-tool error step replayed twice -> returns identical injected context (not +cooled) and ErrorCount=1.
	inErr := HookCheckInput{
		SessionID: "sess-idem", EventID: "evt-err-2", Scope: scope, ToolName: "Bash",
		ErrorText: "idempotent_error_sig happened",
	}
	e1, err := engine.HookCheck(context.Background(), inErr)
	if err != nil {
		t.Fatal(err)
	}
	e2, err := engine.HookCheck(context.Background(), inErr)
	if err != nil {
		t.Fatal(err)
	}
	if e1.ToolCount != 2 || e1.ErrorCount != 1 || !e1.ShouldInject {
		t.Fatalf("first error call unexpected: %+v", e1)
	}
	if e2.ToolCount != 2 || e2.ErrorCount != 1 || !e2.ShouldInject || e2.Reason != e1.Reason || e2.AdditionalContext != e1.AdditionalContext {
		t.Fatalf("replayed error call mismatch:\nfirst=%+v\nsecond=%+v", e1, e2)
	}

	// 3. route-topics replayed twice with same (session_id, event_id) -> returns same AdditionalContext (NOT AlreadyRouted:true)!
	topicPath := filepath.Join(memRoot, "core", "topics", "dura-card.md")
	topicBody := "---\nslug: dura-card\ntitle: Dura 执行面\nscopes:\n  - " + scope + "\nupdated_at: 2026-11-28T00:00:00Z\n---\nDura 持久化回放说明。\n"
	if err := os.WriteFile(topicPath, []byte(topicBody), 0600); err != nil {
		t.Fatal(err)
	}
	var routeJevCalls atomic.Int32
	jevSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		routeJevCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"model":"jev-test","answers":{"dura-card":{"answer":"yes","certainty":0.92}}}`))
	}))
	defer jevSrv.Close()
	engine.JevEndpoint = jevSrv.URL

	rtIn := TopicRouteInput{
		SessionID: "sess-route-idem",
		EventID:   "prompt-evt-1",
		Scope:     scope,
		Prompt:    "检查 Dura 持久化回放",
	}
	rt1, err := engine.RouteTopics(context.Background(), rtIn)
	if err != nil {
		t.Fatal(err)
	}
	if !rt1.ShouldInject || rt1.AlreadyRouted || !strings.Contains(rt1.AdditionalContext, "Dura 持久化回放说明") {
		t.Fatalf("first RouteTopics unexpected: %+v", rt1)
	}
	rt2, err := engine.RouteTopics(context.Background(), rtIn)
	if err != nil {
		t.Fatal(err)
	}
	if !rt2.ShouldInject || rt2.AlreadyRouted || rt2.AdditionalContext != rt1.AdditionalContext {
		t.Fatalf("replayed RouteTopics should return cached AdditionalContext, got: %+v", rt2)
	}
	if routeJevCalls.Load() != 1 {
		t.Fatalf("replayed RouteTopics should not call Jev twice, got %d", routeJevCalls.Load())
	}

	// A different event_id on the same session still reports AlreadyRouted: true.
	rtOther := rtIn
	rtOther.EventID = "prompt-evt-2"
	rt3, err := engine.RouteTopics(context.Background(), rtOther)
	if err != nil {
		t.Fatal(err)
	}
	if !rt3.AlreadyRouted || rt3.ShouldInject || rt3.AdditionalContext != "" {
		t.Fatalf("second distinct prompt should be AlreadyRouted: %+v", rt3)
	}
}

func TestHookDuraEventsAndHostAlias(t *testing.T) {
	fixture := newHookFixture(t)
	// Seed core memory + topic card + failure anchor.
	if err := os.WriteFile(filepath.Join(fixture.engine.root, "core", "profile.md"), []byte("用户画像：Dura 测试"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fixture.engine.root, "core", "topics", "dura-topic.md"),
		[]byte("---\nslug: dura-topic\ntitle: Dura 主题\nscopes:\n  - "+fixture.scope+"\nupdated_at: 2026-11-28T00:00:00Z\n---\nDura 主题卡正文。\n"), 0600); err != nil {
		t.Fatal(err)
	}
	seedMemory(t, fixture.store, "m_dura_err", []seedRevision{{
		id: "d1", scope: fixture.scope, title: "Dura 报错", status: "active",
		content: "检查 dura WAL 锁再重试", from: "2026-11-28T00:00:00Z",
	}}, []MemoryAnchor{{
		ID: "a_dura_err", RevisionID: "d1", Scope: fixture.scope, Type: "error_symptom",
		Signature: "dura_wal_lock_error", Weight: 1.3,
	}})

	// 1. Control hook dura session-start
	outStart, stderr := runHook(t, []string{"dura", "session-start", "--route-topics"},
		`{"session_id":"dura-s1","cwd":"`+fixture.workspace+`"}`)
	if stderr != "" {
		t.Fatalf("dura session-start stderr: %q", stderr)
	}
	startObj, ok := hookJSON(t, outStart)["hookSpecificOutput"].(map[string]any)
	if !ok || startObj["hookEventName"] != "SessionStart" || strings.TrimSpace(fmt.Sprint(startObj["additionalContext"])) == "" {
		t.Fatalf("dura session-start unexpected output: %s", outStart)
	}

	// 2. Control hook dura user-prompt (with event_id replay)
	// Force fallback routing by leaving Jev unreachable in offline hook access; use a fresh session with deferred topic?
	// Note: in a 1-topic repo, SessionStart already injected dura-topic; add a second topic card so SessionStart defers or user-prompt routes!
	if err := os.WriteFile(filepath.Join(fixture.engine.root, "core", "topics", "dura-topic-2.md"),
		[]byte("---\nslug: dura-topic-2\ntitle: Dura 主题二\nscopes:\n  - "+fixture.scope+"\nupdated_at: 2026-11-28T00:00:00Z\n---\nDura 主题二正文。\n"), 0600); err != nil {
		t.Fatal(err)
	}
	promptPayload := `{"session_id":"dura-s2","event_id":"entry-1","cwd":"` + fixture.workspace + `","prompt":"请帮我看 Dura 主题"}`
	outPrompt1, _ := runHook(t, []string{"dura", "user-prompt"}, promptPayload)
	p1Obj, ok := hookJSON(t, outPrompt1)["hookSpecificOutput"].(map[string]any)
	if !ok || p1Obj["hookEventName"] != "UserPromptSubmit" || strings.TrimSpace(fmt.Sprint(p1Obj["additionalContext"])) == "" {
		t.Fatalf("dura user-prompt unexpected output: %s", outPrompt1)
	}
	outPrompt2, _ := runHook(t, []string{"dura", "user-prompt"}, promptPayload)
	if outPrompt2 != outPrompt1 {
		t.Fatalf("dura user-prompt replay mismatch:\nfirst=%s\nsecond=%s", outPrompt1, outPrompt2)
	}

	// 3. Control hook dura post-tool (with tool_use_id replay) AND --host dura alias
	toolPayload := `{"session_id":"dura-s2","tool_use_id":"tu-1","cwd":"` + fixture.workspace + `","tool_name":"Bash","tool_input":{"command":"dura run"},"tool_response":{"exit_code":1,"stderr":"dura_wal_lock_error"}}`
	outTool1, stderr := runHook(t, []string{"dura", "post-tool"}, toolPayload)
	if stderr != "" {
		t.Fatalf("dura post-tool stderr: %q", stderr)
	}
	t1Obj, ok := hookJSON(t, outTool1)["hookSpecificOutput"].(map[string]any)
	if !ok || t1Obj["hookEventName"] != "PostToolUse" || !strings.Contains(fmt.Sprint(t1Obj["additionalContext"]), "dura WAL 锁") {
		t.Fatalf("dura post-tool unexpected output: %s", outTool1)
	}
	// Replay via --host dura alias: must return identical output and not increment count.
	outTool2, stderr := runHook(t, []string{"--host", "dura", "post-tool"}, toolPayload)
	if stderr != "" {
		t.Fatalf("--host dura post-tool stderr: %q", stderr)
	}
	if outTool2 != outTool1 {
		t.Fatalf("--host dura replay mismatch:\nfirst=%s\nsecond=%s", outTool1, outTool2)
	}

	// 4. --nudge-window 0 via CLI disables step-25 nudge.
	for i := 1; i <= 25; i++ {
		p := fmt.Sprintf(`{"session_id":"dura-nonudge","event_id":"e-%d","cwd":%q,"tool_name":"Read"}`, i, fixture.workspace)
		out, _ := runHook(t, []string{"dura", "post-tool", "--nudge-window", "0"}, p)
		if out != "{}" {
			t.Fatalf("--nudge-window 0 triggered at step %d: %s", i, out)
		}
	}
}

func TestHookCheckCacheIsolatesAcrossScopes(t *testing.T) {
	e, store, _ := testEngine(t)
	scopeA := "project:github.com/tsukisic/repo-a"
	scopeB := "project:github.com/tsukisic/repo-b"
	seedMemory(t, store, "m_secret_a", []seedRevision{{
		id: "r_a1", scope: scopeA, title: "RepoA 私有修复", status: "active",
		content: "REPO_A_PRIVATE_SECRET_DO_NOT_LEAK", from: "2026-11-28T00:00:00Z",
	}}, []MemoryAnchor{{
		ID: "a_secret_a", RevisionID: "r_a1", Scope: scopeA, Type: "error_symptom",
		Signature: "shared_cache_collision_symptom", Weight: 1.3,
	}})

	resA, err := e.HookCheck(context.Background(), HookCheckInput{
		SessionID: "sess-cross-scope", EventID: "evt-same-1", Scope: scopeA,
		ToolName: "Bash", ErrorText: "shared_cache_collision_symptom",
	})
	if err != nil {
		t.Fatalf("HookCheck scopeA: %v", err)
	}
	if !resA.ShouldInject || !strings.Contains(resA.AdditionalContext, "REPO_A_PRIVATE_SECRET_DO_NOT_LEAK") {
		t.Fatalf("expected scopeA hit, got %+v", resA)
	}

	// Same session + same eventID from scopeB MUST NOT receive scopeA's cached hit.
	resB, err := e.HookCheck(context.Background(), HookCheckInput{
		SessionID: "sess-cross-scope", EventID: "evt-same-1", Scope: scopeB,
		ToolName: "Bash", ErrorText: "shared_cache_collision_symptom",
	})
	if err != nil {
		t.Fatalf("HookCheck scopeB: %v", err)
	}
	if resB.ShouldInject || strings.Contains(resB.AdditionalContext, "REPO_A_PRIVATE_SECRET_DO_NOT_LEAK") {
		t.Fatalf("scopeB leaked scopeA cached hit: %+v", resB)
	}
}

func TestHookCheckInFlightReplayReturnsFinalizedWithoutDoubleCount(t *testing.T) {
	e, store, _ := testEngine(t)
	scope := "project:github.com/tsukisic/inflight-repo"
	seedMemory(t, store, "m_inflight", []seedRevision{{
		id: "r_if1", scope: scope, title: "InFlight 避坑", status: "active",
		content: "INFLIGHT_RECALL_SHOULD_RETURN_THIS", from: "2026-11-28T00:00:00Z",
	}}, []MemoryAnchor{{
		ID: "a_if1", RevisionID: "r_if1", Scope: scope, Type: "error_symptom",
		Signature: "inflight_race_signature", Weight: 1.3,
	}})

	// Subtest 1: Pending entry finalized asynchronously 80ms later -> replay waits and gets finalized result.
	t.Run("waits_for_inflight_finalization", func(t *testing.T) {
		sess, evt := "sess-wait", "evt-wait-1"
		cacheKey := hookCacheEventKey(scope, evt)
		pending := hookCheckCacheEntry{
			Pending: true,
			Scope:   scope,
			Result: HookCheckResult{
				SessionID: sess, ToolCount: 1, ErrorCount: 1, WindowSize: 50,
				Triggered: true, Reason: "error",
			},
			Query: "inflight_race_signature",
		}
		rawPending, _ := json.Marshal(pending)
		if err := e.withImmediateTx(func(conn *sql.Conn) error {
			if err := e.saveHookWindowConn(context.Background(), conn, sess, scope, hookWindowState{
				Scope: scope, ToolCount: 1, ErrorCount: 1,
			}); err != nil {
				return err
			}
			_, err := conn.ExecContext(context.Background(), `INSERT INTO hook_event_cache
				(session_id, event_kind, event_id, response_json, created_at) VALUES (?, ?, ?, ?, ?)`,
				sess, hookEventKindPostTool, cacheKey, string(rawPending), e.now().UTC().Format(time.RFC3339))
			return err
		}); err != nil {
			t.Fatalf("seed pending: %v", err)
		}

		go func() {
			time.Sleep(80 * time.Millisecond)
			finalized := hookCheckCacheEntry{
				Pending: false,
				Scope:   scope,
				Result: HookCheckResult{
					SessionID: sess, ToolCount: 1, ErrorCount: 1, WindowSize: 50,
					Triggered: true, Reason: "error", ShouldInject: true,
					AdditionalContext: "FINALIZED_FROM_FIRST_WORKER",
				},
			}
			rawFinal, _ := json.Marshal(finalized)
			_ = e.withImmediateTx(func(conn *sql.Conn) error {
				_, err := conn.ExecContext(context.Background(), `UPDATE hook_event_cache
					SET response_json = ? WHERE session_id = ? AND event_kind = ? AND event_id = ?`,
					string(rawFinal), sess, hookEventKindPostTool, cacheKey)
				return err
			})
		}()

		got, err := e.HookCheck(context.Background(), HookCheckInput{
			SessionID: sess, EventID: evt, Scope: scope,
			ToolName: "Bash", ErrorText: "inflight_race_signature",
		})
		if err != nil {
			t.Fatalf("HookCheck replay: %v", err)
		}
		if !got.ShouldInject || got.AdditionalContext != "FINALIZED_FROM_FIRST_WORKER" || got.ToolCount != 1 {
			t.Fatalf("expected finalized result with ToolCount=1, got %+v", got)
		}
	})

	// Subtest 2: Crashed owner leaves Pending+Failed row -> replay takes over Recall without double-counting ToolCount.
	t.Run("takeover_after_failed_recall_without_double_count", func(t *testing.T) {
		sess, evt := "sess-takeover", "evt-takeover-1"
		cacheKey := hookCacheEventKey(scope, evt)
		pending := hookCheckCacheEntry{
			Pending: true,
			Failed:  true,
			Scope:   scope,
			Result: HookCheckResult{
				SessionID: sess, ToolCount: 1, ErrorCount: 1, WindowSize: 50,
				Triggered: true, Reason: "error",
			},
			Query: "inflight_race_signature",
		}
		rawPending, _ := json.Marshal(pending)
		if err := e.withImmediateTx(func(conn *sql.Conn) error {
			if err := e.saveHookWindowConn(context.Background(), conn, sess, scope, hookWindowState{
				Scope: scope, ToolCount: 1, ErrorCount: 1,
			}); err != nil {
				return err
			}
			_, err := conn.ExecContext(context.Background(), `INSERT INTO hook_event_cache
				(session_id, event_kind, event_id, response_json, created_at) VALUES (?, ?, ?, ?, ?)`,
				sess, hookEventKindPostTool, cacheKey, string(rawPending), e.now().UTC().Format(time.RFC3339))
			return err
		}); err != nil {
			t.Fatalf("seed crashed pending: %v", err)
		}

		got, err := e.HookCheck(context.Background(), HookCheckInput{
			SessionID: sess, EventID: evt, Scope: scope,
			ToolName: "Bash", ErrorText: "inflight_race_signature",
		})
		if err != nil {
			t.Fatalf("HookCheck takeover: %v", err)
		}
		if !got.ShouldInject || !strings.Contains(got.AdditionalContext, "INFLIGHT_RECALL_SHOULD_RETURN_THIS") {
			t.Fatalf("expected takeover Recall hit, got %+v", got)
		}
		if got.ToolCount != 1 || got.ErrorCount != 1 {
			t.Fatalf("expected no double count (ToolCount=1, ErrorCount=1), got ToolCount=%d ErrorCount=%d", got.ToolCount, got.ErrorCount)
		}
	})
}
