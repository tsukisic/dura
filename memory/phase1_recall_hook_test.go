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

func TestHookDuraEventsAndHostAlias(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fixture := newHookFixture(t)
	if err := SaveConfig(os.Getenv(dataDirEnv), Config{JevEndpoint: "http://127.0.0.1:1"}); err != nil {
		t.Fatal(err)
	}

	// Seed core memory + topic card + failure anchor.
	if err := os.WriteFile(filepath.Join(fixture.engine.root, "core", "profile.md"), []byte("用户画像：Dura 测试"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fixture.engine.root, "core", "topics", "dura-topic.md"),
		[]byte("---\nslug: dura-topic\ntitle: Dura 主题\nscopes:\n  - "+fixture.scope+"\nupdated_at: 2026-11-28T00:00:00Z\n---\nDura 主题卡正文。\n"), 0600); err != nil {
		t.Fatal(err)
	}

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
	outPrompt2, _ := runHook(t, []string{"--host", "dura", "user-prompt"}, promptPayload)
	if outPrompt2 != outPrompt1 {
		t.Fatalf("dura user-prompt replay mismatch:\nfirst=%s\nsecond=%s", outPrompt1, outPrompt2)
	}
}
