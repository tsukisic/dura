package memory

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestUniqueActiveSuccessorCutoffAndAmbiguousAnchorStarvation(t *testing.T) {
	t.Run("uniqueActiveSuccessor_never_claims_unique_when_queue_not_drained_at_maxVisited", func(t *testing.T) {
		engine, store, _ := testEngine(t)
		revs := make([]seedRevision, 0, 265)
		revs = append(revs, seedRevision{
			id: "r_root", scope: memoryGlobalScope, title: "root", status: "superseded", content: "root", from: "2026-11-20T00:00:00Z",
		})
		// One active direct child of root.
		revs = append(revs, seedRevision{
			id: "r_active_1", parent: "r_root", scope: "project:A", title: "active1", status: "active", content: "A", from: "2026-11-21T00:00:00Z",
		})
		// A long superseded chain (>256 nodes) off root that leaves queue non-empty when visited hits 256.
		parent := "r_root"
		for i := 0; i < 260; i++ {
			id := fmt.Sprintf("r_chain_%03d", i)
			revs = append(revs, seedRevision{
				id: id, parent: parent, scope: memoryGlobalScope, title: id, status: "superseded", content: id, from: "2026-11-21T00:00:00Z",
			})
			parent = id
		}
		seedMemory(t, store, "m_deep_graph", revs, nil)

		head, ok, ambiguous, err := engine.uniqueActiveSuccessor("r_root")
		if err != nil {
			t.Fatal(err)
		}
		if ok || !ambiguous || head.ID != "" {
			t.Fatalf("expected (ok=false, ambiguous=true) when BFS hits 256 limit with undrained queue, got ok=%v ambiguous=%v head=%+v", ok, ambiguous, head)
		}
	})

	t.Run("25_high_weight_ambiguous_anchors_do_not_starve_valid_anchor_in_FTS_and_LIKE", func(t *testing.T) {
		engine, store, _ := testEngine(t)
		scopeA := "project:github.com/tsukisic/fork-a"
		scopeB := "project:github.com/tsukisic/fork-b"

		// Insert 25 high-weight ambiguous anchors (each with 2 active successors) ranked ahead
		// in both BM25 (FTS) and weight (LIKE).
		for i := 0; i < 25; i++ {
			memID := fmt.Sprintf("m_ambig_starve_%02d", i)
			v1 := fmt.Sprintf("r_amb_v1_%02d", i)
			seedMemory(t, store, memID, []seedRevision{
				{id: v1, scope: memoryGlobalScope, title: "歧义旧版", status: "superseded", content: "old", from: "2026-11-20T00:00:00Z"},
				{id: fmt.Sprintf("r_amb_a_%02d", i), parent: v1, scope: scopeA, title: "分叉A", status: "active", content: "A", from: "2026-11-28T00:00:00Z"},
				{id: fmt.Sprintf("r_amb_b_%02d", i), parent: v1, scope: scopeB, title: "分叉B", status: "active", content: "B", from: "2026-11-28T01:00:00Z"},
			}, []MemoryAnchor{{
				ID: fmt.Sprintf("a_amb_%02d", i), RevisionID: v1, Scope: memoryGlobalScope, Type: "failed_hypothesis",
				Signature: "ambig_quota_token ambig_quota_token 歧义配额中文子串", Weight: 5.0,
			}})
		}

		// Insert 1 valid lower-weight anchor ranked behind all 25 ambiguous anchors.
		seedMemory(t, store, "m_valid_after_ambig", []seedRevision{{
			id: "r_valid_after_ambig", scope: memoryGlobalScope, title: "唯一有效记忆", status: "active",
			content: "VALID_SURVIVOR_BEHIND_25_AMBIGUOUS", from: "2026-11-19T00:00:00Z",
		}}, []MemoryAnchor{{
			ID: "a_valid_after_ambig", RevisionID: "r_valid_after_ambig", Scope: memoryGlobalScope, Type: "pitfall",
			Signature: "verbose noisy prefix words before ambig_quota_token and 歧义配额中文子串 suffix", Weight: 0.5,
		}})

		// 1. FTS recall (English token) with explicit global (allowCrossScopeFollow=true).
		ftsRes, err := engine.Recall(context.Background(), MemoryRecallInput{
			Scope: memoryGlobalScope, Query: "ambig_quota_token", Mode: "anchor", Limit: 3,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(ftsRes.Hits) != 1 || ftsRes.Hits[0].MemoryID != "m_valid_after_ambig" {
			t.Fatalf("FTS recall starved by 25 ambiguous anchors: %+v", ftsRes.Hits)
		}

		// 2. LIKE recall (partial Chinese substring not tokenized as a single unicode61 word).
		likeRes, err := engine.Recall(context.Background(), MemoryRecallInput{
			Scope: memoryGlobalScope, Query: "配额中文", Mode: "anchor", Limit: 3,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(likeRes.Hits) != 1 || likeRes.Hits[0].MemoryID != "m_valid_after_ambig" {
			t.Fatalf("LIKE recall starved by 25 ambiguous anchors: %+v", likeRes.Hits)
		}

		// 3. Go-side bounded expansion: 25 high-weight anchors belonging to ONE valid memory
		//    must not starve a 2nd distinct valid memory when Limit=2.
		var dupAnchors []MemoryAnchor
		for i := 0; i < 25; i++ {
			dupAnchors = append(dupAnchors, MemoryAnchor{
				ID: fmt.Sprintf("a_dup_mem_%02d", i), RevisionID: "r_dup_mem", Scope: memoryGlobalScope, Type: "failed_hypothesis",
				Signature: fmt.Sprintf("expand_window_probe expand_window_probe dup_%02d", i), Weight: 5.0,
			})
		}
		seedMemory(t, store, "m_dup_heavy", []seedRevision{{
			id: "r_dup_mem", scope: memoryGlobalScope, title: "多锚点记忆", status: "active", content: "heavy", from: "2026-11-28T00:00:00Z",
		}}, dupAnchors)
		seedMemory(t, store, "m_second_distinct", []seedRevision{{
			id: "r_second_distinct", scope: memoryGlobalScope, title: "第二条有效记忆", status: "active", content: "second", from: "2026-11-18T00:00:00Z",
		}}, []MemoryAnchor{{
			ID: "a_second_distinct", RevisionID: "r_second_distinct", Scope: memoryGlobalScope, Type: "pitfall",
			Signature: "long prefix before expand_window_probe tail words", Weight: 0.5,
		}})

		expRes, err := engine.Recall(context.Background(), MemoryRecallInput{
			Scope: memoryGlobalScope, Query: "expand_window_probe", Mode: "anchor", Limit: 2,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(expRes.Hits) != 2 {
			t.Fatalf("expected 2 distinct memories via bounded expansion, got %+v", expRes.Hits)
		}
	})
}

func TestStage1ReviseDerivedAnchorStaysInOriginalScope(t *testing.T) {
	engine, store, _ := testEngine(t)
	scopeA := "project:github.com/tsukisic/alpha"

	seedMemory(t, store, "m_upgrade", []seedRevision{{
		id: "r_alpha_v1", scope: scopeA, title: "Alpha 私有假设", status: "active",
		content: "ALPHA_PRIVATE_OLD_BODY_SNIPPET", from: "2026-11-20T00:00:00Z",
	}}, nil)

	recorded, err := engine.recordStage1Lessons(
		stage1SessionBatch{Agent: "codex", SessionID: "sess-upgrade"},
		stage1SessionOutput{
			FailuresAndLessons: []stage1LessonSpec{{
				Title:      "通用重试规范",
				Supersedes: "m_upgrade",
				Symptom:    "global_clean_retry_symptom",
				Lesson:     "GLOBAL_CLEAN_FIX_BODY",
			}},
		},
		memoryGlobalScope,
		nil,
		time.Now().UTC(),
	)
	if err != nil || len(recorded) != 1 {
		t.Fatalf("recordStage1Lessons failed: recorded=%+v err=%v", recorded, err)
	}

	var newRevID string
	if err := store.db.QueryRow(`SELECT id FROM revisions WHERE memory_id = 'm_upgrade' AND status = 'active'`).Scan(&newRevID); err != nil {
		t.Fatal(err)
	}

	// Verify derivedAnchor stayed in scopeA + r_alpha_v1, while new symptom anchor is in global + newRevID.
	rows, err := store.db.Query(`SELECT anchor_type, scope, revision_id, signature FROM anchors WHERE memory_id = 'm_upgrade'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	sawDerived, sawNew := false, false
	for rows.Next() {
		var aType, aScope, aRev, sig string
		if err := rows.Scan(&aType, &aScope, &aRev, &sig); err != nil {
			t.Fatal(err)
		}
		switch aType {
		case "superseded_attempt":
			sawDerived = true
			if aScope != scopeA || aRev != "r_alpha_v1" {
				t.Fatalf("derivedAnchor should stay in (%s, r_alpha_v1), got (%s, %s)", scopeA, aScope, aRev)
			}
		case "pitfall":
			sawNew = true
			if aScope != memoryGlobalScope || aRev != newRevID {
				t.Fatalf("new symptom anchor should be in (global, %s), got (%s, %s)", newRevID, aScope, aRev)
			}
		}
	}
	if !sawDerived || !sawNew {
		t.Fatalf("missing expected anchors: sawDerived=%v sawNew=%v", sawDerived, sawNew)
	}

}

func TestAgentHomeGlobalNeverFollowsCrossScope(t *testing.T) {
	engine, store, _ := testEngine(t)
	scopeA := "project:github.com/tsukisic/secret-repo-a"

	seedMemory(t, store, "m_agent_home_mig", []seedRevision{
		{id: "r_ah_v1", scope: memoryGlobalScope, title: "旧全局坑", status: "superseded",
			content: "old global", from: "2026-11-20T00:00:00Z"},
		{id: "r_ah_v2", parent: "r_ah_v1", scope: scopeA, title: "迁入项目 A", status: "active",
			content: "SECRET_PROJECT_A_ONLY_SOLUTION", from: "2026-11-28T00:00:00Z"},
	}, []MemoryAnchor{{
		ID: "a_ah_v1", RevisionID: "r_ah_v1", Scope: memoryGlobalScope, Type: "error_symptom",
		Signature: "agent_home_global_leak_probe", Weight: 1.3,
	}})

	agentDir := filepath.Join(t.TempDir(), "OpenBot", "Agents", "agent-1234")
	if err := os.MkdirAll(agentDir, 0700); err != nil {
		t.Fatal(err)
	}

	// 3. Auto-derived global anchor Recall (via Cwd without explicit Scope) also does NOT follow cross-scope.
	autoRecall, err := engine.Recall(context.Background(), MemoryRecallInput{
		Cwd: agentDir, Query: "agent_home_global_leak_probe", Mode: "anchor",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(autoRecall.Hits) != 0 {
		t.Fatalf("auto-derived agent-home Recall should not cross-scope follow: %+v", autoRecall.Hits)
	}

	// 4. Manual explicit global Recall AND mode="all" DO follow parent_id to the unique active successor.
	explicitGlobal, err := engine.Recall(context.Background(), MemoryRecallInput{
		Scope: memoryGlobalScope, Query: "agent_home_global_leak_probe", Mode: "anchor",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(explicitGlobal.Hits) != 1 || explicitGlobal.Hits[0].HeadRevisionID != "r_ah_v2" {
		t.Fatalf("explicit global Recall should follow unique active successor: %+v", explicitGlobal.Hits)
	}

	allMode, err := engine.Recall(context.Background(), MemoryRecallInput{
		Cwd: agentDir, Query: "agent_home_global_leak_probe", Mode: "all",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(allMode.Hits) == 0 || allMode.Hits[0].HeadRevisionID != "r_ah_v2" {
		t.Fatalf("mode=all Recall should follow unique active successor: %+v", allMode.Hits)
	}
}
