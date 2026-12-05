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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHookWindowsIsolatedBySessionAndScopeAndLegacyMigration(t *testing.T) {
	t.Run("same_session_two_scopes_independent_errors_cooldown_and_routing", func(t *testing.T) {
		engine, store, memRoot := testEngine(t)
		scopeA := "project:github.com/tsukisic/proj-a"
		scopeB := "project:github.com/tsukisic/proj-b"

		seedMemory(t, store, "m_same_err_a", []seedRevision{{
			id: "ra1", scope: scopeA, title: "A 解决方案", status: "active",
			content: "ANSWER_FOR_PROJECT_A_ONLY", from: "2026-11-28T00:00:00Z",
		}}, []MemoryAnchor{{
			ID: "aa1", RevisionID: "ra1", Scope: scopeA, Type: "error_symptom",
			Signature: "shared_window_err_symptom", Weight: 1.3,
		}})
		seedMemory(t, store, "m_same_err_b", []seedRevision{{
			id: "rb1", scope: scopeB, title: "B 解决方案", status: "active",
			content: "ANSWER_FOR_PROJECT_B_ONLY", from: "2026-11-28T00:00:00Z",
		}}, []MemoryAnchor{{
			ID: "ab1", RevisionID: "rb1", Scope: scopeB, Type: "error_symptom",
			Signature: "shared_window_err_symptom", Weight: 1.3,
		}})

		sess := "sess-switch-ab"
		resA, err := engine.HookCheck(context.Background(), HookCheckInput{
			SessionID: sess, Scope: scopeA, ToolName: "Bash",
			Files: []string{"a.go"}, ErrorText: "shared_window_err_symptom",
		})
		if err != nil {
			t.Fatal(err)
		}
		if !resA.Triggered || !resA.ShouldInject || resA.ToolCount != 1 || resA.ErrorCount != 1 ||
			!strings.Contains(resA.AdditionalContext, "ANSWER_FOR_PROJECT_A_ONLY") ||
			strings.Contains(resA.AdditionalContext, "ANSWER_FOR_PROJECT_B_ONLY") {
			t.Fatalf("scopeA first error mismatch: %+v", resA)
		}

		// Switching to project:B in the SAME session with the SAME error symptom
		// must trigger freshly, start at ToolCount=1/ErrorCount=1, and hit B's memory.
		resB, err := engine.HookCheck(context.Background(), HookCheckInput{
			SessionID: sess, Scope: scopeB, ToolName: "Bash",
			Files: []string{"b.go"}, ErrorText: "shared_window_err_symptom",
		})
		if err != nil {
			t.Fatal(err)
		}
		if !resB.Triggered || !resB.ShouldInject || resB.ToolCount != 1 || resB.ErrorCount != 1 ||
			!strings.Contains(resB.AdditionalContext, "ANSWER_FOR_PROJECT_B_ONLY") ||
			strings.Contains(resB.AdditionalContext, "ANSWER_FOR_PROJECT_A_ONLY") {
			t.Fatalf("scopeB first error should be isolated from scopeA, got: %+v", resB)
		}

		// Verify first-turn topic routing in scopeA does NOT suppress routing in scopeB.
		if err := os.WriteFile(filepath.Join(memRoot, "core", "topics", "card-a.md"),
			[]byte("---\nslug: card-a\ntitle: 卡 A\nscopes:\n  - "+scopeA+"\nupdated_at: 2026-11-28T00:00:00Z\n---\nTOPIC_BODY_FOR_A\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(memRoot, "core", "topics", "card-b.md"),
			[]byte("---\nslug: card-b\ntitle: 卡 B\nscopes:\n  - "+scopeB+"\nupdated_at: 2026-11-28T00:00:00Z\n---\nTOPIC_BODY_FOR_B\n"), 0600); err != nil {
			t.Fatal(err)
		}
		jevSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				State     map[string]string      `json:"state"`
				Questions map[string]JevQuestion `json:"questions"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			ans := make(map[string]JevAnswer, len(req.Questions))
			for slug := range req.Questions {
				score := 0.1
				if strings.Contains(req.State["workspace"], "proj-a") && slug == "card-a" {
					score = 0.9
				}
				if strings.Contains(req.State["workspace"], "proj-b") && slug == "card-b" {
					score = 0.9
				}
				ans[slug] = JevAnswer{Type: "noul", Noul: score}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"model": "jev-test", "answers": ans})
		}))
		defer jevSrv.Close()
		engine.JevEndpoint = jevSrv.URL

		rtA, err := engine.RouteTopics(context.Background(), TopicRouteInput{
			SessionID: sess, EventID: "p-a", Scope: scopeA, Prompt: "查一下项目 A",
		})
		if err != nil {
			t.Fatal(err)
		}
		if !rtA.ShouldInject || rtA.AlreadyRouted || !strings.Contains(rtA.AdditionalContext, "TOPIC_BODY_FOR_A") {
			t.Fatalf("scopeA RouteTopics mismatch: %+v", rtA)
		}

		rtB, err := engine.RouteTopics(context.Background(), TopicRouteInput{
			SessionID: sess, EventID: "p-b", Scope: scopeB, Prompt: "查一下项目 B",
		})
		if err != nil {
			t.Fatal(err)
		}
		if !rtB.ShouldInject || rtB.AlreadyRouted || !strings.Contains(rtB.AdditionalContext, "TOPIC_BODY_FOR_B") {
			t.Fatalf("scopeB RouteTopics was suppressed by scopeA: %+v", rtB)
		}
	})

	t.Run("legacy_single_pk_hook_windows_migrates_idempotently", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "legacy-hook-windows.db")
		s, err := openStore(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		// Recreate legacy single-PK hook_windows table with pre-existing row.
		_, err = s.db.Exec(`DROP TABLE hook_windows;
			CREATE TABLE hook_windows (
				session_id TEXT PRIMARY KEY,
				scope TEXT,
				tool_count INTEGER DEFAULT 0,
				error_count INTEGER DEFAULT 0,
				recent_files_json TEXT,
				recent_errors_json TEXT,
				last_injected_json TEXT,
				topic_routed INTEGER DEFAULT 0,
				injected_topics_json TEXT,
				updated_at TEXT
			);
			INSERT INTO hook_windows
				(session_id, scope, tool_count, error_count, recent_files_json, recent_errors_json, last_injected_json, topic_routed, injected_topics_json, updated_at)
			VALUES
				('legacy-s1', 'project:A', 7, 2, '["a.go"]', '[]', '["m_1"]', 1, '["card-a"]', '2026-11-28T00:00:00Z');`)
		if err != nil {
			t.Fatal(err)
		}
		_ = s.close()

		// Re-open twice to verify migration + idempotency.
		for pass := 1; pass <= 2; pass++ {
			migrated, err := openStore(dbPath)
			if err != nil {
				t.Fatalf("openStore pass %d: %v", pass, err)
			}
			conn, err := migrated.db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			pkCols, err := tablePrimaryKeyColumnsConn(context.Background(), conn, "hook_windows")
			conn.Close()
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(pkCols, []string{"session_id", "scope"}) {
				t.Fatalf("pass %d: pkCols=%v, want [session_id scope]", pass, pkCols)
			}
			var toolCount, errorCount, routed int
			if err := migrated.db.QueryRow(
				`SELECT tool_count, error_count, topic_routed FROM hook_windows WHERE session_id = 'legacy-s1' AND scope = 'project:A'`,
			).Scan(&toolCount, &errorCount, &routed); err != nil {
				t.Fatalf("pass %d: migrated row missing: %v", pass, err)
			}
			if toolCount != 7 || errorCount != 2 || routed != 1 {
				t.Fatalf("pass %d: unexpected migrated values %d/%d/%d", pass, toolCount, errorCount, routed)
			}
			if pass == 1 {
				// Inserting a second scope for the same session_id must succeed.
				if _, err := migrated.db.Exec(`INSERT INTO hook_windows (session_id, scope, tool_count, error_count) VALUES ('legacy-s1', 'project:B', 1, 0)`); err != nil {
					t.Fatalf("inserting second scope failed after migration: %v", err)
				}
			}
			_ = migrated.close()
		}
	})
}

func TestSlowFirstTurnTopicRouteLeaseOwnerAndTimeout(t *testing.T) {
	t.Run("slow_route_over_1500ms_waits_and_returns_result_without_false_already_routed", func(t *testing.T) {
		engine, _, memRoot := testEngine(t)
		scope := "project:github.com/tsukisic/slow-route"
		if err := os.WriteFile(filepath.Join(memRoot, "core", "topics", "slow-card.md"),
			[]byte("---\nslug: slow-card\ntitle: 慢路由卡\nscopes:\n  - "+scope+"\nupdated_at: 2026-11-28T00:00:00Z\n---\nSLOW_ROUTE_CONTENT\n"), 0600); err != nil {
			t.Fatal(err)
		}

		var jevCalls atomic.Int32
		started := make(chan struct{})
		jevSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if jevCalls.Add(1) == 1 {
				close(started)
			}
			time.Sleep(1700 * time.Millisecond)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"model":   "jev-slow",
				"answers": map[string]JevAnswer{"slow-card": {Type: "noul", Noul: 0.95}},
			})
		}))
		defer jevSrv.Close()
		engine.JevEndpoint = jevSrv.URL

		in := TopicRouteInput{
			SessionID: "sess-slow-1700",
			EventID:   "evt-slow-1",
			Scope:     scope,
			Prompt:    "触发慢首问路由",
			TimeoutMs: 3000,
		}

		var wg sync.WaitGroup
		var res1, res2 TopicRouteResult
		var err1, err2 error

		wg.Add(1)
		go func() {
			defer wg.Done()
			res1, err1 = engine.RouteTopics(context.Background(), in)
		}()

		<-started
		// Caller 2 with tight ctx timeout gets an explicit retryable error, NOT AlreadyRouted=true.
		shortCtx, shortCancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
		shortRes, shortErr := engine.RouteTopics(shortCtx, in)
		shortCancel()
		if shortErr == nil || !errors.Is(shortErr, context.DeadlineExceeded) {
			t.Fatalf("expected deadline error on short ctx, got res=%+v err=%v", shortRes, shortErr)
		}
		if shortRes.AlreadyRouted {
			t.Fatalf("short ctx timeout must NOT report AlreadyRouted=true: %+v", shortRes)
		}

		// Caller 3 with sufficient ctx waits past 1.5s and gets exact finalized result.
		waitCtx, waitCancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer waitCancel()
		res2, err2 = engine.RouteTopics(waitCtx, in)
		wg.Wait()

		if err1 != nil || err2 != nil {
			t.Fatalf("slow route errors: err1=%v err2=%v", err1, err2)
		}
		if jevCalls.Load() != 1 {
			t.Fatalf("expected exactly 1 Jev call, got %d", jevCalls.Load())
		}
		if !res1.ShouldInject || !res2.ShouldInject || res2.AlreadyRouted || res2.AdditionalContext != res1.AdditionalContext ||
			!strings.Contains(res2.AdditionalContext, "SLOW_ROUTE_CONTENT") {
			t.Fatalf("waiter did not receive finalized slow route result:\nres1=%+v\nres2=%+v", res1, res2)
		}
	})

	t.Run("claim_lease_independent_of_tool_updated_at_and_rejects_stale_owner", func(t *testing.T) {
		engine, _, memRoot := testEngine(t)
		scope := "project:github.com/tsukisic/lease-test"
		if err := os.WriteFile(filepath.Join(memRoot, "core", "topics", "lease-card.md"),
			[]byte("---\nslug: lease-card\ntitle: 租约卡\nscopes:\n  - "+scope+"\nupdated_at: 2026-11-28T00:00:00Z\n---\nLEASE_TAKEOVER_CARD\n"), 0600); err != nil {
			t.Fatal(err)
		}

		baseTime := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
		var mu sync.Mutex
		now := baseTime
		engine.now = func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
		setNow := func(ts time.Time) {
			mu.Lock()
			now = ts
			mu.Unlock()
		}

		sess, evt := "sess-lease", "evt-lease-1"
		owner1 := "own_stale_worker_1"
		_, _, _, _, claimed, err := engine.claimTopicRoute(sess, scope, evt, owner1, baseTime)
		if err != nil || !claimed {
			t.Fatalf("initial claim failed: claimed=%v err=%v", claimed, err)
		}

		// Ordinary tool call at T+14s updates hook_windows.updated_at, MUST NOT extend topic claim lease.
		setNow(baseTime.Add(14 * time.Second))
		if _, err := engine.HookCheck(context.Background(), HookCheckInput{
			SessionID: sess, Scope: scope, ToolName: "Read",
		}); err != nil {
			t.Fatal(err)
		}

		// At T+16s (> 15s claim lease, even though updated_at was only 2s ago),
		// a new worker must atomically take over with a new owner.
		setNow(baseTime.Add(16 * time.Second))
		owner2 := "own_fresh_worker_2"
		_, _, _, inFlight, claimed2, err := engine.claimTopicRoute(sess, scope, evt, owner2, baseTime.Add(16*time.Second))
		if err != nil || inFlight || !claimed2 {
			t.Fatalf("expected expired lease takeover at T+16s despite tool updated_at at T+14s: inFlight=%v claimed=%v err=%v", inFlight, claimed2, err)
		}

		// Late worker 1 releasing its claim must NOT touch worker 2's active claim.
		engine.releaseTopicRouteClaim(sess, scope, owner1)
		// Late worker 1 trying to finalize must be rejected and NOT overwrite worker 2's claim.
		staleRes := TopicRouteResult{SessionID: sess, Scope: scope, ShouldInject: true, AdditionalContext: "STALE_GARBAGE"}
		if _, err := engine.finalizeTopicRoute(sess, scope, owner1, []string{"stale"}, evt, staleRes); !errors.Is(err, errTopicRouteClaimLost) {
			t.Fatalf("expected errTopicRouteClaimLost for stale owner while owner2 active, got %v", err)
		}

		// Worker 2 finalizes cleanly.
		goodRes := TopicRouteResult{SessionID: sess, Scope: scope, ShouldInject: true, AdditionalContext: "LEASE_TAKEOVER_CARD"}
		finalRes, err := engine.finalizeTopicRoute(sess, scope, owner2, []string{"lease-card"}, evt, goodRes)
		if err != nil || finalRes.AdditionalContext != "LEASE_TAKEOVER_CARD" {
			t.Fatalf("owner2 finalize failed: res=%+v err=%v", finalRes, err)
		}

		// Late worker 1 finalizing AFTER owner2 finalized must NOT overwrite cache and returns owner2's result.
		lateRes, err := engine.finalizeTopicRoute(sess, scope, owner1, []string{"stale"}, evt, staleRes)
		if err != nil || lateRes.AdditionalContext != "LEASE_TAKEOVER_CARD" {
			t.Fatalf("late owner1 finalize should preserve owner2 result, got res=%+v err=%v", lateRes, err)
		}
		win, err := engine.loadHookWindow(sess, scope)
		if err != nil {
			t.Fatal(err)
		}
		if slices.Contains(win.InjectedTopics, "stale") || !slices.Contains(win.InjectedTopics, "lease-card") {
			t.Fatalf("stale owner polluted InjectedTopics: %v", win.InjectedTopics)
		}
	})
}

func TestPostToolLateFailureGuardAndMinimalCacheEntry(t *testing.T) {
	engine, store, _ := testEngine(t)
	scope := "project:github.com/tsukisic/posttool-owner"

	// 1. Ordinary non-Recall step must NOT persist redundant Query/RecentFiles.
	if _, err := engine.HookCheck(context.Background(), HookCheckInput{
		SessionID: "sess-min", EventID: "evt-plain", Scope: scope,
		ToolName: "Read", ToolArgsSummary: "read a.go", Files: []string{"a.go"},
	}); err != nil {
		t.Fatal(err)
	}
	var rawPlain string
	if err := store.db.QueryRow(
		`SELECT response_json FROM hook_event_cache WHERE session_id = ? AND event_kind = ? AND event_id = ?`,
		"sess-min", hookEventKindPostTool, hookCacheEventKey(scope, "evt-plain"),
	).Scan(&rawPlain); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(rawPlain, `"query"`) || strings.Contains(rawPlain, `"recentFiles"`) {
		t.Fatalf("non-pending cache row should omit query/recentFiles: %s", rawPlain)
	}

	// 2. Late Recall failure from old owner MUST NOT overwrite finalized or taken-over cache row.
	sess, evt := "sess-late-fail", "evt-late-1"
	cacheKey := hookCacheEventKey(scope, evt)
	owner1, owner2 := "own_old_1", "own_new_2"
	baseRes := HookCheckResult{SessionID: sess, ToolCount: 1, ErrorCount: 1, WindowSize: 50, Triggered: true, Reason: "error"}

	// Case A: owner2 took over and row is still Pending -> owner1 late failure must NOT mark Failed=true.
	takenOver := hookCheckCacheEntry{
		Pending: true, Failed: false, Owner: owner2, Scope: scope, Result: baseRes, Query: "q",
	}
	rawTaken, _ := json.Marshal(takenOver)
	if _, err := store.db.Exec(
		`INSERT INTO hook_event_cache (session_id, event_kind, event_id, response_json, created_at) VALUES (?, ?, ?, ?, ?)`,
		sess, hookEventKindPostTool, cacheKey, string(rawTaken), time.Now().UTC().Format(time.RFC3339),
	); err != nil {
		t.Fatal(err)
	}
	if _, ok := engine.markHookCheckFailed(sess, hookEventKindPostTool, cacheKey, scope, owner1, baseRes, "q", nil); ok {
		t.Fatal("expected alreadyFinalized=false when owner2 still pending")
	}
	var afterTakeoverRaw string
	_ = store.db.QueryRow(
		`SELECT response_json FROM hook_event_cache WHERE session_id = ? AND event_kind = ? AND event_id = ?`,
		sess, hookEventKindPostTool, cacheKey,
	).Scan(&afterTakeoverRaw)
	entryAfterTakeover, ok := decodeHookCheckCache(afterTakeoverRaw, scope)
	if !ok || entryAfterTakeover.Failed || entryAfterTakeover.Owner != owner2 {
		t.Fatalf("stale owner1 clobbered owner2 pending row: %+v", entryAfterTakeover)
	}

	// Case B: owner2 finalized row -> owner1 late failure returns finalized result and MUST NOT overwrite!
	finalRes := baseRes
	finalRes.ShouldInject = true
	finalRes.AdditionalContext = "FINALIZED_BY_OWNER2"
	finalEntry := hookCheckCacheEntry{Pending: false, Scope: scope, Result: finalRes}
	rawFinal, _ := json.Marshal(finalEntry)
	if _, err := store.db.Exec(
		`UPDATE hook_event_cache SET response_json = ? WHERE session_id = ? AND event_kind = ? AND event_id = ?`,
		string(rawFinal), sess, hookEventKindPostTool, cacheKey,
	); err != nil {
		t.Fatal(err)
	}
	gotFinal, ok := engine.markHookCheckFailed(sess, hookEventKindPostTool, cacheKey, scope, owner1, baseRes, "q", nil)
	if !ok || !gotFinal.ShouldInject || gotFinal.AdditionalContext != "FINALIZED_BY_OWNER2" {
		t.Fatalf("late failure should return already-finalized result, got ok=%v res=%+v", ok, gotFinal)
	}
	var afterFinalRaw string
	_ = store.db.QueryRow(
		`SELECT response_json FROM hook_event_cache WHERE session_id = ? AND event_kind = ? AND event_id = ?`,
		sess, hookEventKindPostTool, cacheKey,
	).Scan(&afterFinalRaw)
	entryAfterFinal, ok := decodeHookCheckCache(afterFinalRaw, scope)
	if !ok || entryAfterFinal.Pending || entryAfterFinal.Failed || entryAfterFinal.Result.AdditionalContext != "FINALIZED_BY_OWNER2" {
		t.Fatalf("late failure overwrote finalized cache row: %+v", entryAfterFinal)
	}

	// Case C: owner2 still owns Pending row and IT fails -> marks Failed=true cleanly.
	if _, err := store.db.Exec(
		`UPDATE hook_event_cache SET response_json = ? WHERE session_id = ? AND event_kind = ? AND event_id = ?`,
		string(rawTaken), sess, hookEventKindPostTool, cacheKey,
	); err != nil {
		t.Fatal(err)
	}
	if _, ok := engine.markHookCheckFailed(sess, hookEventKindPostTool, cacheKey, scope, owner2, baseRes, "q", nil); ok {
		t.Fatal("expected alreadyFinalized=false when active owner fails")
	}
	var afterOwnerFailRaw string
	_ = store.db.QueryRow(
		`SELECT response_json FROM hook_event_cache WHERE session_id = ? AND event_kind = ? AND event_id = ?`,
		sess, hookEventKindPostTool, cacheKey,
	).Scan(&afterOwnerFailRaw)
	entryAfterOwnerFail, ok := decodeHookCheckCache(afterOwnerFailRaw, scope)
	if !ok || !entryAfterOwnerFail.Pending || !entryAfterOwnerFail.Failed {
		t.Fatalf("matching owner failure should mark Pending+Failed, got %+v", entryAfterOwnerFail)
	}
}

func TestHookCheckEventStageIsolationPreAndPostTool(t *testing.T) {
	fixture := newHookFixture(t)
	seedMemory(t, fixture.store, "m_stage_err", []seedRevision{{
		id: "st1", scope: fixture.scope, title: "后置失败记忆", status: "active",
		content: "POST_TOOL_ERROR_FIX_SHOULD_INJECT", from: "2026-11-28T00:00:00Z",
	}}, []MemoryAnchor{{
		ID: "a_stage_err", RevisionID: "st1", Scope: fixture.scope, Type: "error_symptom",
		Signature: "stage_collision_err_token", Weight: 1.3,
	}})

	// 1. pre-tool succeeds with tool_use_id="tu-stage-1".
	prePayload := `{"session_id":"sess-stage","tool_use_id":"tu-stage-1","cwd":"` + fixture.workspace + `","tool_name":"Bash","tool_input":{"command":"go test"}}`
	outPre, stderr := runHook(t, []string{"claude", "pre-tool"}, prePayload)
	if stderr != "" || outPre != "{}" {
		t.Fatalf("pre-tool unexpected output=%q stderr=%q", outPre, stderr)
	}

	// 2. post-tool fails with the SAME tool_use_id="tu-stage-1" -> MUST NOT be swallowed by pre-tool cache!
	postPayload := `{"session_id":"sess-stage","tool_use_id":"tu-stage-1","cwd":"` + fixture.workspace + `","tool_name":"Bash","tool_input":{"command":"go test"},"tool_response":{"exit_code":1,"stderr":"stage_collision_err_token"}}`
	outPost, stderr := runHook(t, []string{"claude", "post-tool"}, postPayload)
	if stderr != "" {
		t.Fatalf("post-tool stderr: %q", stderr)
	}
	if ctx := additionalContext(t, outPost); !strings.Contains(ctx, "POST_TOOL_ERROR_FIX_SHOULD_INJECT") {
		t.Fatalf("post-tool failure was swallowed by pre-tool cache: %q", outPost)
	}

	// 3. Same tool_use_id across pre-tool + post-tool must count as 1 tool call (not 2).
	win, err := fixture.engine.loadHookWindow("sess-stage", fixture.scope)
	if err != nil {
		t.Fatal(err)
	}
	if win.ToolCount != 1 || win.ErrorCount != 1 {
		t.Fatalf("expected ToolCount=1 ErrorCount=1 across pre-tool+post-tool same tool_use_id, got ToolCount=%d ErrorCount=%d", win.ToolCount, win.ErrorCount)
	}

	// 4. Replaying post-tool with same tool_use_id returns identical cached injection.
	outPostReplay, _ := runHook(t, []string{"claude", "post-tool"}, postPayload)
	if outPostReplay != outPost {
		t.Fatalf("post-tool replay mismatch:\nfirst=%s\nsecond=%s", outPost, outPostReplay)
	}
}

func TestHookDuraExplicitIsErrorFalseSkipsHeuristicScan(t *testing.T) {
	fixture := newHookFixture(t)
	seedMemory(t, fixture.store, "m_false_pos", []seedRevision{{
		id: "fp1", scope: fixture.scope, title: "超时排查", status: "active",
		content: "SHOULD_NOT_FIRE_ON_SUCCESS_TOOL", from: "2026-11-28T00:00:00Z",
	}}, []MemoryAnchor{{
		ID: "a_false_pos", RevisionID: "fp1", Scope: fixture.scope, Type: "error_symptom",
		Signature: "fatal error: timeout", Weight: 1.3,
	}})

	// 1. Dura post-tool with explicit is_error=false and response text containing "fatal error: timeout".
	okPayload := `{"session_id":"dura-iserr","tool_use_id":"tu-ok-1","cwd":"` + fixture.workspace + `","tool_name":"Read","is_error":false,"tool_response":{"content":"// test comment\nreturn errors.New(\"fatal error: timeout\")"}}`
	out, stderr := runHook(t, []string{"dura", "post-tool"}, okPayload)
	if stderr != "" {
		t.Fatalf("dura post-tool stderr: %q", stderr)
	}
	if out != "{}" {
		t.Fatalf("explicit is_error=false triggered error Recall: %s", out)
	}
	win, err := fixture.engine.loadHookWindow("dura-iserr", fixture.scope)
	if err != nil {
		t.Fatal(err)
	}
	if win.ErrorCount != 0 || win.ToolCount != 1 {
		t.Fatalf("expected ToolCount=1 ErrorCount=0 for is_error=false, got ToolCount=%d ErrorCount=%d", win.ToolCount, win.ErrorCount)
	}

	// 2. Structured exit_code=0 in tool_response also skips heuristic text scan.
	exit0Payload := `{"session_id":"dura-iserr","tool_use_id":"tu-ok-2","cwd":"` + fixture.workspace + `","tool_name":"Bash","tool_response":{"exit_code":0,"stdout":"fatal error: timeout"}}`
	out, _ = runHook(t, []string{"dura", "post-tool"}, exit0Payload)
	if out != "{}" {
		t.Fatalf("explicit exit_code=0 triggered error Recall: %s", out)
	}
	win, _ = fixture.engine.loadHookWindow("dura-iserr", fixture.scope)
	if win.ErrorCount != 0 {
		t.Fatalf("expected ErrorCount=0 after exit_code=0, got %d", win.ErrorCount)
	}

	// 3. Unstructured response (no is_error, no exit_code) still falls back to text heuristic.
	unstructuredPayload := `{"session_id":"dura-iserr","tool_use_id":"tu-err-3","cwd":"` + fixture.workspace + `","tool_name":"Bash","tool_response":{"stderr":"fatal error: timeout"}}`
	out, _ = runHook(t, []string{"dura", "post-tool"}, unstructuredPayload)
	if ctx := additionalContext(t, out); !strings.Contains(ctx, "SHOULD_NOT_FIRE_ON_SUCCESS_TOOL") {
		t.Fatalf("unstructured failure should still fall back to heuristic Recall: %s", out)
	}
	win, _ = fixture.engine.loadHookWindow("dura-iserr", fixture.scope)
	if win.ErrorCount != 1 {
		t.Fatalf("expected ErrorCount=1 after unstructured error, got %d", win.ErrorCount)
	}
}

func TestLegacyPR4HookEventCacheCompatibility(t *testing.T) {
	engine, store, memRoot := testEngine(t)
	scopeA := "project:github.com/tsukisic/pr4-a"
	scopeB := "project:github.com/tsukisic/pr4-b"

	// 1. route-topics legacy unprefixed row belonging to scopeA.
	legacyRoute := TopicRouteResult{
		SessionID: "sess-pr4", Scope: scopeA, ShouldInject: true, AdditionalContext: "PR4_LEGACY_ROUTE_A",
	}
	rawLegacyRoute, _ := json.Marshal(legacyRoute)
	if _, err := store.db.Exec(
		`INSERT INTO hook_event_cache (session_id, event_kind, event_id, response_json, created_at) VALUES (?, ?, ?, ?, ?)`,
		"sess-pr4", hookEventKindRouteTopics, "evt-pr4-route", string(rawLegacyRoute), "2026-12-02T00:00:00Z",
	); err != nil {
		t.Fatal(err)
	}

	// Seed topic card for scopeB so scopeB routes cleanly on its own.
	if err := os.WriteFile(filepath.Join(memRoot, "core", "topics", "b-card.md"),
		[]byte("---\nslug: b-card\ntitle: B 卡\nscopes:\n  - "+scopeB+"\nupdated_at: 2026-11-28T00:00:00Z\n---\nFRESH_ROUTE_FOR_B\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var jevCalls atomic.Int32
	jevSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		jevCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model":   "jev-test",
			"answers": map[string]JevAnswer{"b-card": {Type: "noul", Noul: 0.9}},
		})
	}))
	defer jevSrv.Close()
	engine.JevEndpoint = jevSrv.URL

	// scopeB with same event_id MUST NOT hit or leak scopeA's legacy route row.
	rtB, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-pr4", EventID: "evt-pr4-route", Scope: scopeB, Prompt: "看 B 卡",
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(rtB.AdditionalContext, "PR4_LEGACY_ROUTE_A") || !strings.Contains(rtB.AdditionalContext, "FRESH_ROUTE_FOR_B") {
		t.Fatalf("scopeB leaked or failed on legacy route row: %+v", rtB)
	}
	if jevCalls.Load() != 1 {
		t.Fatalf("expected 1 Jev call for scopeB, got %d", jevCalls.Load())
	}

	// scopeA with same event_id MUST hit legacy row (0 extra Jev calls) and migrate it in place to scoped key.
	rtA, err := engine.RouteTopics(context.Background(), TopicRouteInput{
		SessionID: "sess-pr4", EventID: "evt-pr4-route", Scope: scopeA, Prompt: "看 A 卡",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !rtA.ShouldInject || rtA.AdditionalContext != "PR4_LEGACY_ROUTE_A" {
		t.Fatalf("scopeA failed to hit legacy route row: %+v", rtA)
	}
	if jevCalls.Load() != 1 {
		t.Fatalf("scopeA legacy cache hit should not invoke Jev, calls=%d", jevCalls.Load())
	}
	var migratedCount, legacyCount int
	_ = store.db.QueryRow(`SELECT COUNT(*) FROM hook_event_cache WHERE session_id = ? AND event_kind = ? AND event_id = ?`,
		"sess-pr4", hookEventKindRouteTopics, hookCacheEventKey(scopeA, "evt-pr4-route")).Scan(&migratedCount)
	_ = store.db.QueryRow(`SELECT COUNT(*) FROM hook_event_cache WHERE session_id = ? AND event_kind = ? AND event_id = ?`,
		"sess-pr4", hookEventKindRouteTopics, "evt-pr4-route").Scan(&legacyCount)
	if migratedCount != 1 || legacyCount != 0 {
		t.Fatalf("expected legacy route row migrated in place, migrated=%d legacy=%d", migratedCount, legacyCount)
	}

	// 2. post-tool legacy PR #4 bare HookCheckResult row (no scope field) must NOT leak across scopes.
	legacyTool := HookCheckResult{
		SessionID: "sess-pr4", ToolCount: 1, ErrorCount: 1, WindowSize: 50,
		Triggered: true, Reason: "error", ShouldInject: true, AdditionalContext: "PR4_SECRET_LEAK_A",
	}
	rawLegacyTool, _ := json.Marshal(legacyTool)
	if _, err := store.db.Exec(
		`INSERT INTO hook_event_cache (session_id, event_kind, event_id, response_json, created_at) VALUES (?, ?, ?, ?, ?)`,
		"sess-pr4", hookEventKindPostTool, "tu-pr4-1", string(rawLegacyTool), "2026-12-02T00:00:00Z",
	); err != nil {
		t.Fatal(err)
	}
	toolB, err := engine.HookCheck(context.Background(), HookCheckInput{
		SessionID: "sess-pr4", EventID: "tu-pr4-1", Scope: scopeB, ToolName: "Read",
	})
	if err != nil {
		t.Fatal(err)
	}
	if toolB.ShouldInject || strings.Contains(toolB.AdditionalContext, "PR4_SECRET_LEAK_A") {
		t.Fatalf("legacy un-scoped post-tool row leaked into scopeB: %+v", toolB)
	}
}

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
	scopeB := "project:github.com/tsukisic/beta"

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

	// Project B automatic Hook MUST NOT match Project A's old derivedAnchor text.
	leakRes, err := engine.HookCheck(context.Background(), HookCheckInput{
		SessionID: "sess-beta-1", Scope: scopeB, ToolName: "Bash",
		ErrorText: "ALPHA_PRIVATE_OLD_BODY_SNIPPET",
	})
	if err != nil {
		t.Fatal(err)
	}
	if leakRes.ShouldInject || strings.Contains(leakRes.AdditionalContext, "ALPHA_PRIVATE_OLD_BODY_SNIPPET") {
		t.Fatalf("project B leaked project A old assumption via derivedAnchor: %+v", leakRes)
	}

	// Project B automatic Hook DOES match the clean global symptom and gets only the global fix.
	cleanRes, err := engine.HookCheck(context.Background(), HookCheckInput{
		SessionID: "sess-beta-2", Scope: scopeB, ToolName: "Bash",
		ErrorText: "global_clean_retry_symptom",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !cleanRes.ShouldInject || !strings.Contains(cleanRes.AdditionalContext, "GLOBAL_CLEAN_FIX_BODY") ||
		strings.Contains(cleanRes.AdditionalContext, "ALPHA_PRIVATE_OLD_BODY_SNIPPET") {
		t.Fatalf("project B clean global symptom mismatch: %+v", cleanRes)
	}
}

func TestHookCheckAndAgentHomeGlobalNeverFollowCrossScope(t *testing.T) {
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

	// 1. HookCheck from auto-derived global (OpenBot/Agents/...) must NOT follow parent_id into project A.
	hcAgent, err := engine.HookCheck(context.Background(), HookCheckInput{
		SessionID: "sess-openbot-1", Cwd: agentDir, ToolName: "Bash",
		ErrorText: "agent_home_global_leak_probe",
	})
	if err != nil {
		t.Fatal(err)
	}
	if hcAgent.ShouldInject || len(hcAgent.Hits) != 0 || strings.Contains(hcAgent.AdditionalContext, "SECRET_PROJECT_A_ONLY_SOLUTION") {
		t.Fatalf("HookCheck from OpenBot agent dir leaked project A revision: %+v", hcAgent)
	}

	// 2. HookCheck even with explicit Scope="global" passes AllowCrossScopeFollow=false -> no leak.
	hcGlobal, err := engine.HookCheck(context.Background(), HookCheckInput{
		SessionID: "sess-openbot-2", Scope: memoryGlobalScope, ToolName: "Bash",
		ErrorText: "agent_home_global_leak_probe",
	})
	if err != nil {
		t.Fatal(err)
	}
	if hcGlobal.ShouldInject || len(hcGlobal.Hits) != 0 {
		t.Fatalf("HookCheck with global scope must still pass AllowCrossScopeFollow=false: %+v", hcGlobal)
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
