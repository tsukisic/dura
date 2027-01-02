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
	"sync/atomic"
	"testing"
	"time"
)

func TestSectionMetaParseFormatStripAndExpiredScan(t *testing.T) {
	t.Parallel()
	header := "<!-- key: arch/route-threshold rev: 2 review_after: 2027-03-01 -->"
	body := strings.Replace(header, "arch/route-threshold", "Arch/Route-Threshold", 1) + "\n\n- 旧阈值结论"
	meta := parseSectionMeta(body)
	if meta.Key != "arch/route-threshold" || meta.Rev != 2 || meta.ReviewAfter != "2027-03-01" {
		t.Fatalf("parseSectionMeta=%+v", meta)
	}
	if got := formatSectionMeta(meta); got != header {
		t.Fatalf("formatSectionMeta=%q want %q", got, header)
	}
	if got := stripSectionMeta(body); got != "- 旧阈值结论" {
		t.Fatalf("stripSectionMeta=%q", got)
	}
	// Duplicate header comments are all peeled together.
	duplicated := header + "\n\n" + header + "\n\n- 正文"
	if got := stripSectionMeta(duplicated); got != "- 正文" {
		t.Fatalf("strip duplicate meta=%q", got)
	}
	// Plain HTML comments are not metadata.
	plain := "<!-- TODO note -->\n- 正文"
	if got := stripSectionMeta(plain); got != strings.TrimSpace(plain) {
		t.Fatalf("plain comment should be preserved, got %q", got)
	}

	md := strings.Join([]string{
		"# 主题卡",
		"",
		"## 现行",
		"",
		"<!-- key: ops/caddy-port rev: 1 review_after: 2027-03-01 -->",
		"",
		"- 今日复核但未到期",
		"",
		"## 待复核",
		"",
		"<!-- key: ops/old-route rev: 2 review_after: 2027-02-28 -->",
		"",
		"- 到期内容",
		"",
		"## 无元数据",
		"",
		"- 普通板块",
	}, "\n")
	expired := scanExpiredReviewSections(md, mustTime(t, "2027-03-01T08:00:00Z"))
	if len(expired) != 1 {
		t.Fatalf("expired=%+v want 1", expired)
	}
	if expired[0].Heading != "待复核" || expired[0].Key != "ops/old-route" || expired[0].ReviewAfter != "2027-02-28" {
		t.Fatalf("unexpected expired section: %+v", expired[0])
	}
}

func TestUpsertSectionTopicKeyEvolvesInPlaceAndTracksRevReviewAfter(t *testing.T) {
	t.Parallel()
	initial := strings.Join([]string{
		"# 架构卡",
		"",
		"## 路由阈值",
		"",
		"<!-- key: arch/route-threshold rev: 1 review_after: 2027-03-01 -->",
		"",
		"- 旧阈值 10s",
		"",
		"## 其他",
		"",
		"- 保持不动",
	}, "\n")
	board := newSectionBoard(initial, boardConfig{FallbackTitle: "架构卡", Validate: validateTopicCardBody})
	upsert := func(args map[string]any) {
		t.Helper()
		raw, err := json.Marshal(args)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := board.runUpsertSection(context.Background(), string(raw))
		if err != nil {
			t.Fatalf("runUpsertSection error: %v", err)
		}
		if !strings.Contains(resp, `"ok":true`) {
			t.Fatalf("upsert rejected: %s", resp)
		}
	}

	// Title changed but topic_key matches: evolve the same section in place,
	// strip the duplicate meta comment from body, increment rev, keep review_after.
	upsert(map[string]any{
		"heading":   "路由阈值（新）",
		"topic_key": "Arch/Route-Threshold",
		"body":      "<!-- key: arch/route-threshold rev: 9 -->\n\n- 新阈值 5s",
	})
	if len(board.doc.Sections) != 2 {
		t.Fatalf("expected in-place evolution, sections=%d:\n%s", len(board.doc.Sections), board.doc.Render())
	}
	sec := board.doc.Sections[0]
	if sec.Heading != "路由阈值（新）" {
		t.Fatalf("heading not updated: %q", sec.Heading)
	}
	if strings.Count(sec.Body, "<!--") != 1 {
		t.Fatalf("duplicate meta comments survived:\n%s", sec.Body)
	}
	meta := parseSectionMeta(sec.Body)
	if meta.Key != "arch/route-threshold" || meta.Rev != 2 || meta.ReviewAfter != "2027-03-01" {
		t.Fatalf("after evolution meta=%+v\nbody=%s", meta, sec.Body)
	}
	if !strings.Contains(sec.Body, "- 新阈值 5s") || strings.Contains(sec.Body, "- 旧阈值 10s") {
		t.Fatalf("section body not replaced:\n%s", sec.Body)
	}

	// Identical content again must not increment rev.
	upsert(map[string]any{
		"heading":   "路由阈值（新）",
		"topic_key": "arch/route-threshold",
		"body":      "- 新阈值 5s",
	})
	meta = parseSectionMeta(board.doc.Sections[0].Body)
	if meta.Rev != 2 {
		t.Fatalf("unchanged upsert bumped rev: %+v", meta)
	}

	// New content bumps rev; explicit review_after overrides.
	upsert(map[string]any{
		"heading":      "路由阈值（新）",
		"topic_key":    "arch/route-threshold",
		"body":         "- 阈值改为 3s",
		"review_after": "2028-01-15",
	})
	meta = parseSectionMeta(board.doc.Sections[0].Body)
	if meta.Rev != 3 || meta.ReviewAfter != "2028-01-15" {
		t.Fatalf("explicit review_after update failed: %+v", meta)
	}

	// Empty string keeps existing review_after.
	upsert(map[string]any{
		"heading":      "路由阈值（新）",
		"topic_key":    "arch/route-threshold",
		"body":         "- 阈值改为 2s",
		"review_after": "",
	})
	meta = parseSectionMeta(board.doc.Sections[0].Body)
	if meta.Rev != 4 || meta.ReviewAfter != "2028-01-15" {
		t.Fatalf("empty review_after should preserve date: %+v", meta)
	}

	// clear/none removes review_after explicitly.
	upsert(map[string]any{
		"heading":      "路由阈值（新）",
		"topic_key":    "arch/route-threshold",
		"body":         "- 阈值改为 1s",
		"review_after": "clear",
	})
	meta = parseSectionMeta(board.doc.Sections[0].Body)
	if meta.Rev != 5 || meta.ReviewAfter != "" {
		t.Fatalf("clear review_after failed: %+v", meta)
	}

	// First explicit topic_key write on a new section starts at rev 1.
	upsert(map[string]any{
		"heading":   "新板块",
		"topic_key": "ops/new-seat",
		"body":      "- fresh",
	})
	var found bool
	for _, s := range board.doc.Sections {
		if s.Heading == "新板块" {
			found = true
			m := parseSectionMeta(s.Body)
			if m.Key != "ops/new-seat" || m.Rev != 1 {
				t.Fatalf("new keyed section meta=%+v", m)
			}
		}
	}
	if !found {
		t.Fatal("new section not created")
	}
}

func TestCompileTopicCardAppendsExpiredReviewReminderWithoutAutoDelete(t *testing.T) {
	t.Parallel()
	engine, _, _ := sessionEngine(t)
	priorBody := strings.Join([]string{
		"# 运维卡",
		"",
		"## 端口映射",
		"",
		"<!-- key: ops/caddy-port rev: 1 review_after: 2026-01-01 -->",
		"",
		"- 旧端口 8080 需复核",
	}, "\n")
	prior := MemoryTopicCard{Slug: "ops", Title: "运维卡", Body: priorBody}
	var promptSeen string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode: %v", err)
		}
		if len(req.Messages) >= 2 {
			promptSeen = req.Messages[1].Content
		}
		writeBoardToolCallsSSE(w, testToolCallSpec{Name: "finish"})
	}))
	defer server.Close()
	upd := stage2TopicUpdate{Slug: "ops", Title: "运维卡", Notes: "例行核对"}
	body, _, err := engine.compileTopicCard(
		context.Background(), newChatClient(server.URL, "", "test/chat"),
		upd, prior, true, "", nil, nil, nil, nil, mustTime(t, "2027-03-01T00:00:00Z"),
	)
	if err != nil {
		t.Fatalf("compileTopicCard failed: %v", err)
	}
	wantReminder := "## 待复核板块（review_after 已到期，请结合新证据核验刷新或删除，切勿无依据硬删）"
	if !strings.Contains(promptSeen, wantReminder) || !strings.Contains(promptSeen, "ops/caddy-port") {
		t.Fatalf("expired review reminder missing from prompt:\n%s", promptSeen)
	}
	if !strings.Contains(body, "旧端口 8080 需复核") {
		t.Fatalf("soft reminder must not auto-delete section, got:\n%s", body)
	}
}

func TestSafeFSWriteMarkdownIfChangedSkipsNoOpAndValidatesOwnershipSHA(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := sessionEngine(t)
	path := filepath.Join(memRoot, "core", "noop.md")
	content := "alpha\nbeta\n"
	target, err := engine.files.resolve(path, false)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	written, err := engine.files.WriteMarkdownIfChanged(ctx, path, content, "dura")
	if err != nil || !written {
		t.Fatalf("first write written=%v err=%v", written, err)
	}
	assertOwnedSha := func(want string) {
		t.Helper()
		var sha string
		if err := store.db.QueryRow(`SELECT sha256 FROM file_ownership WHERE path = ?`, target).Scan(&sha); err != nil {
			t.Fatalf("read ownership: %v", err)
		}
		if sha != want {
			t.Fatalf("ownership sha=%q want %q", sha, want)
		}
	}
	wantSha := hashOf([]byte(content))
	assertOwnedSha(wantSha)

	oldTime := mustTime(t, "2026-01-01T00:00:00Z")
	if err := os.Chtimes(path, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	written, err = engine.files.WriteMarkdownIfChanged(ctx, path, content, "dura")
	if err != nil || written {
		t.Fatalf("identical write must skip: written=%v err=%v", written, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !info.ModTime().Equal(oldTime) {
		t.Fatalf("no-op write changed mtime: %v", info.ModTime())
	}

	// Disk matches but ownership record diverged: must rewrite and repair record.
	if _, err := store.db.Exec(`UPDATE file_ownership SET sha256 = 'tampered' WHERE path = ?`, target); err != nil {
		t.Fatal(err)
	}
	written, err = engine.files.WriteMarkdownIfChanged(ctx, path, content, "dura")
	if err != nil || !written {
		t.Fatalf("ownership mismatch must rewrite: written=%v err=%v", written, err)
	}
	assertOwnedSha(wantSha)

	// Missing ownership record also forces a write and re-records it.
	if _, err := store.db.Exec(`DELETE FROM file_ownership WHERE path = ?`, target); err != nil {
		t.Fatal(err)
	}
	written, err = engine.files.WriteMarkdownIfChanged(ctx, path, content, "dura")
	if err != nil || !written {
		t.Fatalf("missing ownership must rewrite: written=%v err=%v", written, err)
	}
	assertOwnedSha(wantSha)

	// Disk differs: writes normally.
	if err := os.WriteFile(path, []byte("manual edit\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	written, err = engine.files.WriteMarkdownIfChanged(ctx, path, content, "dura")
	if err != nil || !written {
		t.Fatalf("disk change must rewrite: written=%v err=%v", written, err)
	}

	// Scoped variant shares the same no-op semantics.
	scopedRel := "scoped.md"
	w1, err := engine.files.WriteScopedMarkdownIfChanged(ctx, memRoot, memoryTopicsDir, scopedRel, "# Scoped\n", "dura")
	if err != nil || !w1 {
		t.Fatalf("first scoped write: written=%v err=%v", w1, err)
	}
	w2, err := engine.files.WriteScopedMarkdownIfChanged(ctx, memRoot, memoryTopicsDir, scopedRel, "# Scoped\n", "dura")
	if err != nil || w2 {
		t.Fatalf("identical scoped write must skip: written=%v err=%v", w2, err)
	}

	// Canceled contexts must abort before writing files or updating ownership.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	canceledPath := filepath.Join(memRoot, "core", "canceled.md")
	if written, err := engine.files.WriteMarkdownIfChanged(canceledCtx, canceledPath, "never\n", "dura"); !errors.Is(err, context.Canceled) || written {
		t.Fatalf("canceled WriteMarkdownIfChanged: written=%v err=%v", written, err)
	}
	if _, statErr := os.Stat(canceledPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("canceled WriteMarkdownIfChanged created file: %v", statErr)
	}
	if written, err := engine.files.WriteScopedMarkdownIfChanged(canceledCtx, memRoot, memoryTopicsDir, "canceled-scoped.md", "# Never\n", "dura"); !errors.Is(err, context.Canceled) || written {
		t.Fatalf("canceled WriteScopedMarkdownIfChanged: written=%v err=%v", written, err)
	}
	if _, statErr := os.Stat(filepath.Join(memRoot, memoryTopicsDir, "canceled-scoped.md")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("canceled WriteScopedMarkdownIfChanged created file: %v", statErr)
	}
}

func TestStage2SemanticNoOpSkipsTopicAndSummaryRewrite(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := sessionEngine(t)
	now := mustTime(t, "2026-12-08T12:00:00Z")

	summary := "# Memory Summary\n\n## User Profile\n- dev-user\n\n## User Preferences\n- 简洁\n\n## General Tips\n- 稳健\n\n## Topic Map\n- **arch**（架构）：现状 [topics/arch.md]\n"
	summaryAbs := filepath.Join(memRoot, filepath.FromSlash(memorySummaryFile))
	if err := os.MkdirAll(filepath.Dir(summaryAbs), 0o700); err != nil {
		t.Fatal(err)
	}
	if written, err := engine.files.WriteMarkdownIfChanged(context.Background(), summaryAbs, summary, "dura"); err != nil || !written {
		t.Fatalf("seed summary written=%v err=%v", written, err)
	}
	cardBody := "# 架构\n\n## 现状\n\n- 稳定基线。"
	if _, err := engine.writeTopicCard(MemoryTopicCard{
		Slug: "arch", Title: "架构", Body: cardBody, UpdatedAt: "2026-12-01T00:00:00Z",
	}); err != nil {
		t.Fatal(err)
	}
	cards, err := engine.ListTopicCards()
	if err != nil {
		t.Fatal(err)
	}
	syncedSummary := strings.TrimSpace(syncMemorySummaryTopicMap(summary, cards)) + "\n"
	if syncedSummary != summary {
		summary = syncedSummary
		if _, err := engine.files.WriteMarkdownIfChanged(context.Background(), summaryAbs, summary, "dura"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, ts, body, created_at)
		VALUES ('ev_noop', 'cli', 'fact', 'global', '2026-12-08T10:00:00Z', '核对现状但不改内容', '2026-12-08T10:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	oldTime := mustTime(t, "2026-01-01T00:00:00Z")
	cardPath := filepath.Join(memRoot, memoryTopicsDir, "arch.md")
	for _, p := range []string{summaryAbs, cardPath} {
		if err := os.Chtimes(p, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
	}

	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode: %v", err)
		}
		sys := req.Messages[0].Content
		switch {
		case strings.Contains(sys, "Stage 2A"):
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{
					"role":    "assistant",
					"content": `{"update_summary":false,"topic_updates":[{"slug":"arch","title":"架构","notes":"核对现状"}]}`,
				}}},
			})
		case strings.Contains(sys, "Stage 2B"):
			// No edits: board returns the exact prior body.
			writeBoardToolCallsSSE(w, testToolCallSpec{Name: "finish"})
		default:
			t.Errorf("unexpected Stage 2C call with unchanged valid summary: %s", sys)
			writeBoardToolCallsSSE(w, testToolCallSpec{Name: "finish"})
		}
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "test/chat")
	updated, writtenTopics, usedCalls, err := engine.runStage2MemorySummaryPass(context.Background(), client, now, false, nil)
	if err != nil {
		t.Fatalf("stage2 no-op pass failed: %v", err)
	}
	if !updated || len(writtenTopics) != 0 || usedCalls != 2 || calls.Load() != 2 {
		t.Fatalf("no-op pass unexpected: updated=%v written=%v usedCalls=%d http=%d", updated, writtenTopics, usedCalls, calls.Load())
	}
	for _, p := range []string{summaryAbs, cardPath} {
		info, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		if !info.ModTime().Equal(oldTime) {
			t.Fatalf("semantic no-op rewrote %s: mtime=%v", p, info.ModTime())
		}
	}
	cardRaw, err := os.ReadFile(cardPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(cardRaw), `updated_at: "2026-12-01T00:00:00Z"`) {
		t.Fatalf("no-op rewrite lost original UpdatedAt:\n%s", cardRaw)
	}
}

func TestPendingStage1SessionsQuietPeriodDebounceAndEndedBypass(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	now := mustTime(t, "2026-12-08T12:00:00Z")
	insert := func(id, sessionID, kind string, at time.Time) {
		t.Helper()
		if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, session_id, ts, body, created_at)
			VALUES (?, 'session:codex', ?, 'global', ?, ?, ?, ?)`,
			id, kind, sessionID, at.UTC().Format(time.RFC3339), "session "+sessionID, at.UTC().Format(time.RFC3339)); err != nil {
			t.Fatal(err)
		}
	}
	insert("ev_active", "active-sess", "session_trace", now.Add(-2*time.Minute))
	insert("ev_quiet", "quiet-sess", "session_trace", now.Add(-20*time.Minute))
	insert("ev_final", "final-sess", "turn_final", now.Add(-1*time.Minute))
	insert("ev_final2", "final-transcript-sess", "transcript_final", now.Add(-30*time.Second))

	batches, err := engine.pendingStage1Sessions(context.Background(), now, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]stage1SessionBatch, len(batches))
	for _, b := range batches {
		got[b.SessionID] = b
	}
	if _, ok := got["active-sess"]; ok {
		t.Fatalf("active session within quiet period was not debounced: %+v", batches)
	}
	if _, ok := got["quiet-sess"]; !ok {
		t.Fatalf("quiet session missing: %+v", batches)
	}
	for _, id := range []string{"final-sess", "final-transcript-sess"} {
		if b, ok := got[id]; !ok || !b.SessionEnded {
			t.Fatalf("ended session %s missing or not marked ended: %+v", id, b)
		}
	}
	if got["quiet-sess"].SessionEnded {
		t.Fatalf("quiet session incorrectly marked ended: %+v", got["quiet-sess"])
	}

	// Once the active session has been quiet long enough it is admitted.
	later, err := engine.pendingStage1Sessions(context.Background(), now.Add(9*time.Minute), 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	foundActive := false
	for _, b := range later {
		if b.SessionID == "active-sess" {
			foundActive = true
		}
	}
	if !foundActive {
		t.Fatalf("still-active session not admitted after quiet period elapsed: %+v", later)
	}

	// QuietPeriod == 0 bypasses debounce completely.
	all, err := engine.pendingStage1Sessions(context.Background(), now, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 4 {
		t.Fatalf("quietPeriod=0 should admit all sessions, got %d", len(all))
	}
}

func TestPendingStage1SessionsActiveDoesNotStarveQuietUnderMaxQuota(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	now := mustTime(t, "2026-12-08T12:00:00Z")
	insert := func(id, sessionID string, at time.Time) {
		t.Helper()
		if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, session_id, ts, body, created_at)
			VALUES (?, 'session:codex', 'session_trace', 'global', ?, ?, ?, ?)`,
			id, sessionID, at.UTC().Format(time.RFC3339), "body", at.UTC().Format(time.RFC3339)); err != nil {
			t.Fatal(err)
		}
	}
	// 20 active sessions have their first (old) event before the quiet session,
	// so an early stage1MaxSessions truncation would drop the quiet session.
	for i := 0; i < stage1MaxSessions; i++ {
		sid := fmt.Sprintf("active-%02d", i)
		insert(fmt.Sprintf("%s-old", sid), sid, now.Add(-100*time.Minute).Add(time.Duration(i)*time.Second))
		insert(fmt.Sprintf("%s-new", sid), sid, now.Add(-time.Minute))
	}
	insert("quiet-starved", "quiet-starved-sess", now.Add(-30*time.Minute))

	batches, err := engine.pendingStage1Sessions(context.Background(), now, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 1 || batches[0].SessionID != "quiet-starved-sess" {
		t.Fatalf("quiet session starved by active quota: %+v", batches)
	}
}

func TestRunStage1SessionSummariesAndRunConsolidateOnceQuietPeriodWiring(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	now := mustTime(t, "2026-12-08T12:00:00Z")
	engine.now = func() time.Time { return now }
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, session_id, ts, body, created_at)
		VALUES ('ev_wire', 'session:codex', 'session_trace', 'global', 'wire-sess', ?, 'turn 1 user: hi', ?)`,
		now.Add(-2*time.Minute).UTC().Format(time.RFC3339), now.Add(-2*time.Minute).UTC().Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	unreachable := newChatClient("http://127.0.0.1:1", "", "test/chat")
	written, calls, err := engine.runStage1SessionSummaries(context.Background(), unreachable, now, 10*time.Minute, nil)
	if err != nil || len(written) != 0 || calls != 0 {
		t.Fatalf("quiet wiring failed: written=%v calls=%d err=%v", written, calls, err)
	}

	// RunConsolidateOnce defaults to sessionQuietPeriod and must skip the active session.
	engine.UpdateConfig(Config{APIBaseURL: "http://127.0.0.1:1/v1", APIKey: "k", AgentModel: "test/chat"})
	report, err := engine.RunConsolidateOnce(context.Background(), ConsolidateInput{})
	if err != nil || report.ModelCalls != 0 {
		t.Fatalf("RunConsolidateOnce default quiet period failed: report=%+v err=%v", report, err)
	}

	// QuietMinutes:&0 explicitly bypasses the default and reaches the model.
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": `{"skip":true}`}}},
		})
	}))
	defer server.Close()
	engine.UpdateConfig(Config{APIBaseURL: server.URL, APIKey: "k", AgentModel: "test/chat"})
	zero := 0
	report, err = engine.RunConsolidateOnce(context.Background(), ConsolidateInput{
		QuietMinutes: &zero,
	})
	if err != nil || requests.Load() == 0 {
		t.Fatalf("QuietMinutes=0 bypass failed: requests=%d report=%+v err=%v", requests.Load(), report, err)
	}
	if report.ModelCalls != 1 {
		t.Fatalf("expected 1 stage1 model call, got %+v", report)
	}
}
