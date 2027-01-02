package memory

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTwoStagePipelineEndToEndSummaryRecallAndSessionStart(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := sessionEngine(t)

	// Seed one non-code infra session in events (as ScanSessions would write).
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, cwd, session_id, ts, body, created_at)
		VALUES ('ev_s1', 'session:antigravity', 'session_trace', 'global', '/home/dev/OpenBot/Agents/agent-1', 'sess-infra-01',
		'2026-11-27T10:00:00Z',
		'用户排查测试机 Envoy TLS 网关连接超时，发现防火墙 nftables 挡住了 8443 端口；同时提到正在规划 Q4 发布，主推 gateway 和 runtime 两个模块。',
		'2026-11-27T10:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	// Seed one trivial session that Stage 1 should skip.
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, cwd, session_id, ts, body, created_at)
		VALUES ('ev_s2', 'session:codex', 'session_trace', 'global', '/home/dev', 'sess-chat-02',
		'2026-11-27T10:05:00Z', '你好，帮我把这句话润色成 900 字。', '2026-11-27T10:05:00Z')`); err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		calls.Add(1)
		sys := ""
		user := ""
		if len(req.Messages) >= 2 {
			sys, user = req.Messages[0].Content, req.Messages[1].Content
		}
		reply := ""
		switch {
		case strings.Contains(sys, "Stage 1") && strings.Contains(user, "sess-chat-02"):
			reply = `{"skip":true}`
		case strings.Contains(sys, "Stage 1"):
			reply = `{
  "skip": false,
  "topic": "测试机网关端口与发布规划",
  "domain": "infra",
  "summary": "排查测试机 Envoy TLS 网关连接超时，确认是 nftables 防火墙拦住了 8443 端口；同时确定 Q4 发布以 gateway 与 runtime 为核心模块。",
  "reusable_knowledge": ["测试机 Envoy 监听 8443 端口需放行 nftables", "Q4 核心发布模块：gateway、runtime"],
  "failures_and_lessons": [{"title":"nftables 拦截 8443","symptom":"envoy ingress timeout 8443","lesson":"检查并放行 nftables tcp 8443","files":[]}],
  "user_signals": ["正在推进 Q4 版本发布"]
}`
		case strings.Contains(sys, "Stage 2A"):
			reply = `{"update_summary":true,"summary_notes":"建立初始总览","topic_updates":[]}`
		case strings.Contains(sys, "Stage 2C"):
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Profile", "body": "- 正在推进 Q4 版本发布，核心模块为 gateway 与 runtime。"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Preferences", "body": "- 追求简单优雅的工程实现。"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": "- 排查网关连接超时先核对防火墙端口。"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "What's in Memory", "body": "### 测试机网络运维\n- Envoy 8443 端口需放行 nftables（见 summaries/ 对应档案）。"}},
				testToolCallSpec{Name: "finish"},
			)
			return
		default:
			t.Errorf("unexpected prompt sys=%q", sys)
			http.Error(w, "unexpected", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": reply}}},
		})
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")

	report, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now:  mustTime(t, "2026-11-27T12:00:00Z"),
		Chat: client,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.SummaryFiles) != 1 || !report.SummaryUpdated {
		t.Fatalf("unexpected two-stage report: %+v", report)
	}

	// 1. Stage 1 summary file exists and is readable via whitelisted Read().
	readSummary, err := engine.Read(report.SummaryFiles[0])
	if err != nil || !strings.Contains(readSummary.Content, "nftables") {
		t.Fatalf("read Stage 1 summary failed: %+v err=%v", readSummary, err)
	}
	// 2. Stage 2 memory_summary.md exists and is injected in SessionStart from ANY directory!
	otherRepo := t.TempDir()
	ctxRes, err := engine.Context(otherRepo, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ctxRes.MemorySummary, "Q4 版本发布") || !strings.Contains(ctxRes.MemorySummary, "nftables") {
		t.Fatalf("SessionStart Context missing memory_summary.md: %+v", ctxRes)
	}
	rendered := hookSessionContext(ctxRes)
	if !strings.Contains(rendered, "User Profile") || !strings.Contains(rendered, "测试机网络运维") {
		t.Fatalf("hookSessionContext missing overview:\n%s", rendered)
	}

	// 3. Cross-directory recall finds the lesson in the original summary.
	recallRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Cwd:   otherRepo,
		Query: "envoy 8443",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(recallRes.Hits) == 0 || !strings.Contains(recallRes.Hits[0].Content, "nftables tcp 8443") {
		t.Fatalf("cross-domain recall missed lesson: %+v", recallRes)
	}

	// 4. Running a second time with no new sessions spends zero model calls.
	beforeCalls := calls.Load()
	second, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now:  mustTime(t, "2026-11-27T12:10:00Z"),
		Chat: client,
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != beforeCalls || second.ModelCalls != 0 {
		t.Fatalf("idle second pass must spend 0 model calls, got %d", second.ModelCalls)
	}
	if _, err := os.Stat(filepath.Join(memRoot, memorySummaryFile)); err != nil {
		t.Fatalf("memory_summary.md missing: %v", err)
	}
}

func TestSessionScanUnchangedIgnoresSubsecondMtime(t *testing.T) {
	t.Parallel()
	engine, _, _ := sessionEngine(t)
	root := t.TempDir()
	piDir := filepath.Join(root, "pi")
	if err := os.MkdirAll(piDir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(piDir, "subsec.jsonl")
	if err := os.WriteFile(file, []byte(
		`{"type":"session","id":"sub1","timestamp":"2026-11-27T10:00:00Z","cwd":"/work/repo"}`+"\n"+
			`{"type":"message","timestamp":"2026-11-27T10:01:00Z","message":{"role":"user","content":"测试纳秒时间"}}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}
	subsec := mustTime(t, "2026-11-27T10:01:00Z").Add(789 * time.Millisecond)
	if err := os.Chtimes(file, subsec, subsec); err != nil {
		t.Fatal(err)
	}
	roots := &SessionSourceRoots{Pi: []string{piDir}}
	now := mustTime(t, "2026-11-27T12:00:00Z")
	first, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:              roots,
		Now:                now,
		QuietPeriod:        0,
		BaselineOnFirstRun: true,
	})
	if err != nil || first.SkippedBaseline != 1 {
		t.Fatalf("first baseline scan: %+v err=%v", first, err)
	}
	second, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:              roots,
		Now:                now.Add(time.Minute),
		QuietPeriod:        0,
		BaselineOnFirstRun: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if second.SkippedUnchanged != 1 || second.Scanned != 0 {
		t.Fatalf("unchanged file with subsecond mtime should be skipped: %+v", second)
	}
}

func TestPrioritizeStage1BodiesKeepsUserAndErrorsFirst(t *testing.T) {
	t.Parallel()
	toolNoise := strings.Repeat("turn 2 assistant [tools: read_file]: reading file...\n", 80)
	body := "[session agy/s1] cwd=/repo\nturn 1 user: 决定用两阶段记忆架构\n" + toolNoise +
		"turn 90 assistant: ERROR exit status 1: nil pointer\nturn 91 assistant: 最终结论是保留双索引\n"
	got := prioritizeStage1Bodies([]string{body}, 600)
	if !strings.Contains(got, "决定用两阶段记忆架构") || !strings.Contains(got, "ERROR exit status 1") || !strings.Contains(got, "最终结论是保留双索引") {
		t.Fatalf("high-signal turns dropped:\n%s", got)
	}
}

func TestSessionScanFallsBackToRouteScope(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	if _, err := store.db.Exec(`INSERT INTO route_state (session_id, scope, injected_json, last_prompt_hash, degraded_noticed, updated_at)
		VALUES ('sess-ag-1', 'project:github.com/tsukisic/dura', '[]', '', 0, '2026-11-27T10:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	brain := filepath.Join(t.TempDir(), "brain")
	logDir := filepath.Join(brain, "sess-ag-1", ".system_generated", "logs")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// No conversation_metadata.json and no <workspace_folders> tag: must recover scope from route_state.
	transcript := `{"type":"USER_INPUT","created_at":"2026-11-27T10:00:00Z","content":"讨论 durable engine 重放设计"}` + "\n"
	if err := os.WriteFile(filepath.Join(logDir, "transcript_full.jsonl"), []byte(transcript), 0o644); err != nil {
		t.Fatal(err)
	}
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots:       &SessionSourceRoots{Antigravity: []string{brain}},
		Now:         mustTime(t, "2026-11-27T12:00:00Z"),
		QuietPeriod: 0,
	})
	if err != nil || report.Scanned != 1 || report.Events == 0 {
		t.Fatalf("scan failed: %+v err=%v", report, err)
	}
	var scope string
	if err := store.db.QueryRow(`SELECT scope FROM events WHERE session_id = 'sess-ag-1' LIMIT 1`).Scan(&scope); err != nil {
		t.Fatal(err)
	}
	if scope != "project:github.com/tsukisic/dura" {
		t.Fatalf("scope=%q want project:github.com/tsukisic/dura", scope)
	}
}

func TestStage2RejectsUnreadableSummaryAndRetriesWithSnapshot(t *testing.T) {
	t.Parallel()
	engine, store, root := sessionEngine(t)
	ctx := t.Context()
	now := mustTime(t, "2026-11-27T12:00:00Z")
	dir := filepath.Join(root, memorySummariesDir)
	path := filepath.Join(dir, "evidence.md")
	outside := filepath.Join(t.TempDir(), "fixture.md")
	if err := os.WriteFile(outside, []byte("isolated fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, path); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.findExistingSessionSummary(ctx, "codex", "evidence"); !errors.Is(err, errSymlinkPath) {
		t.Fatalf("Stage 1 prior must reject symbolic links: %v", err)
	}
	oldTS := "2026-11-27T09:00:00Z"
	if err := saveTimeKeyCursor(t.Context(), store, stage2SummaryJob, stage2SummariesKey, oldTS, "old.md", oldTS); err != nil {
		t.Fatal(err)
	}
	updated, calls, err := engine.runStage2MemorySummary(ctx, nil, now, nil)
	if !errors.Is(err, errSymlinkPath) || updated || calls != 0 {
		t.Fatalf("Stage 2 read failure: updated=%v calls=%d err=%v", updated, calls, err)
	}
	wm, found, err := loadWatermark(t.Context(), store, stage2SummaryJob, stage2SummariesKey)
	if err != nil || !found || wm.CursorTS != oldTS {
		t.Fatalf("summary cursor changed: %+v, %v", wm, err)
	}
	if err := os.Rename(path, filepath.Join(dir, "rejected-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ListSessionSummaries(ctx, 0); !errors.Is(err, errNotRegular) {
		t.Fatalf("summary directory entry accepted as Markdown: %v", err)
	}
	if err := os.Rename(path, filepath.Join(dir, "rejected-directory")); err != nil {
		t.Fatal(err)
	}
	stamp := "2026-11-27T10:00:00Z"
	if err := os.WriteFile(path, []byte("---\nupdated_at: "+stamp+"\n---\n\noriginal summary evidence"), 0o600); err != nil {
		t.Fatal(err)
	}
	var observed atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Messages []ChatMessage }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) < 2 ||
			!strings.Contains(req.Messages[1].Content, "original summary evidence") {
			t.Errorf("stage request missing collected evidence: %v", err)
		}
		if observed.Add(1) == 1 {
			if err := json.NewEncoder(w).Encode(map[string]any{"choices": []map[string]any{
				{"message": map[string]any{"content": `{"update_summary":true,"topic_updates":[]}`}},
			}}); err != nil {
				t.Error(err)
			}
			return
		}
		writeBoardToolCallsSSE(w,
			testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Profile", "body": "- restored"}},
			testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Preferences", "body": "- restored"}},
			testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": "- restored"}},
			testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "Topic Map", "body": "- restored"}},
			testToolCallSpec{Name: "finish"},
		)
	}))
	defer server.Close()
	updated, calls, err = engine.runStage2MemorySummary(ctx, newChatClient(server.URL, "", "stub"), now, func(_, _ int, scope string) {
		if strings.HasPrefix(scope, "规划") {
			if err := os.Rename(path, filepath.Join(dir, "collected-evidence")); err != nil {
				t.Fatal(err)
			}
		}
	})
	if err != nil || !updated || calls != 2 || observed.Load() != 2 {
		t.Fatalf("retry did not use captured evidence: updated=%v calls=%d err=%v", updated, calls, err)
	}
	wm, found, err = loadWatermark(t.Context(), store, stage2SummaryJob, stage2SummariesKey)
	if err != nil || !found || wm.CursorTS != stamp {
		t.Fatalf("summary cursor did not advance on successful retry: %+v, %v", wm, err)
	}
}

func TestStage2ReportsBothEvidenceErrorAndFailedRetryWrite(t *testing.T) {
	t.Parallel()
	engine, store, root := sessionEngine(t)
	ctx := t.Context()
	now := mustTime(t, "2026-11-27T12:00:00Z")
	initial := watermark{JobID: stage2SummaryJob, Key: stage2SummaryKey, Status: sessionStatusOK, CursorTS: "2026-11-27T09:00:00Z"}
	if err := saveWatermark(ctx, store, initial); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, memorySummariesDir, "bad.md"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(ctx, `CREATE TRIGGER deny_watermark_update BEFORE UPDATE ON watermarks
    BEGIN SELECT RAISE(ABORT, 'write rejected by test'); END`); err != nil {
		t.Fatal(err)
	}
	updated, calls, err := engine.runStage2MemorySummary(ctx, nil, now, nil)
	if updated || calls != 0 || !errors.Is(err, errNotRegular) || !strings.Contains(err.Error(), "write rejected by test") {
		t.Fatalf("expected both errors: updated=%v calls=%d err=%v", updated, calls, err)
	}
	wm, found, err := loadWatermark(ctx, store, stage2SummaryJob, stage2SummaryKey)
	if err != nil || !found || wm != initial {
		t.Fatalf("failed write changed watermark: %+v, %v", wm, err)
	}
}

func TestStage2CompactsWhenOverBudget(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := sessionEngine(t)
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, ts, body, created_at)
		VALUES ('ev_big', 'cli', 'fact', 'global', '2026-11-27T10:00:00Z', '新增一条需要进入总览的事实', '2026-11-27T10:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		n := calls.Add(1)
		if strings.Contains(req.Messages[0].Content, "Stage 2A") {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{
					"role":    "assistant",
					"content": `{"update_summary":true,"summary_notes":"建立初始总览","topic_updates":[]}`,
				}}},
			})
			return
		}
		if n == 2 {
			// Step 1 on summary board writes an oversized section (>3,600B trigger) and tries to finish.
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Profile", "body": "- ok"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Preferences", "body": "- ok"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": strings.Repeat("- 冗余历史条目内容需要被压缩合并。\n", 240)}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "Topic Map", "body": "- compacted"}},
				testToolCallSpec{Name: "finish"},
			)
			return
		}
		// Step 2 compacts General Tips under hysteresis target (<=2,800B) and finishes.
		writeBoardToolCallsSSE(w,
			testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": "- compacted"}},
			testToolCallSpec{Name: "finish"},
		)
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")
	updated, usedCalls, err := engine.runStage2MemorySummary(context.Background(), client, mustTime(t, "2026-11-27T12:00:00Z"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !updated || usedCalls != 3 || calls.Load() != 3 {
		t.Fatalf("expected 1 plan + 2 board steps: updated=%v usedCalls=%d calls=%d", updated, usedCalls, calls.Load())
	}
	data, err := os.ReadFile(filepath.Join(memRoot, memorySummaryFile))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "compacted") || len(data) > memorySummaryTargetBytes {
		t.Fatalf("expected compacted summary <= %d bytes, len=%d", memorySummaryTargetBytes, len(data))
	}
}

func TestStage2TruncatedReplyDoesNotOverwriteSummaryOrWatermark(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := sessionEngine(t)
	existingPath := filepath.Join(memRoot, memorySummaryFile)
	existingContent := "# Memory Summary\n\n## User Profile\n- 原有完整内容不可被截断覆盖。\n"
	if err := os.MkdirAll(filepath.Dir(existingPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(existingPath, []byte(existingContent), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, ts, body, created_at)
		VALUES ('ev_trunc', 'cli', 'fact', 'global', '2026-11-27T10:00:00Z', '新增一条需要合并的记忆', '2026-11-27T10:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message":       map[string]any{"role": "assistant", "content": "# Memory Summary\n\n对 gateway 可视化约"},
				"finish_reason": "length",
			}},
		})
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")

	updated, _, err := engine.runStage2MemorySummary(context.Background(), client, mustTime(t, "2026-11-27T12:00:00Z"), nil)
	if err == nil || updated {
		t.Fatalf("expected truncation error without update, got updated=%v err=%v", updated, err)
	}
	data, err := os.ReadFile(existingPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != existingContent {
		t.Fatalf("truncated reply overwrote memory_summary.md: %q", string(data))
	}
	if wm, ok, err := loadWatermark(t.Context(), store, stage2SummaryJob, stage2SummaryKey); err != nil || (ok && wm.CursorTS != "") {
		t.Fatalf("truncated reply advanced stage2 watermark: ok=%v wm=%+v err=%v", ok, wm, err)
	}
}

func TestStage1ConsumesLateEventsByIngestOrder(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	ctx := t.Context()
	stamp := "2026-11-27T10:00:00Z"
	now := mustTime(t, "2026-11-27T11:00:00Z")
	insert := func(ctx context.Context, id, ts, body string) error {
		_, err := store.db.ExecContext(ctx, `INSERT OR IGNORE INTO events (id, source, session_id, ts, body)
     VALUES (?, 'session:dura', 's1', ?, ?)`, id, ts, body)
		return err
	}
	if err := insert(ctx, "first", stamp, "first scan"); err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Messages []ChatMessage }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) != 2 {
			t.Errorf("invalid Stage 1 request: %v", err)
			return
		}
		text := req.Messages[1].Content
		switch requests.Add(1) {
		case 1:
			if !strings.Contains(text, "first scan") {
				t.Error("missing first scan")
			}
			// Both events commit after this batch was read.
			if err := insert(r.Context(), "same", stamp, "same second entry"); err != nil {
				t.Error(err)
			}
			if err := insert(r.Context(), "branch", "2026-11-27T09:00:00Z", "older branch entry"); err != nil {
				t.Error(err)
			}
		case 2:
			older, same := strings.Index(text, "older branch entry"), strings.Index(text, "same second entry")
			if older < 0 || same <= older || strings.Contains(text, "first scan") {
				t.Error("late evidence missing, out of timestamp order, or includes previously consumed evidence")
			}
		default:
			t.Error("unexpected repeat model request")
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"choices": []map[string]any{
			{"message": map[string]any{"content": `{"skip":true}`}},
		}}); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "stub")
	for i, want := range []int{1, 1, 0} {
		if i == 2 {
			if err := insert(ctx, "branch", "2026-11-27T09:00:00Z", "older branch entry"); err != nil {
				t.Fatal(err)
			}
		}
		_, calls, err := engine.runStage1SessionSummaries(ctx, client, now, 0, nil)
		if calls != want || err != nil {
			t.Fatalf("pass %d: calls=%d want=%d err=%v", i, calls, want, err)
		}
	}
}

func TestStage1SummaryFilesKeepSessionIdentity(t *testing.T) {
	t.Parallel()
	engine, _, root := sessionEngine(t)
	ctx := t.Context()
	now := mustTime(t, "2026-11-27T10:00:00Z")
	first := stage1SessionBatch{Agent: "codex", SessionID: "01234567-first"}
	second := stage1SessionBatch{Agent: "codex", SessionID: "01234567-second"}
	out := stage1SessionOutput{Topic: "同一主题", Summary: "first session"}
	firstPath, err := engine.writeStage1SummaryFile(ctx, first, out, "", nil, now)
	if err != nil {
		t.Fatal(err)
	}
	out.Summary = "second session"
	secondPath, err := engine.writeStage1SummaryFile(ctx, second, out, "", nil, now)
	if err != nil || firstPath == secondPath {
		t.Fatalf("colliding sessions: first=%q second=%q err=%v", firstPath, secondPath, err)
	}

	for _, batch := range []stage1SessionBatch{first, second} {
		prior, err := engine.findExistingSessionSummary(ctx, batch.Agent, batch.SessionID)
		if err != nil || prior == nil {
			t.Fatalf("missing prior for %s: %v", batch.SessionID, err)
		}
		out.Summary = "follow-up for " + batch.SessionID
		path, err := engine.writeStage1SummaryFile(ctx, batch, out, "", prior, now.Add(time.Hour))
		if err != nil || path != prior.RelPath {
			t.Fatalf("follow-up for %s changed file: %q, %v", batch.SessionID, path, err)
		}
	}
	if _, err := engine.writeStage1SummaryFile(ctx, second, out, "", &existingSessionSummary{RelPath: firstPath}, now); err == nil {
		t.Fatal("accepted update of a different session's archive")
	}
	for i, path := range []string{firstPath, secondPath} {
		data, err := os.ReadFile(filepath.Join(root, path))
		id := []string{first.SessionID, second.SessionID}[i]
		if err != nil || !strings.Contains(string(data), "follow-up for "+id) {
			t.Fatalf("wrong Markdown for %s: %s, %v", id, data, err)
		}
	}
}

func TestStage1FollowUpMergesInPlaceWithoutDuplicatingPitfalls(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := sessionEngine(t)
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, cwd, session_id, ts, body, created_at)
		VALUES ('ev_m1', 'session:antigravity', 'session_trace', 'global', '/home/dev/doc-indexer', 'sess-merge-01',
		'2026-11-27T08:00:00Z', 'turn 1 user: 升级 DocIndexer 并确认走 API 客户端而非 DOM 抓取。', '2026-11-27T08:00:00Z')`); err != nil {
		t.Fatal(err)
	}

	var pass atomic.Int32
	var sawPriorInPrompt atomic.Bool

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []ChatMessage `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		sys, user := "", ""
		if len(req.Messages) >= 2 {
			sys, user = req.Messages[0].Content, req.Messages[1].Content
		}
		reply := ""
		if strings.Contains(sys, "Stage 1") {
			p := pass.Add(1)
			if p == 1 {
				reply = `{
  "skip": false,
  "topic": "DocIndexer 升级与采集方向",
  "domain": "project",
  "summary": "升级 DocIndexer 到上游版本，确认文档采集走 API 客户端而非 DOM。",
  "reusable_knowledge": ["文档采集走 api/client.py 客户端"],
  "failures_and_lessons": [
    {"title":"pytest 旧 venv 路径","symptom":"搬家后 pytest shebang 失效","lesson":"仓库迁移后需重建 .venv","files":["pytest"]},
    {"title":"去重主键待定","symptom":"先用完整 URL 去重会重复","lesson":"暂用作者+标题尝试去重","files":["client.py"]}
  ],
  "user_signals": ["整理公开技术文档语料"]
}`
			} else {
				if strings.Contains(user, "该会话已有前半段档案") && strings.Contains(user, "升级 DocIndexer 到上游版本") {
					sawPriorInPrompt.Store(true)
				}
				reply = `{
  "skip": false,
  "topic": "DocIndexer 升级与文档去重管线",
  "domain": "project",
  "summary": "在升级 DocIndexer 并确认走 API 客户端后，进一步落地了基于 source:item_id 去重与图片 sha256 OCR 缓存的语料管线。",
  "reusable_knowledge": ["文档采集走 api/client.py 客户端", "语料主键统一用 source:item_id，图片按 sha256 缓存 OCR"],
  "failures_and_lessons": [
    {"title":"pytest 旧 venv 路径","symptom":"搬家后 pytest shebang 失效","lesson":"仓库迁移后需重建 .venv","files":["pytest"]},
    {"title":"去重主键改为 source:item_id","symptom":"作者会改名且文档可能无标题","lesson":"一律用 source:item_id 作 canonical key","files":["registry.py"]},
    {"title":"索引数与可访问数不一致","symptom":"85 篇条目仅 75 篇可访问","lesson":"统计口径以实际可访问数为准并记录不可访问状态","files":["registry.py"]}
  ],
  "user_signals": ["将技术文档归档到知识库"]
}`
			}
		} else if strings.Contains(sys, "Stage 2A") {
			reply = `{"update_summary":true,"summary_notes":"记录 DocIndexer 进展","topic_updates":[]}`
		} else if strings.Contains(sys, "Stage 2C") {
			writeBoardToolCallsSSE(w,
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Profile", "body": "- dev-user"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "User Preferences", "body": "- 极简"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "General Tips", "body": "- 核对主键"}},
				testToolCallSpec{Name: "upsert_section", Args: map[string]any{"heading": "What's in Memory", "body": "- DocIndexer"}},
				testToolCallSpec{Name: "finish"},
			)
			return
		} else {
			t.Errorf("unexpected prompt sys=%q", sys)
			http.Error(w, "unexpected", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": reply}}},
		})
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")

	first, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now:  mustTime(t, "2026-11-27T08:15:00Z"),
		Chat: client,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(first.SummaryFiles) != 1 {
		t.Fatalf("first pass unexpected report: %+v", first)
	}
	firstPath := first.SummaryFiles[0]
	prior, err := engine.findExistingSessionSummary(t.Context(), "antigravity", "sess-merge-01")
	if err != nil || prior == nil || len(prior.LessonLines) != 2 {
		t.Fatalf("expected 2 lesson lines from first pass: err=%v prior=%+v", err, prior)
	}

	// Append follow-up turns for the SAME session, now with resolved project scope.
	projectScope := "project:github.com/acme/doc-indexer"
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, cwd, session_id, ts, body, created_at)
		VALUES ('ev_m2', 'session:antigravity', 'session_trace', ?, '/home/dev/doc-indexer', 'sess-merge-01',
		'2026-11-27T09:30:00Z', 'turn 10 user: 改用 source:item_id 做主键并落地 OCR 缓存。', '2026-11-27T09:30:00Z')`, projectScope); err != nil {
		t.Fatal(err)
	}

	second, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now:  mustTime(t, "2026-11-27T10:00:00Z"),
		Chat: client,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !sawPriorInPrompt.Load() {
		t.Fatal("second pass did not include prior summary")
	}
	if len(second.SummaryFiles) != 1 || second.SummaryFiles[0] != firstPath || !second.SummaryUpdated {
		t.Fatalf("second pass must update same path in place and trigger Stage 2: first=%q second=%+v", firstPath, second)
	}
	// Only 1 summary file should exist on disk.
	entries, err := os.ReadDir(filepath.Join(memRoot, memorySummariesDir))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 merged summary file, found %d", len(entries))
	}
	mergedRaw, err := os.ReadFile(filepath.Join(memRoot, filepath.FromSlash(firstPath)))
	if err != nil {
		t.Fatal(err)
	}
	merged := string(mergedRaw)
	if !strings.Contains(merged, "scope: "+projectScope) {
		t.Fatalf("merged summary should upgrade scope to project scope:\n%s", merged)
	}
	if strings.Count(merged, "pytest 旧 venv 路径") != 1 || !strings.Contains(merged, "暂用作者+标题尝试去重") {
		t.Fatalf("merged archive must retain previously recorded lessons without repeating identical entries:\n%s", merged)
	}
	if !strings.Contains(merged, "pytest 旧 venv 路径") || !strings.Contains(merged, "canonical key") || !strings.Contains(merged, "索引数与可访问数不一致") {
		t.Fatalf("merged summary missing expected lesson bullets:\n%s", merged)
	}

}

func TestStage1FollowUpSkipPreservesPriorSummary(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := sessionEngine(t)
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, session_id, ts, body, created_at)
		VALUES ('ev_k1', 'session:codex', 'session_trace', 'global', 'sess-skip-01',
		'2026-11-27T08:00:00Z', '决定采用 SQLite WAL 模式。', '2026-11-27T08:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	var pass atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := pass.Add(1)
		reply := `{"skip":true}`
		if p == 1 {
			reply = `{"skip":false,"topic":"SQLite WAL 决策","domain":"project","summary":"确认使用 SQLite WAL 模式。","reusable_knowledge":[],"failures_and_lessons":[],"user_signals":[]}`
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": reply}}},
		})
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "group/ds-flash")

	first, _, err := engine.runStage1SessionSummaries(context.Background(), client, mustTime(t, "2026-11-27T08:30:00Z"), 0, nil)
	if err != nil || len(first) != 1 {
		t.Fatalf("first pass failed: %v err=%v", first, err)
	}
	before, err := os.ReadFile(filepath.Join(memRoot, filepath.FromSlash(first[0])))
	if err != nil {
		t.Fatal(err)
	}

	// Follow-up trivial turn is skipped; prior summary file must remain intact.
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, session_id, ts, body, created_at)
		VALUES ('ev_k2', 'session:codex', 'session_trace', 'global', 'sess-skip-01',
		'2026-11-27T09:00:00Z', '好的谢谢', '2026-11-27T09:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	second, calls, err := engine.runStage1SessionSummaries(context.Background(), client, mustTime(t, "2026-11-27T09:30:00Z"), 0, nil)
	if err != nil || len(second) != 0 || calls != 1 {
		t.Fatalf("second skip pass unexpected: written=%v calls=%d err=%v", second, calls, err)
	}
	after, err := os.ReadFile(filepath.Join(memRoot, filepath.FromSlash(first[0])))
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(before) {
		t.Fatalf("skip follow-up modified prior summary:\nbefore=%s\nafter=%s", before, after)
	}
}

func TestConsolidatorSchedulePersistsAcrossRestartAndBacksOff(t *testing.T) {
	t.Parallel()
	engine, _, _ := sessionEngine(t)
	emptyRoots := &SessionSourceRoots{}

	// A consolidation without ScanSessions must NOT advance consolidate/last_scan_run.
	t0 := mustTime(t, "2026-11-27T10:00:00Z")
	if _, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now:          t0,
		ScanSessions: false,
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := engine.lastConsolidateRun(t.Context(), true); err != nil || !got.IsZero() {
		t.Fatalf("non-scan run should not advance last_scan_run, got %v", got)
	}
	if got, err := engine.lastConsolidateRun(t.Context(), false); err != nil || !got.Equal(t0) {
		t.Fatalf("non-scan run should advance explicit watermark: got %v want %v", got, t0)
	}

	// A full scan run persists last_scan_run so a fresh scheduler after restart recovers it.
	t1 := mustTime(t, "2026-11-27T11:00:00Z")
	if _, err := engine.Consolidate(context.Background(), ConsolidateOptions{
		Now:          t1,
		ScanSessions: true,
		SessionRoots: emptyRoots,
	}); err != nil {
		t.Fatal(err)
	}
	persisted, err := engine.lastConsolidateRun(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	if !persisted.Equal(t1) {
		t.Fatalf("lastConsolidateRun(true)=%v want %v", persisted, t1)
	}

	sched := newConsolidateScheduler(persisted)
	// 20 minutes after last scan: not due periodically (1h), no desktop idle trigger.
	if sched.due(t1.Add(20*time.Minute), persisted, time.Hour) {
		t.Fatal("should not be due 20m after persisted scan")
	}
	// 65 minutes after last scan (e.g. after daemon restart): immediately due.
	if !sched.due(t1.Add(65*time.Minute), persisted, time.Hour) {
		t.Fatal("should be immediately due after restart once interval elapsed")
	}

	// Failure backs off for consolidateRetryBackoff (10m) instead of swallowing a full hour.
	failAt := t1.Add(65 * time.Minute)
	sched.recordFailure(failAt)
	if sched.due(failAt.Add(5*time.Minute), persisted, time.Hour) {
		t.Fatal("should respect failure backoff window")
	}
	if !sched.due(failAt.Add(consolidateRetryBackoff), persisted, time.Hour) {
		t.Fatal("should retry once failure backoff elapsed")
	}

	// A manual run updating SQLite resets both lastSuccess and backoff.
	manualAt := failAt.Add(3 * time.Minute)
	if sched.due(failAt.Add(15*time.Minute), manualAt, time.Hour) {
		t.Fatal("manual persisted run should advance schedule and prevent duplicate background run")
	}
}
