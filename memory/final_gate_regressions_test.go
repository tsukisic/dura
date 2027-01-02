package memory

import (
	"bytes"
	"context"
	"encoding/json"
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

func TestPrivateTagCannotLeakThroughPromptMarkersOrOuterClosingTagsAndIsLinear(t *testing.T) {
	t.Parallel()

	// P0-1a: Codex prompt marker inside <private> must not slice off <private> and leak SECRET.
	if got := normalizeHostPrompt(hookHostCodex, "<private># My request for Codex: SECRET</private>"); got != "" {
		t.Fatalf("private block leaked across Codex prompt marker: %q", got)
	}
	if got := normalizeHostPrompt(hookHostCodex, "prefix <private># My request for Codex: SECRET</private> visible"); got != "prefix  visible" && got != "prefix visible" {
		if strings.Contains(got, "SECRET") {
			t.Fatalf("SECRET leaked: %q", got)
		}
	}

	// P0-1b: Outer closing tag inside <private> must never prematurely pop <private>.
	if got := normalizeHostPrompt(hookHostAntigravity, "<runtime_info><private></runtime_info>SECRET</private>"); got != "" {
		t.Fatalf("private block popped by outer </runtime_info>: %q", got)
	}

	// P0-1c: Defense-in-depth in sanitizeMemoryPayload strips <private> regardless of reader.
	sanitized := sanitizeMemoryPayload("keep <private>TOP_SECRET</private> tail")
	if strings.Contains(sanitized, "TOP_SECRET") || !strings.Contains(sanitized, "keep") || !strings.Contains(sanitized, "tail") {
		t.Fatalf("sanitizeMemoryPayload did not strip private block: %q", sanitized)
	}

	// P0-1d: Worst-case mismatched closing tags stay strictly O(n) (no quadratic stack scan).
	adversarial := strings.Repeat("<private>", 20000) + strings.Repeat("</runtime_info>", 20000) + "SHOULD_STAY_HIDDEN"
	start := time.Now()
	out := normalizeHostPrompt(hookHostAntigravity, adversarial)
	elapsed := time.Since(start)
	if out != "" {
		t.Fatalf("unclosed private adversarial input leaked text (len=%d)", len(out))
	}
	if elapsed > 2*time.Second {
		t.Fatalf("stripper took too long (%v), possible non-linear behavior", elapsed)
	}
	blockOnly := strings.Repeat("<system-reminder>", 20000) + strings.Repeat("</runtime_info>", 20000)
	start = time.Now()
	if got := stripBlockTagsLinear(blockOnly, map[string]struct{}{"system-reminder": {}, "runtime_info": {}}); got != "" {
		t.Fatalf("expected empty output for unclosed block tags, got len=%d", len(got))
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("stripBlockTagsLinear took too long (%v), possible quadratic scan", elapsed)
	}
}

func TestRealHookCLIPersistsStickySkipAcrossProcessesAndEnforcesAllPaths(t *testing.T) {
	fixture := newHookFixture(t)
	if err := os.WriteFile(filepath.Join(fixture.engine.root, memorySummaryFile), []byte("# 总览\n\n- 关键核心记忆"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.engine.writeTopicCard(MemoryTopicCard{
		Slug: "toolchain-ops", Title: "工具链运维", ScopeKind: "domain",
		Scopes: []string{"global"}, Body: "# 工具链运维\n\n- 出口 DNS 规则",
	}); err != nil {
		t.Fatal(err)
	}
	var jevCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		jevCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model":   "test/jev",
			"answers": map[string]any{"toolchain-ops": JevAnswer{Type: "noul", Noul: 0.95}},
		})
	}))
	defer srv.Close()
	t.Setenv("DURA_MEMORY_DISABLED", "")
	t.Setenv("DURA_MEMORY_DISABLE", "")
	t.Setenv("DURA_MEM_WORKER", "")
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	// Write jev endpoint into config so standalone CLI processes see it if they ever tried to route.
	cfgPath := filepath.Join(os.Getenv(dataDirEnv), "config.json")
	if err := os.WriteFile(cfgPath, []byte(fmt.Sprintf(`{"jevEndpoint":%q}`, srv.URL)), 0o600); err != nil {
		t.Fatal(err)
	}

	const sid = "child-sticky-cli-001"
	// Process 1: delegated subagent first turn via real RunHookCLI persists route_state.skipped=1 with zero LLM calls.
	out1, err1 := runHook(t, []string{"codex", "user-prompt"},
		fmt.Sprintf(`{"session_id":%q,"cwd":%q,"prompt":"[T3 Code: the agent in T3 thread \"parent\" sent this message, not the user.] 请检查出口 DNS 规则"}`, sid, fixture.workspace))
	if out1 != "{}" || err1 != "" {
		t.Fatalf("turn 1 delegated hook: out=%q stderr=%q", out1, err1)
	}
	if jevCalls.Load() != 0 {
		t.Fatalf("delegated turn 1 invoked Jev %d times", jevCalls.Load())
	}
	skipped, err := fixture.engine.routeStateSkipped(context.Background(), sid)
	if err != nil || !skipped {
		t.Fatalf("route_state.skipped not persisted by real CLI: skipped=%v err=%v", skipped, err)
	}

	// Process 2: SessionStart in the same skipped child session injects nothing.
	out2, err2 := runHook(t, []string{"codex", "session-start"},
		fmt.Sprintf(`{"session_id":%q,"cwd":%q}`, sid, fixture.workspace))
	if out2 != "{}" || err2 != "" {
		t.Fatalf("session-start on skipped session should return {}: out=%q stderr=%q", out2, err2)
	}

	// Process 3: Follow-up plain-text user-prompt in the same skipped session makes zero LLM calls and injects nothing.
	out3, err3 := runHook(t, []string{"codex", "user-prompt"},
		fmt.Sprintf(`{"session_id":%q,"cwd":%q,"prompt":"继续排查出口 DNS 规则的具体配置"}`, sid, fixture.workspace))
	if out3 != "{}" || err3 != "" || jevCalls.Load() != 0 {
		t.Fatalf("turn 2 follow-up on skipped session leaked: out=%q stderr=%q calls=%d", out3, err3, jevCalls.Load())
	}

	// Process 4: Stop hook in the same skipped session writes zero events.
	out4, err4 := runHook(t, []string{"codex", "stop"},
		fmt.Sprintf(`{"session_id":%q,"cwd":%q,"turn_key":"t2","user_text":"继续排查","assistant_text":"完成"}`, sid, fixture.workspace))
	if out4 != "{}" || err4 != "" {
		t.Fatalf("stop on skipped session: out=%q stderr=%q", out4, err4)
	}
	var count int
	if err := fixture.store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = ?`, sid).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("expected 0 events for skipped session, got %d", count)
	}

	// Offline scanner also respects route_state.skipped=1.
	codexDir := t.TempDir()
	rollout := filepath.Join(codexDir, "rollout-2027-01-01T00-00-00-"+sid+".jsonl")
	lines := strings.Join([]string{
		fmt.Sprintf(`{"timestamp":"2027-01-01T00:00:00Z","type":"session_meta","payload":{"id":%q,"cwd":%q}}`, sid, fixture.workspace),
		`{"timestamp":"2027-01-01T00:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"普通文本"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(rollout, []byte(lines), 0o600); err != nil {
		t.Fatal(err)
	}
	report, err := fixture.engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots: &SessionSourceRoots{Codex: []string{codexDir}},
		Now:   mustTime(t, "2027-01-01T01:00:00Z"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Sessions) != 1 || report.Sessions[0].Status != sessionStatusDelegated || report.Sessions[0].Events != 0 {
		t.Fatalf("offline scan did not honor route_state.skipped: %+v", report.Sessions)
	}
}

func TestPiOfflineScanStripsPrivateAndDedupesDirectTurnEvents(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	piDir := t.TempDir()
	const sessionUUID = "550e8400-e29b-41d4-a716-446655440000"
	file := filepath.Join(piDir, "2027-01-01T00-00-00_"+sessionUUID+".jsonl")
	raw := strings.Join([]string{
		fmt.Sprintf(`{"type":"session","id":%q,"cwd":"/Users/dev/repo","timestamp":"2027-01-01T00:00:00Z"}`, sessionUUID),
		`{"type":"message","timestamp":"2027-01-01T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"公开问题 <private>PI_SECRET_TOKEN</private> 结尾"}]}}`,
		`{"type":"message","timestamp":"2027-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"已处理"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(file, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}

	// Explicit backfill strips <private> completely.
	rep, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots: &SessionSourceRoots{Pi: []string{piDir}},
		Now:   mustTime(t, "2027-01-01T01:00:00Z"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Sessions) != 1 || rep.Sessions[0].Events != 1 {
		t.Fatalf("unexpected explicit Pi scan report: %+v", rep.Sessions)
	}
	var body string
	if err := store.db.QueryRow(`SELECT body FROM events WHERE session_id = ?`, sessionUUID).Scan(&body); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(body, "PI_SECRET_TOKEN") {
		t.Fatalf("Pi offline scan leaked <private> content:\n%s", body)
	}
	if !strings.Contains(body, "公开问题") {
		t.Fatalf("Pi offline scan lost public text:\n%s", body)
	}

	// When Pi CLI already pushed turn_* events via IngestTurn, explicit scan skips without duplicating.
	engine2, store2, _ := sessionEngine(t)
	if _, err := engine2.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "pi", SessionID: sessionUUID, TurnKey: "pi-turn-1",
		Cwd: "/Users/dev/repo", UserText: "直推问题", AssistantText: "直推回答",
	}); err != nil {
		t.Fatal(err)
	}
	rep2, err := engine2.ScanSessions(context.Background(), SessionScanOptions{
		Roots: &SessionSourceRoots{Pi: []string{piDir}},
		Now:   mustTime(t, "2027-01-01T01:00:00Z"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep2.Sessions) != 1 || rep2.Sessions[0].Events != 0 || rep2.Sessions[0].Status != sessionStatusSame {
		t.Fatalf("explicit Pi scan should skip session with existing turn_* events: %+v", rep2.Sessions)
	}
	var total int
	if err := store2.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = ?`, sessionUUID).Scan(&total); err != nil {
		t.Fatal(err)
	}
	if total != 1 {
		t.Fatalf("expected exactly 1 direct event (no duplicate), got %d", total)
	}
}

func TestSanitizeMemoryPayloadRedactsSecretsAndPreservesProseMentionsOfLockfiles(t *testing.T) {
	t.Parallel()
	// P0-6: server-side secret redaction (assembled dynamically so static secret
	// scanners do not flag synthetic test fixtures).
	synPass := "SYNTHETIC" + "_ONLY"
	synBearer := "SYNTHETIC" + "_BEARER_VAL_12345"
	synAPIKey := "SYNTHETIC" + "_KEY_999"
	synTok := "SYNTHETIC" + "_TOK_VALUE"
	synOpenAI := "sk-proj-" + "abcdefghijklmnopqrstuvwxyz123456"
	synURLPass := "SYNTHETIC" + "_URL_PASS"
	secretSample := strings.Join([]string{
		fmt.Sprintf("tool login(password=%s) called", synPass),
		fmt.Sprintf("Authorization: Bearer %s", synBearer),
		fmt.Sprintf(`{"api_key": %q, "token": %q}`, synAPIKey, synTok),
		fmt.Sprintf("key %s", synOpenAI),
		fmt.Sprintf("url https://alice:%s@example.com/api", synURLPass),
		`normal stats token: 42`,
	}, "\n")
	cleaned := sanitizeMemoryPayload(secretSample)
	for _, secret := range []string{
		synPass,
		synBearer,
		synAPIKey,
		synTok,
		synOpenAI,
		synURLPass,
	} {
		if strings.Contains(cleaned, secret) {
			t.Fatalf("secret %q leaked after sanitizeMemoryPayload:\n%s", secret, cleaned)
		}
	}
	if !strings.Contains(cleaned, "normal stats token: 42") {
		t.Fatalf("benign numeric token count was mangled:\n%s", cleaned)
	}

	// P1-9: prose mentioning go.sum / package-lock.json must never swallow subsequent turns.
	proseTranscript := strings.Join([]string{
		"[session codex/s1] cwd=/repo",
		"2027-01-01T10:00Z turn 1 user: 我刚才顺手修了 go.sum 和 package-lock.json 的冲突，顺便把依赖升到了最新小版本，请帮我核对一下构建日志有没有异常。",
		"2027-01-01T10:01Z turn 2 user: 另外还有一个完全独立的问题：请检查 memory_topic_route.go 的阈值配置是否生效。",
		"(turns 1-2, cursor 300)",
	}, "\n")
	got := sanitizeMemoryPayload(proseTranscript)
	if strings.Contains(got, "[omitted artifact:") {
		t.Fatalf("ordinary prose mentioning lockfiles was falsely folded:\n%s", got)
	}
	if !strings.Contains(got, "turn 2 user:") || !strings.Contains(got, "memory_topic_route.go") {
		t.Fatalf("subsequent turn was swallowed:\n%s", got)
	}
}

func TestHookEnvDisabledAliasAndAGYStopErrorAndCrossSecondIdempotency(t *testing.T) {
	// P0-7: DURA_MEMORY_DISABLED=1 exits before touching store.
	root := t.TempDir()
	blocker := filepath.Join(root, "blocker")
	if err := os.WriteFile(blocker, []byte("not a dir"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(dataDirEnv, filepath.Join(blocker, "data"))
	t.Setenv(duraMemoryEnv, filepath.Join(root, "memory"))
	t.Setenv("DURA_MEMORY_DISABLE", "")
	t.Setenv("DURA_MEM_WORKER", "")
	t.Setenv("DURA_MEMORY_DISABLED", "1")
	out, stderr := runHook(t, []string{"codex", "session-start"}, `{"session_id":"s","cwd":"/repo"}`)
	if out != "{}" || stderr != "" {
		t.Fatalf("DURA_MEMORY_DISABLED=1 did not short-circuit: out=%q stderr=%q", out, stderr)
	}

	// P1-7: AGY stop with non-empty error field short-circuits at zero I/O.
	t.Setenv("DURA_MEMORY_DISABLED", "")
	out, stderr = runHook(t, []string{"agy", "stop"}, `{"conversationId":"c1","workspacePaths":["/repo"],"terminationReason":"other","error":"upstream timeout"}`)
	if out != "{}" || stderr != "" {
		t.Fatalf("AGY stop with error did not short-circuit: out=%q stderr=%q", out, stderr)
	}

	// P1-7 + P1-1: finalModelOutput, Codex turn_id -> turnKey, and cross-second omitted turnKey/ts dedupe.
	fixture := newHookFixture(t)
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	out, stderr = runHook(t, []string{"agy", "stop"},
		fmt.Sprintf(`{"conversationId":"agy-final","workspacePaths":[%q],"turn_id":"turn-agy-1","lastUserInput":"问题","finalModelOutput":"AGY 最终答复"}`, fixture.workspace))
	if out != "{}" || stderr != "" {
		t.Fatalf("agy stop finalModelOutput: out=%q stderr=%q", out, stderr)
	}
	var agyBody, agyRef string
	if err := fixture.store.db.QueryRow(`SELECT body, payload_ref FROM events WHERE session_id = 'agy-final'`).Scan(&agyBody, &agyRef); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(agyBody, "AGY 最终答复") || !strings.HasSuffix(agyRef, "#turn-agy-1") {
		t.Fatalf("finalModelOutput / turn_id not preserved: body=%q ref=%q", agyBody, agyRef)
	}

	// Cross-second retry without turnKey or ts collapses into one idempotent event.
	clock := mustTime(t, "2027-01-01T12:00:00Z")
	fixture.engine.now = func() time.Time { return clock }
	first, err := fixture.engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "pi", SessionID: "retry-sess", Cwd: fixture.workspace,
		UserText: "跨秒重试测试", AssistantText: "一致回答",
	})
	if err != nil || first.Written != 1 {
		t.Fatalf("first ingest failed: %+v err=%v", first, err)
	}
	clock = clock.Add(5 * time.Second)
	second, err := fixture.engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "pi", SessionID: "retry-sess", Cwd: fixture.workspace,
		UserText: "跨秒重试测试", AssistantText: "一致回答",
	})
	if err != nil || !second.Duplicate || second.Written != 0 || second.EventID != first.EventID {
		t.Fatalf("cross-second retry was not deduplicated: first=%+v second=%+v err=%v", first, second, err)
	}
}

func TestShortFileAppendUnder4KiBReadsOnlyNewTurnsAndDenseBurstChunksByBudget(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "rollout-2027-01-01T00-00-00-11111111-2222-3333-4444-555555555555.jsonl")
	turn1 := strings.Join([]string{
		`{"timestamp":"2027-01-01T00:00:00Z","type":"session_meta","payload":{"id":"11111111-2222-3333-4444-555555555555","cwd":"/Users/dev/repo"}}`,
		`{"timestamp":"2027-01-01T00:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"UNIQUE_TURN_ONE_MARKER"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(path, []byte(turn1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots: &SessionSourceRoots{Codex: []string{dir}},
		Now:   mustTime(t, "2027-01-01T01:00:00Z"),
	}); err != nil {
		t.Fatal(err)
	}

	// Append turn 2 while file stays strictly < 4 KiB.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"timestamp":"2027-01-01T00:00:05Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"UNIQUE_TURN_TWO_MARKER"}]}}` + "\n"); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Size() >= sessionPrefixBytes {
		t.Fatalf("fixture must stay under 4 KiB: size=%d err=%v", info.Size(), err)
	}
	if _, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		Roots: &SessionSourceRoots{Codex: []string{dir}},
		Now:   mustTime(t, "2027-01-01T01:00:10Z"),
	}); err != nil {
		t.Fatal(err)
	}

	rows, err := store.db.Query(`SELECT body FROM events WHERE session_id = '11111111-2222-3333-4444-555555555555' ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	oneCount, twoCount := 0, 0
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			t.Fatal(err)
		}
		oneCount += strings.Count(body, "UNIQUE_TURN_ONE_MARKER")
		twoCount += strings.Count(body, "UNIQUE_TURN_TWO_MARKER")
	}
	if oneCount != 1 || twoCount != 1 {
		t.Fatalf("expected each turn exactly once across <4KiB append, got turn1=%d turn2=%d", oneCount, twoCount)
	}

	// P1-10 Part B: dense multi-turn burst (> 6 KiB) chunks by byte budget without dropping final user turn.
	turns := make([]SessionTurn, 0, 12)
	for i := 1; i <= 12; i++ {
		turns = append(turns, SessionTurn{
			TurnSeq: i,
			Role:    "user",
			Text:    fmt.Sprintf("TURN_%02d_MARKER %s", i, strings.Repeat("正文内容", 180)),
		})
	}
	chunks := chunkTurnsForEvents(SessionTranscript{Agent: "codex", SessionID: "burst", Cwd: "/repo", Turns: turns})
	if len(chunks) < 2 {
		t.Fatalf("expected >1 budget-bounded chunk for dense burst, got %d", len(chunks))
	}
	var allBodies bytes.Buffer
	for _, chunk := range chunks {
		allBodies.WriteString(renderSessionSnippet(SessionTranscript{Agent: "codex", SessionID: "burst", Cwd: "/repo"}, chunk))
	}
	if !strings.Contains(allBodies.String(), "TURN_12_MARKER") {
		t.Fatal("trailing user turn was dropped before Stage 1")
	}
}

func TestConcurrentIngestTailAndScanIsAtomicAndRejectsParentSymlink(t *testing.T) {
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	engine, store, _ := sessionEngine(t)

	// P1-4: reject symlink parent directory.
	realDir := t.TempDir()
	realFile := filepath.Join(realDir, "rollout-2027-01-01T00-00-00-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee.jsonl")
	content := strings.Join([]string{
		`{"timestamp":"2027-01-01T00:00:00Z","type":"session_meta","payload":{"id":"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee","cwd":"/Users/dev/repo"}}`,
		`{"timestamp":"2027-01-01T00:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"CONCURRENT_TURN_MARKER"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(realFile, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	linkParent := filepath.Join(t.TempDir(), "symlink-dir")
	if err := os.Symlink(realDir, linkParent); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "codex", Cwd: "/Users/dev/repo",
		TranscriptPath: filepath.Join(linkParent, filepath.Base(realFile)),
	}); err == nil || !strings.Contains(err.Error(), "符号链接") {
		t.Fatalf("expected symlink parent rejection, got err=%v", err)
	}

	// P1-3: concurrent Stop tail-read + background scan stay serialized/atomic with zero duplicate events.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, err := engine.IngestTurn(context.Background(), IngestTurnInput{
				Agent: "codex", Cwd: "/Users/dev/repo", TranscriptPath: realFile,
			}); err != nil {
				errs <- err
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := engine.ScanSessions(context.Background(), SessionScanOptions{
				Roots: &SessionSourceRoots{Codex: []string{realDir}},
				Now:   mustTime(t, "2027-01-01T01:00:00Z"),
			}); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent scan/tail error: %v", err)
	}
	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected 1 deduplicated event under concurrent scan+tail, got %d", count)
	}
}

func TestScopeIsolationAcrossRouteTopicsRecallSummariesMergeAndBoardKeys(t *testing.T) {
	t.Parallel()
	engine, _, memRoot := testEngine(t)

	// P1-5a: filterContextTopicCards excludes unrelated project cards while keeping current, related, and domain.
	cards := []MemoryTopicCard{
		{Slug: "app-a", Title: "App A", ScopeKind: "project", Scopes: []string{"project:github.com/org/app-a"}, Related: []string{"app-c"}},
		{Slug: "app-b", Title: "App B", ScopeKind: "project", Scopes: []string{"project:github.com/org/app-b"}},
		{Slug: "app-c", Title: "App C", ScopeKind: "project", Scopes: []string{"project:github.com/org/app-c"}},
		{Slug: "domain-ops", Title: "Domain Ops", ScopeKind: "domain", Scopes: []string{"global"}},
		{Slug: "personal-life", Title: "Personal", ScopeKind: "personal", Scopes: []string{"global"}},
	}
	filtered := filterContextTopicCards(cards, cards, "project:github.com/org/app-a", "")
	gotSlugs := make(map[string]bool, len(filtered))
	for _, c := range filtered {
		gotSlugs[c.Slug] = true
	}
	if !gotSlugs["app-a"] || !gotSlugs["app-c"] || !gotSlugs["domain-ops"] {
		t.Fatalf("missing expected allowed cards: %+v", gotSlugs)
	}
	if gotSlugs["app-b"] || gotSlugs["personal-life"] {
		t.Fatalf("unrelated project or personal card leaked: %+v", gotSlugs)
	}

	// P1-5b: Recall isolates project-scoped summaries by default and unlocks them with AllProjects.
	sumDir := filepath.Join(memRoot, memorySummariesDir)
	if err := os.MkdirAll(sumDir, 0o700); err != nil {
		t.Fatal(err)
	}
	writeSum := func(name, scope, token string) {
		body := fmt.Sprintf("---\nsession_id: %s\nagent: codex\nscope: %s\ntopic: %s\nupdated_at: \"2027-01-01T10:00:00Z\"\n---\n\n# %s\n\n- %s\n",
			name, scope, token, token, token)
		if err := os.WriteFile(filepath.Join(sumDir, name+".md"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeSum("2027-01-01-codex-a", "project:github.com/org/app-a", "SHARED_RECALL_MARKER appA_detail")
	writeSum("2027-01-01-codex-b", "project:github.com/org/app-b", "SHARED_RECALL_MARKER appB_detail")
	isoRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Query: "SHARED_RECALL_MARKER",
		Scope: "project:github.com/org/app-a",
		Layer: "summaries",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(isoRes.Hits) != 1 || !strings.Contains(isoRes.Hits[0].ReadKey, "codex-a") {
		t.Fatalf("summaries recall leaked cross-project doc: %+v", isoRes.Hits)
	}
	allRes, err := engine.Recall(context.Background(), MemoryRecallInput{
		Query:       "SHARED_RECALL_MARKER",
		Scope:       "project:github.com/org/app-a",
		Layer:       "summaries",
		AllProjects: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(allRes.Hits) != 2 {
		t.Fatalf("AllProjects recall should include both summaries, got %+v", allRes.Hits)
	}

	// P1-6: normalizeStage2LifecycleOps blocks cross-kind auto-merges.
	existing := map[string]MemoryTopicCard{
		"personal-card": {Slug: "personal-card", ScopeKind: "personal", Scopes: []string{"global"}},
		"domain-card":   {Slug: "domain-card", ScopeKind: "domain", Scopes: []string{"global"}},
		"proj-a":        {Slug: "proj-a", ScopeKind: "project", Scopes: []string{"project:a"}},
		"proj-b":        {Slug: "proj-b", ScopeKind: "project", Scopes: []string{"project:b"}},
	}
	merges, _ := normalizeStage2LifecycleOps([]stage2TopicMerge{
		{From: "personal-card", Into: "domain-card", Reason: "bad cross-kind"},
		{From: "proj-a", Into: "domain-card", Reason: "bad escalation"},
		{From: "proj-a", Into: "proj-b", Reason: "same kind ok"},
	}, nil, existing, 4)
	if len(merges) != 1 || merges[0].From != "proj-a" || merges[0].Into != "proj-b" {
		t.Fatalf("cross-kind auto-merge was not blocked: %+v", merges)
	}

	// P2-3: upsert_section rejects overwriting a heading bound to a different topic_key.
	board := newSectionBoard("# 卡\n\n## 架构\n<!-- key: arch/old rev: 3 -->\n- 旧内容\n", boardConfig{
		Label:         "卡",
		FallbackTitle: "卡",
		TargetBytes:   4000,
		TriggerBytes:  5000,
		HardBytes:     6000,
	})
	if _, err := board.runUpsertSection(context.Background(), `{"heading":"架构","topic_key":"arch/new","body":"- 新内容"}`); err == nil {
		t.Fatal("expected topic_key conflict error when heading already carries a different topic_key")
	}
}

func TestRound2Regressions_PrivateAttrSecretRedactionAndTurnKeySeq(t *testing.T) {
	t.Parallel()

	// P0-1 residual: outer quoted attribute must never swallow an opening <private> marker.
	gotCodex := normalizeHostPrompt(hookHostCodex, `<span title="<private>"># My request for Codex: SYNTHETIC_ONLY</private>`)
	if strings.Contains(gotCodex, "SYNTHETIC_ONLY") {
		t.Fatalf("outer tag attribute bypassed <private> in Codex prompt: %q", gotCodex)
	}
	gotAttr := sanitizeMemoryPayload(`<span title="<private>SECRET_ATTR</private>">hello</span>`)
	if strings.Contains(gotAttr, "SECRET_ATTR") || !strings.Contains(gotAttr, "hello") {
		t.Fatalf("inline <private> inside attribute leaked or corrupted text: %q", gotAttr)
	}
	if keep := sanitizeMemoryPayload(`<privately>KEEP_ME</privately>`); !strings.Contains(keep, "KEEP_ME") {
		t.Fatalf("non-private tag <privately> was stripped: %q", keep)
	}

	// P0-6 residual: escaped quotes, truncated quoted passwords, and short Authorization Basic.
	cases := []struct {
		name      string
		input     string
		forbidden []string
		required  []string
	}{
		{
			name:      "json escaped quote inside password",
			input:     `{"password": "abc\"def"}`,
			forbidden: []string{"abc", "def"},
			required:  []string{"[redacted]"},
		},
		{
			name:      "nested json escaped password",
			input:     `{\"password\": \"abc\\\"def\"}`,
			forbidden: []string{"abc", "def"},
			required:  []string{"[redacted]"},
		},
		{
			name:      "truncated quoted password missing closing quote",
			input:     `password="SUPER_SECRET_TRUNCATED`,
			forbidden: []string{"SUPER_SECRET_TRUNCATED"},
			required:  []string{"[redacted]"},
		},
		{
			name:      "short Authorization Basic header",
			input:     `Authorization: Basic YTpi`,
			forbidden: []string{"YTpi"},
			required:  []string{"Authorization: Basic [redacted]"},
		},
		{
			name:      "quoted JSON Authorization Basic header",
			input:     `"Authorization": "Basic YTpi"`,
			forbidden: []string{"YTpi"},
			required:  []string{"Basic [redacted]"},
		},
		{
			name:     "benign prose and numeric token stay intact",
			input:    `Basic setup works; token: 42`,
			required: []string{"Basic setup works", "token: 42"},
		},
	}
	for _, tc := range cases {
		got := sanitizeMemoryPayload(tc.input)
		for _, bad := range tc.forbidden {
			if strings.Contains(got, bad) {
				t.Errorf("%s: secret fragment %q leaked in %q", tc.name, bad, got)
			}
		}
		for _, want := range tc.required {
			if !strings.Contains(got, want) {
				t.Errorf("%s: expected %q in %q", tc.name, want, got)
			}
		}
	}

	// P1-1 residual: fallback turnKey includes TurnSeq and tool lines while keeping retries idempotent.
	engine, _, _ := testEngine(t)
	now := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return now }

	res1, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent:         "codex",
		SessionID:     "sess-seq-key",
		Cwd:           "/repo/demo",
		TurnSeq:       1,
		UserText:      "repeat check",
		AssistantText: "ok",
	})
	if err != nil || res1.Written != 1 || res1.Duplicate {
		t.Fatalf("turn 1 ingest = %+v err=%v", res1, err)
	}
	// Cross-second retry of identical TurnSeq 1 collapses.
	engine.now = func() time.Time { return now.Add(5 * time.Second) }
	res1Dup, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent:         "codex",
		SessionID:     "sess-seq-key",
		Cwd:           "/repo/demo",
		TurnSeq:       1,
		UserText:      "repeat check",
		AssistantText: "ok",
	})
	if err != nil || !res1Dup.Duplicate || res1Dup.EventID != res1.EventID {
		t.Fatalf("turn 1 cross-second retry should dedupe: %+v vs %+v err=%v", res1Dup, res1, err)
	}
	// Distinct TurnSeq 2 with identical text produces a new event.
	res2, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent:         "codex",
		SessionID:     "sess-seq-key",
		Cwd:           "/repo/demo",
		TurnSeq:       2,
		UserText:      "repeat check",
		AssistantText: "ok",
	})
	if err != nil || res2.Written != 1 || res2.Duplicate || res2.EventID == res1.EventID {
		t.Fatalf("turn 2 should not collide with turn 1: %+v vs %+v err=%v", res2, res1, err)
	}
	// Distinct tool activity on same TurnSeq/text also produces a distinct key.
	resTool, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent:         "codex",
		SessionID:     "sess-seq-key",
		Cwd:           "/repo/demo",
		TurnSeq:       2,
		UserText:      "repeat check",
		AssistantText: "ok",
		ToolNames:     []string{"read"},
		ToolLines:     []string{"read(/repo/main.go)"},
	})
	if err != nil || resTool.Written != 1 || resTool.Duplicate || resTool.EventID == res2.EventID {
		t.Fatalf("turn with tool activity should not collide: %+v vs %+v err=%v", resTool, res2, err)
	}
}

func TestRound2Regressions_ForcePiDedupeForceSkippedAndShortHalfLineAppend(t *testing.T) {
	t.Parallel()
	engine, store, _ := sessionEngine(t)
	ctx := context.Background()
	now := time.Date(2027, 1, 2, 11, 0, 0, 0, time.UTC)

	// P0-3 residual: Force:true explicit Pi backfill still dedupes sessions already written by turn-end.
	piSessionID := "22222222-3333-4444-5555-666666666666"
	piRoot := t.TempDir()
	piPath := filepath.Join(piRoot, "2027-01-02T10-00-00-000Z_"+piSessionID+".jsonl")
	piContent := strings.Join([]string{
		`{"type":"session","id":"` + piSessionID + `","cwd":"/repo/demo","timestamp":"2027-01-02T10:00:00Z"}`,
		`{"type":"message","timestamp":"2027-01-02T10:01:00Z","message":{"role":"user","content":[{"type":"text","text":"FORCE_DEDUPE_MARKER"}]}}`,
		`{"type":"message","timestamp":"2027-01-02T10:01:05Z","message":{"role":"assistant","content":[{"type":"text","text":"handled"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(piPath, []byte(piContent), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.IngestTurn(ctx, IngestTurnInput{
		Agent:         "pi",
		SessionID:     piSessionID,
		TurnKey:       "t-force-1",
		Cwd:           "/repo/demo",
		UserText:      "FORCE_DEDUPE_MARKER",
		AssistantText: "handled",
		TS:            "2027-01-02T10:01:05Z",
	}); err != nil {
		t.Fatal(err)
	}
	piRep, err := engine.ScanSessions(ctx, SessionScanOptions{
		Roots:       &SessionSourceRoots{Pi: []string{piRoot}},
		Force:       true,
		QuietPeriod: 0,
		Now:         now,
	})
	if err != nil {
		t.Fatalf("forced Pi scan failed: %v", err)
	}
	if piRep.Events != 0 || len(piRep.Sessions) != 1 || piRep.Sessions[0].Status != sessionStatusSame {
		t.Fatalf("Force:true Pi backfill bypassed direct-turn dedupe: %+v", piRep)
	}
	var piCount int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE session_id = ?`, piSessionID).Scan(&piCount); err != nil {
		t.Fatal(err)
	}
	if piCount != 1 {
		t.Fatalf("expected strictly 1 Pi event after forced backfill, got %d", piCount)
	}

	// P0-2 residual: Force:true JSONL scan still honors route_state.skipped=1.
	codexRoot := t.TempDir()
	skippedID := "33333333-4444-5555-6666-777777777777"
	skippedPath := filepath.Join(codexRoot, "rollout-2027-01-02T10-00-00-"+skippedID+".jsonl")
	skippedContent := strings.Join([]string{
		`{"timestamp":"2027-01-02T10:00:00Z","type":"session_meta","payload":{"id":"` + skippedID + `","cwd":"/repo/demo"}}`,
		`{"timestamp":"2027-01-02T10:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"normal follow-up"}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(skippedPath, []byte(skippedContent), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := engine.withRouteState(ctx, skippedID, "global", func(st *routeState) bool {
		st.skipped = true
		return true
	}); err != nil {
		t.Fatal(err)
	}
	skipRep, err := engine.ScanSessions(ctx, SessionScanOptions{
		Roots:       &SessionSourceRoots{Codex: []string{codexRoot}},
		Force:       true,
		QuietPeriod: 0,
		Now:         now,
	})
	if err != nil {
		t.Fatalf("forced Codex scan failed: %v", err)
	}
	if skipRep.Events != 0 || len(skipRep.Sessions) != 1 || skipRep.Sessions[0].Status != sessionStatusDelegated {
		t.Fatalf("Force:true Codex scan bypassed route_state.skipped: %+v", skipRep)
	}

	// P1-2 residual: short (<4 KiB) file with a complete turn plus a trailing half-line
	// must hash only the consumed prefix so completing the half-line never duplicates turn 1.
	halfRoot := t.TempDir()
	halfID := "44444444-5555-6666-7777-888888888888"
	halfPath := filepath.Join(halfRoot, "rollout-2027-01-02T10-00-00-"+halfID+".jsonl")
	metaLine := `{"timestamp":"2027-01-02T10:00:00Z","type":"session_meta","payload":{"id":"` + halfID + `","cwd":"/repo/demo"}}` + "\n"
	turn1Line := `{"timestamp":"2027-01-02T10:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"HALFLINE_TURN_ONE"}]}}` + "\n"
	turn2Head := `{"timestamp":"2027-01-02T10:00:02Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"HALF`
	turn2Tail := `LINE_TURN_TWO"}]}}` + "\n"
	if err := os.WriteFile(halfPath, []byte(metaLine+turn1Line+turn2Head), 0o600); err != nil {
		t.Fatal(err)
	}
	rep1, err := engine.ScanSessions(ctx, SessionScanOptions{
		Roots:       &SessionSourceRoots{Codex: []string{halfRoot}},
		QuietPeriod: 0,
		Now:         now,
	})
	if err != nil || rep1.Events != 1 {
		t.Fatalf("first half-line scan = %+v err=%v", rep1, err)
	}
	f, err := os.OpenFile(halfPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(turn2Tail); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	rep2, err := engine.ScanSessions(ctx, SessionScanOptions{
		Roots:       &SessionSourceRoots{Codex: []string{halfRoot}},
		QuietPeriod: 0,
		Now:         now.Add(time.Minute),
	})
	if err != nil || rep2.Events != 1 {
		t.Fatalf("second completed half-line scan = %+v err=%v", rep2, err)
	}
	rows, err := store.db.QueryContext(ctx, `SELECT body FROM events WHERE session_id = ? ORDER BY id`, halfID)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var allBodies strings.Builder
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			t.Fatal(err)
		}
		allBodies.WriteString(body)
		allBodies.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	joined := allBodies.String()
	if got := strings.Count(joined, "HALFLINE_TURN_ONE"); got != 1 {
		t.Fatalf("HALFLINE_TURN_ONE appeared %d times (want 1):\n%s", got, joined)
	}
	if got := strings.Count(joined, "HALFLINE_TURN_TWO"); got != 1 {
		t.Fatalf("HALFLINE_TURN_TWO appeared %d times (want 1):\n%s", got, joined)
	}
}

func TestRound2Regressions_Stage2CatalogAndNewCardPersistScopeKind(t *testing.T) {
	t.Parallel()
	engine, store, memRoot := sessionEngine(t)
	now := mustTime(t, "2027-01-02T12:00:00Z")

	// P1-6a: Stage 2A instructions & catalog explicitly advertise three-value scope_kind.
	for _, needle := range []string{`"scope_kind"`, `"project"`, `"personal"`, `"domain"`} {
		if !strings.Contains(stage2Instructions, needle) {
			t.Fatalf("stage2Instructions missing %s", needle)
		}
	}
	catalog := formatTopicsCatalog([]MemoryTopicCard{
		{Slug: "proj-a", Title: "项目A", ScopeKind: "project", Scopes: []string{"project:a"}},
		{Slug: "life-a", Title: "个人A", ScopeKind: "personal", Scopes: []string{"global"}},
		{Slug: "ops-a", Title: "运维A", ScopeKind: "domain", Scopes: []string{"global"}},
	})
	for _, want := range []string{"scope_kind=project", "scope_kind=personal", "scope_kind=domain"} {
		if !strings.Contains(catalog, want) {
			t.Fatalf("formatTopicsCatalog missing %q:\n%s", want, catalog)
		}
	}

	// P1-6b: Stage 2A creating a brand-new card persists its declared scope_kind to disk.
	summary := "# Memory Summary\n\n## User Profile\n- akane\n\n## User Preferences\n- 简洁\n\n## General Tips\n- 稳健\n\n## Topic Map\n"
	summaryAbs := filepath.Join(memRoot, filepath.FromSlash(memorySummaryFile))
	if err := os.MkdirAll(filepath.Dir(summaryAbs), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.files.WriteMarkdownIfChanged(context.Background(), summaryAbs, summary, "dura"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.Exec(`INSERT INTO events (id, source, kind, scope, ts, body, created_at)
		VALUES ('ev_new_card', 'cli', 'fact', 'global', '2027-01-02T10:00:00Z', '新的个人写作偏好', '2027-01-02T10:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
					"role": "assistant",
					"content": `{"update_summary":false,"topic_updates":[` +
						`{"slug":"new-personal","title":"个人随笔","scope_kind":"personal","scopes":["global"],"notes":"新建个人卡"},` +
						`{"slug":"new-domain","title":"通用排障","scope_kind":"domain","scopes":["global"],"notes":"新建领域卡"}` +
						`]}`,
				}}},
			})
		case strings.Contains(sys, "Stage 2B"):
			writeBoardToolCallsSSE(w,
				testToolCallSpec{
					Name: "upsert_section",
					Args: map[string]any{"heading": "要点", "topic_key": "core/main", "body": "- 稳定记录"},
				},
				testToolCallSpec{Name: "finish"},
			)
		default:
			writeBoardToolCallsSSE(w, testToolCallSpec{Name: "finish"})
		}
	}))
	defer server.Close()
	client := newChatClient(server.URL, "", "test/chat")
	updated, writtenTopics, _, err := engine.runStage2MemorySummaryPass(context.Background(), client, now, false, nil)
	if err != nil || !updated || len(writtenTopics) != 2 {
		t.Fatalf("stage2 new-card pass = updated:%v written:%v err:%v", updated, writtenTopics, err)
	}
	for slug, wantKind := range map[string]string{"new-personal": "personal", "new-domain": "domain"} {
		raw, err := os.ReadFile(filepath.Join(memRoot, memoryTopicsDir, slug+".md"))
		if err != nil {
			t.Fatalf("read %s.md: %v", slug, err)
		}
		if !strings.Contains(string(raw), "scope_kind: "+wantKind) {
			t.Fatalf("%s.md missing scope_kind: %s:\n%s", slug, wantKind, raw)
		}
	}
}
