package memory

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestIngestTurnDirectWriteIdempotentEndedAndStage1Debounce(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	now := mustTime(t, "2026-12-08T12:00:00Z")
	engine.now = func() time.Time { return now }
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "git@github.com:example/demo.git")
	wantScope, err := engine.resolveMemoryScope(repo, "")
	if err != nil {
		t.Fatal(err)
	}

	input := IngestTurnInput{
		Agent:         "pi-roam",
		SessionID:     "sess-main",
		TurnKey:       "turn-1",
		TurnSeq:       3,
		Cwd:           repo,
		UserText:      `<sender kind="person" name="Akane"/>修复限流竞态`,
		AssistantText: "已修复并补充单测",
		ToolNames:     []string{"read_file", "bash"},
		ToolLines:     []string{"bash: go test ./... ok"},
		TS:            "2026-12-08T11:59:30Z",
	}
	res, err := engine.IngestTurn(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if res.Written != 1 || res.Duplicate || res.Skipped {
		t.Fatalf("first ingest: %+v", res)
	}
	if !strings.HasPrefix(res.EventID, "turn_") || len(res.EventID) != len("turn_")+24 {
		t.Fatalf("event id shape: %q", res.EventID)
	}
	if res.Scope != wantScope.Scope {
		t.Fatalf("scope = %q, want %q", res.Scope, wantScope.Scope)
	}

	var source, kind, scope, sessionID, ts, payloadRef, body string
	var turnSeq int
	err = store.db.QueryRow(`SELECT source, kind, scope, session_id, turn_seq, ts, payload_ref, body
		FROM events WHERE id = ?`, res.EventID).
		Scan(&source, &kind, &scope, &sessionID, &turnSeq, &ts, &payloadRef, &body)
	if err != nil {
		t.Fatal(err)
	}
	if source != "session:pi-roam" || kind != "turn" || sessionID != "sess-main" || turnSeq != 3 {
		t.Fatalf("event fields: source=%q kind=%q sid=%q seq=%d", source, kind, sessionID, turnSeq)
	}
	if scope != wantScope.Scope {
		t.Fatalf("row scope = %q, want %q", scope, wantScope.Scope)
	}
	if ts != "2026-12-08T11:59:30Z" {
		t.Fatalf("row ts = %q", ts)
	}
	if payloadRef != "turn:pi-roam/sess-main#turn-1" {
		t.Fatalf("payload_ref = %q", payloadRef)
	}
	for _, want := range []string{
		"[session pi-roam/sess-main]",
		"turn 3 user: 修复限流竞态",
		"turn 4 assistant [tools: read_file, bash | bash: go test ./... ok]: 已修复并补充单测",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("body missing %q:\n%s", want, body)
		}
	}
	if strings.Contains(body, "sender") {
		t.Fatalf("sender envelope leaked:\n%s", body)
	}

	// Same turnKey is strictly idempotent even if prose drifts.
	duplicateInput := input
	duplicateInput.UserText = `<sender kind="person" name="Akane"/>修复限流竞态（重试）`
	dup, err := engine.IngestTurn(context.Background(), duplicateInput)
	if err != nil {
		t.Fatal(err)
	}
	if dup.Written != 0 || !dup.Duplicate || dup.EventID != res.EventID || dup.Scope != res.Scope {
		t.Fatalf("duplicate ingest: %+v", dup)
	}
	var count int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = 'sess-main'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("idempotent insert wrote %d rows", count)
	}

	// Empty TurnKey derives a deterministic content hash id.
	autoIn := IngestTurnInput{
		Agent: "pi", SessionID: "sess-auto", Cwd: repo,
		UserText: "自动去重", AssistantText: "完成", TS: "2026-12-08T11:59:00Z",
	}
	auto1, err := engine.IngestTurn(context.Background(), autoIn)
	if err != nil {
		t.Fatal(err)
	}
	auto2, err := engine.IngestTurn(context.Background(), autoIn)
	if err != nil {
		t.Fatal(err)
	}
	if auto1.Written != 1 || !auto2.Duplicate || auto1.EventID != auto2.EventID {
		t.Fatalf("auto turnKey idempotency: first=%+v second=%+v", auto1, auto2)
	}
	changed := autoIn
	changed.AssistantText = "完成（不同内容）"
	auto3, err := engine.IngestTurn(context.Background(), changed)
	if err != nil {
		t.Fatal(err)
	}
	if auto3.Written != 1 || auto3.EventID == auto1.EventID {
		t.Fatalf("changed content should produce a new id: %+v", auto3)
	}

	// SessionEnded writes kind=turn_final.
	finalRes, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "codex", SessionID: "sess-final", TurnKey: "end",
		Cwd: repo, UserText: "结束前问题", AssistantText: "最终答复",
		TS: "2026-12-08T11:59:00Z", SessionEnded: true,
	})
	if err != nil || finalRes.Written != 1 {
		t.Fatalf("final ingest: %+v err=%v", finalRes, err)
	}
	var finalKind string
	if err := store.db.QueryRow(`SELECT kind FROM events WHERE id = ?`, finalRes.EventID).Scan(&finalKind); err != nil {
		t.Fatal(err)
	}
	if finalKind != "turn_final" {
		t.Fatalf("final kind = %q", finalKind)
	}

	// Wave 2 Stage 1 idle debounce: an active normal turn is held for 10m,
	// while turn_final (or quiet elapsed) releases immediately.
	activeRes, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "codex", SessionID: "sess-active", TurnKey: "active-1",
		Cwd: repo, UserText: "进行中问题", AssistantText: "进行中回答",
		TS: "2026-12-08T11:58:00Z",
	})
	if err != nil || activeRes.Written != 1 {
		t.Fatalf("active ingest: %+v err=%v", activeRes, err)
	}
	batches, err := engine.pendingStage1Sessions(context.Background(), now, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if batchBySessionID(batches, "sess-active") != nil {
		t.Fatalf("active normal turn was not debounced: %+v", batches)
	}
	if batch := batchBySessionID(batches, "sess-final"); batch == nil || !batch.SessionEnded {
		t.Fatalf("turn_final was not released immediately: %+v", batches)
	}
	afterQuiet, err := engine.pendingStage1Sessions(context.Background(), now.Add(10*time.Minute), 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if batchBySessionID(afterQuiet, "sess-active") == nil {
		t.Fatalf("quiet 10m did not release active session: %+v", afterQuiet)
	}

	// The dispatch route is wired to the same method.
	raw := fmt.Sprintf(`{"agent":"pi","sessionId":"dispatch-sess","turnKey":"d1","cwd":%q,"userText":"路由写入"}`, repo)
	value, err := engine.memoryDispatch(context.Background(), "/memory/ingest-turn", []byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	dispatchRes, ok := value.(IngestTurnResult)
	if !ok || dispatchRes.Written != 1 {
		t.Fatalf("dispatch result: %#v", value)
	}
}

func batchBySessionID(batches []stage1SessionBatch, sessionID string) *stage1SessionBatch {
	for i := range batches {
		if batches[i].SessionID == sessionID {
			return &batches[i]
		}
	}
	return nil
}

func TestIngestTurnDirectSanitizesPayloadAndAppliesGates(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "git@github.com:example/san.git")
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")

	base64Payload := strings.Repeat("iVBORw0KGgoAAAANSUhEUg", 12)
	repeatedLogs := strings.Join([]string{
		"2026-01-01T10:00:01Z ERROR connection refused",
		"2026-01-01T10:00:02Z ERROR connection refused",
		"2026-01-01T10:00:03Z ERROR connection refused",
		"2026-01-01T10:00:04Z ERROR connection refused",
		"2026-01-01T10:00:05Z ERROR connection refused",
	}, "\n")
	res, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "pi-roam", SessionID: "san-1", TurnKey: "k1", Cwd: repo,
		UserText:      `<sender kind="person" name="Akane"/><t3_code_instructions>noise that must go</t3_code_instructions>真实请求`,
		AssistantText: "data:image/png;base64," + base64Payload + " tail",
		ToolNames:     []string{"bash"},
		ToolLines:     []string{"data:image/png;base64," + base64Payload},
		ErrorSnippet:  repeatedLogs,
		TS:            "2026-12-08T12:00:00Z",
	})
	if err != nil || res.Written != 1 {
		t.Fatalf("sanitize ingest: %+v err=%v", res, err)
	}
	var body string
	if err := store.db.QueryRow(`SELECT body FROM events WHERE id = ?`, res.EventID).Scan(&body); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"user: 真实请求", "[omitted base64 blob,", "[... repeated 4 more times]", "ERROR "} {
		if !strings.Contains(body, want) {
			t.Fatalf("sanitized body missing %q:\n%s", want, body)
		}
	}
	for _, banned := range []string{"noise that must go", "sender", "t3_code_instructions", "iVBORw0KGgo", "10:00:04Z ERROR"} {
		if strings.Contains(body, banned) {
			t.Fatalf("sanitized body leaked %q:\n%s", banned, body)
		}
	}

	gateRepo := writeGitRepo(t, filepath.Join(t.TempDir(), "gate-repo"), "git@github.com:example/gate.git")
	base := IngestTurnInput{
		Agent: "pi", SessionID: "gate-sess", TurnKey: "gate-1",
		Cwd: gateRepo, UserText: "正常请求",
	}
	checkSkipped := func(t *testing.T, in IngestTurnInput, wantReason string) {
		t.Helper()
		got, err := engine.IngestTurn(context.Background(), in)
		if err != nil {
			t.Fatalf("ingest error: %v", err)
		}
		if !got.Skipped || got.Written != 0 || got.Reason != wantReason {
			t.Fatalf("gate result = %+v, want skipped reason %q", got, wantReason)
		}
	}

	t.Run("subagent flag", func(t *testing.T) {
		in := base
		in.TurnKey = "g-sub"
		in.SessionID = "gate-sub"
		in.IsSubagent = true
		checkSkipped(t, in, "subagent")
	})
	t.Run("non-main agent type", func(t *testing.T) {
		in := base
		in.TurnKey = "g-type"
		in.SessionID = "gate-type"
		in.AgentType = "Explorer"
		checkSkipped(t, in, "subagent")
	})
	t.Run("always transient cache cwd", func(t *testing.T) {
		in := base
		in.TurnKey = "g-cache"
		in.SessionID = "gate-cache"
		in.Cwd = "/home/u/.t3/caches/abc"
		checkSkipped(t, in, "transient_cwd")
	})
	t.Run("temp cwd blocked without opt-in", func(t *testing.T) {
		t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "")
		in := base
		in.TurnKey = "g-tmp"
		in.SessionID = "gate-tmp"
		in.Cwd = "/tmp/gate-project"
		checkSkipped(t, in, "transient_cwd")
	})
	t.Run("sticky route skipped", func(t *testing.T) {
		if _, err := store.db.Exec(`INSERT INTO route_state
			(session_id, scope, injected_json, last_prompt_hash, degraded_noticed, skipped, updated_at)
			VALUES ('gate-sticky', 'global', '[]', '', 0, 1, '2026-12-08T12:00:00Z')`); err != nil {
			t.Fatal(err)
		}
		in := base
		in.SessionID = "gate-sticky"
		in.TurnKey = "g-sticky"
		checkSkipped(t, in, "sticky_skipped")
	})
	t.Run("delegated subagent prompt", func(t *testing.T) {
		in := base
		in.TurnKey = "g-sys"
		in.SessionID = "gate-sys"
		in.UserText = `[T3 Code: the agent in T3 thread "x" sent this message, not the user.] work`
		checkSkipped(t, in, "delegated")
		skipped, err := engine.routeStateSkipped(context.Background(), "gate-sys")
		if err != nil || !skipped {
			t.Fatalf("delegated turn did not persist sticky route_state.skipped: skipped=%v err=%v", skipped, err)
		}
	})
	t.Run("title callback prompt", func(t *testing.T) {
		in := base
		in.TurnKey = "g-title"
		in.SessionID = "gate-title"
		in.UserText = "Generate a title for this conversation: 排查路由"
		checkSkipped(t, in, "system_origin")
	})
	t.Run("empty body", func(t *testing.T) {
		in := base
		in.TurnKey = "g-empty"
		in.SessionID = "gate-empty"
		in.UserText = "   "
		checkSkipped(t, in, "empty")
	})

	if _, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "pi", UserText: "没有会话", TranscriptPath: "",
	}); err == nil {
		t.Fatal("missing sessionId should error")
	}
	if _, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "nope", SessionID: "bad-agent", UserText: "hi",
	}); err == nil {
		t.Fatal("unknown agent should error")
	}

	if _, err := store.db.Exec(`INSERT INTO route_state
		(session_id, scope, injected_json, last_prompt_hash, degraded_noticed, skipped, updated_at)
		VALUES ('scope-from-route', 'project:gitlab.com/team/demo', '[]', '', 0, 0, '2026-12-08T12:00:00Z')`); err != nil {
		t.Fatal(err)
	}
	routeScoped, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "pi-roam", SessionID: "scope-from-route", TurnKey: "scope-1",
		UserText: "沿用路由 scope",
	})
	if err != nil || routeScoped.Written != 1 {
		t.Fatalf("route scope ingest: %+v err=%v", routeScoped, err)
	}
	if routeScoped.Scope != "project:gitlab.com/team/demo" {
		t.Fatalf("route_state scope fallback = %q", routeScoped.Scope)
	}
	globalRes, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "pi-roam", SessionID: "global-fallback", TurnKey: "global-1",
		UserText: "无 cwd 无路由 scope",
	})
	if err != nil || globalRes.Scope != memoryGlobalScope {
		t.Fatalf("global fallback: %+v err=%v", globalRes, err)
	}
	explicit, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "codex", SessionID: "explicit-scope", TurnKey: "explicit-1",
		Cwd: gateRepo, Scope: "project:custom/explicit", UserText: "显式 scope",
	})
	if err != nil || explicit.Scope != "project:custom/explicit" {
		t.Fatalf("explicit scope priority: %+v err=%v", explicit, err)
	}
}

func appendTranscriptLines(t *testing.T, path string, lines ...string) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := file.WriteString(strings.Join(lines, "\n") + "\n")
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		t.Fatal(err)
	}
}

func TestIngestTurnTranscriptTailCodexAndAntigravity(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	now := mustTime(t, "2026-12-08T12:10:00Z")
	engine.now = func() time.Time { return now }
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "git@github.com:example/tail.git")
	wantScope, err := engine.resolveMemoryScope(repo, "")
	if err != nil {
		t.Fatal(err)
	}

	// Codex single-file incremental tail.
	root := t.TempDir()
	codexPath := writeSessionFile(t, root, "codex/rollout-2026-12-08T12-00-00-codex-tail.jsonl",
		fmt.Sprintf(`{"timestamp":"2026-12-08T12:00:00Z","type":"session_meta","payload":{"session_id":"codex-tail","id":"codex-tail","cwd":%q}}`, repo),
		`{"timestamp":"2026-12-08T12:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"# My request for Codex:\n第一轮问题"}]}}`,
		`{"timestamp":"2026-12-08T12:00:02Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"第一轮回答"}]}}`,
	)
	codexIn := IngestTurnInput{Agent: "codex", Cwd: repo, TranscriptPath: codexPath}
	res, err := engine.IngestTurn(context.Background(), codexIn)
	if err != nil || res.Written != 1 {
		t.Fatalf("codex first tail: %+v err=%v", res, err)
	}
	if res.Scope != wantScope.Scope {
		t.Fatalf("codex tail scope = %q, want %q", res.Scope, wantScope.Scope)
	}
	countEvents := func(source, sessionID string) (int, string) {
		t.Helper()
		var count int
		if err := store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE source = ? AND session_id = ?`,
			source, sessionID).Scan(&count); err != nil {
			t.Fatal(err)
		}
		rows, err := store.db.Query(`SELECT body FROM events WHERE source = ? AND session_id = ? ORDER BY rowid`,
			source, sessionID)
		if err != nil {
			t.Fatal(err)
		}
		var bodies []string
		for rows.Next() {
			var body string
			if err := rows.Scan(&body); err != nil {
				t.Fatal(err)
			}
			bodies = append(bodies, body)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			t.Fatal(err)
		}
		return count, strings.Join(bodies, "\n")
	}
	count, bodies := countEvents("session:codex", "codex-tail")
	if count != 1 || !strings.Contains(bodies, "第一轮问题") || !strings.Contains(bodies, "第一轮回答") {
		t.Fatalf("codex first event: count=%d bodies=%q", count, bodies)
	}

	appendTranscriptLines(t, codexPath,
		`{"timestamp":"2026-12-08T12:00:03Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"# My request for Codex:\n第二轮问题"}]}}`,
		`{"timestamp":"2026-12-08T12:00:04Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"第二轮回答"}]}}`,
	)
	res, err = engine.IngestTurn(context.Background(), codexIn)
	if err != nil || res.Written != 1 {
		t.Fatalf("codex second tail: %+v err=%v", res, err)
	}
	count, bodies = countEvents("session:codex", "codex-tail")
	if count != 2 || !strings.Contains(bodies, "第二轮问题") || !strings.Contains(bodies, "第二轮回答") {
		t.Fatalf("codex second event: count=%d bodies=%q", count, bodies)
	}
	res, err = engine.IngestTurn(context.Background(), codexIn)
	if err != nil || res.Written != 0 {
		t.Fatalf("codex unchanged tail should write 0: %+v err=%v", res, err)
	}

	// Antigravity single-file incremental tail.
	agyID := "00000000-1111-2222-3333-444444444444"
	agyContent := "<USER_REQUEST>\n<workspace_folders>\n- Your working directory: " + repo +
		"\n</workspace_folders>\n<user_request>\n第一轮 AGY 请求\n</user_request>\n</USER_REQUEST>"
	agyPath := writeSessionFile(t, root, "antigravity/"+agyID+"/.system_generated/logs/transcript_full.jsonl",
		fmt.Sprintf(`{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","created_at":"2026-12-08T12:00:00Z","content":%q}`, agyContent),
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","created_at":"2026-12-08T12:00:01Z","content":"第一轮 AGY 回答"}`,
	)
	agyIn := IngestTurnInput{Agent: "antigravity", Cwd: repo, TranscriptPath: agyPath}
	res, err = engine.IngestTurn(context.Background(), agyIn)
	if err != nil || res.Written != 1 || res.Scope != wantScope.Scope {
		t.Fatalf("agy first tail: %+v err=%v", res, err)
	}
	count, bodies = countEvents("session:antigravity", agyID)
	if count != 1 || !strings.Contains(bodies, "第一轮 AGY 请求") || !strings.Contains(bodies, "第一轮 AGY 回答") {
		t.Fatalf("agy first event: count=%d bodies=%q", count, bodies)
	}
	appendTranscriptLines(t, agyPath,
		fmt.Sprintf(`{"step_index":2,"source":"USER_EXPLICIT","type":"USER_INPUT","created_at":"2026-12-08T12:00:02Z","content":%q}`,
			"<USER_REQUEST>\n<user_request>\n第二轮 AGY 请求\n</user_request>\n</USER_REQUEST>"),
		`{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","created_at":"2026-12-08T12:00:03Z","content":"第二轮 AGY 回答"}`,
	)
	res, err = engine.IngestTurn(context.Background(), agyIn)
	if err != nil || res.Written != 1 {
		t.Fatalf("agy second tail: %+v err=%v", res, err)
	}
	count, bodies = countEvents("session:antigravity", agyID)
	if count != 2 || !strings.Contains(bodies, "第二轮 AGY 请求") || !strings.Contains(bodies, "第二轮 AGY 回答") {
		t.Fatalf("agy second event: count=%d bodies=%q", count, bodies)
	}
	// Real Codex Stop hooks send both transcript_path and last_assistant_message;
	// real Antigravity Stop hooks send both transcriptPath (compact transcript.jsonl)
	// and lastUserInput. Transcript tail must win in both cases and align AGY
	// compact transcript.jsonl with sibling transcript_full.jsonl so watermarks
	// match ScanSessions without double ingestion.
	appendTranscriptLines(t, codexPath,
		`{"timestamp":"2026-12-08T12:00:05Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"# My request for Codex:\n第三轮问题"}]}}`,
		`{"timestamp":"2026-12-08T12:00:06Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"第三轮回答"}]}}`,
	)
	res, err = engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent:          "codex",
		SessionID:      "codex-tail",
		Cwd:            repo,
		AssistantText:  "第三轮回答",
		TranscriptPath: codexPath,
	})
	if err != nil || res.Written != 1 {
		t.Fatalf("codex tail with assistantText: %+v err=%v", res, err)
	}
	count, bodies = countEvents("session:codex", "codex-tail")
	if count != 3 || !strings.Contains(bodies, "第三轮问题") {
		t.Fatalf("codex tail should use transcript (preserving user turn): count=%d bodies=%q", count, bodies)
	}
	// Repeating the same Stop call must be a no-op via watermark.
	res, err = engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent:          "codex",
		SessionID:      "codex-tail",
		Cwd:            repo,
		AssistantText:  "第三轮回答",
		TranscriptPath: codexPath,
	})
	if err != nil || res.Written != 0 {
		t.Fatalf("codex repeated tail with assistantText should write 0: %+v err=%v", res, err)
	}

	// Antigravity compact transcript.jsonl canonicalizes to sibling transcript_full.jsonl.
	agyCompactPath := writeSessionFile(t, root, "antigravity/"+agyID+"/.system_generated/logs/transcript.jsonl",
		`{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","created_at":"2026-12-08T12:00:00Z","content":"compact copy"}`,
	)
	appendTranscriptLines(t, agyPath,
		fmt.Sprintf(`{"step_index":4,"source":"USER_EXPLICIT","type":"USER_INPUT","created_at":"2026-12-08T12:00:04Z","content":%q}`,
			"<USER_REQUEST>\n<user_request>\n第三轮 AGY 请求\n</user_request>\n</USER_REQUEST>"),
		`{"step_index":5,"source":"MODEL","type":"PLANNER_RESPONSE","created_at":"2026-12-08T12:00:05Z","content":"第三轮 AGY 回答"}`,
	)
	res, err = engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent:          "antigravity",
		SessionID:      agyID,
		Cwd:            repo,
		UserText:       "第三轮 AGY 请求",
		TranscriptPath: agyCompactPath,
	})
	if err != nil || res.Written != 1 {
		t.Fatalf("agy compact path with userText should tail sibling transcript_full.jsonl: %+v err=%v", res, err)
	}
	count, bodies = countEvents("session:antigravity", agyID)
	if count != 3 || !strings.Contains(bodies, "第三轮 AGY 回答") {
		t.Fatalf("agy canonicalized tail: count=%d bodies=%q", count, bodies)
	}
	// Re-tailing transcript_full.jsonl directly must see the same watermark (zero ping-pong).
	res, err = engine.IngestTurn(context.Background(), agyIn)
	if err != nil || res.Written != 0 {
		t.Fatalf("agy full path after compact tail should write 0: %+v err=%v", res, err)
	}
}

func TestIngestTurnTranscriptTailRejectsUnsafeInputsAndSkipsDelegated(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "git@github.com:example/safe.git")
	root := t.TempDir()

	realPath := writeSessionFile(t, root, "real.jsonl", `{"type":"session_meta","payload":{"session_id":"real","cwd":"`+repo+`"}}`)
	linkPath := filepath.Join(root, "link.jsonl")
	if err := os.Symlink(realPath, linkPath); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "codex", Cwd: repo, TranscriptPath: linkPath,
	}); err == nil {
		t.Fatal("symlink transcriptPath should be rejected")
	}

	txtPath := writeSessionFile(t, root, "notes.txt", "plain text")
	if _, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "codex", Cwd: repo, TranscriptPath: txtPath,
	}); err == nil {
		t.Fatal("non-jsonl transcriptPath should be rejected")
	}

	dirPath := filepath.Join(root, "dir.jsonl")
	if err := os.Mkdir(dirPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "codex", Cwd: repo, TranscriptPath: dirPath,
	}); err == nil {
		t.Fatal("directory transcriptPath should be rejected")
	}

	if _, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "pi", Cwd: repo, TranscriptPath: realPath,
	}); err == nil {
		t.Fatal("pi transcriptPath should be rejected (only codex/antigravity allowed)")
	}

	delegatedPath := writeSessionFile(t, root, "codex/rollout-2026-12-08T12-00-00-delegated.jsonl",
		fmt.Sprintf(`{"timestamp":"2026-12-08T12:00:00Z","type":"session_meta","payload":{"session_id":"delegated-tail","id":"delegated-tail","cwd":%q}}`, repo),
		`{"timestamp":"2026-12-08T12:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"[T3 Code: the agent in T3 thread \"x\" sent this message, not the user.] work"}]}}`,
		`{"timestamp":"2026-12-08T12:00:02Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}}`,
	)
	res, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "codex", Cwd: repo, TranscriptPath: delegatedPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Skipped || res.Reason != "delegated" || res.Written != 0 {
		t.Fatalf("delegated transcript result: %+v", res)
	}
	var delegatedCount int
	if err := store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = 'delegated-tail'`).Scan(&delegatedCount); err != nil {
		t.Fatal(err)
	}
	if delegatedCount != 0 {
		t.Fatalf("delegated transcript wrote %d events", delegatedCount)
	}

	// Cache cwd is filtered even when temp directories are explicitly allowed.
	cachePath := writeSessionFile(t, root, "codex/rollout-2026-12-08T12-00-00-cache.jsonl",
		`{"timestamp":"2026-12-08T12:00:00Z","type":"session_meta","payload":{"session_id":"cache-tail","id":"cache-tail","cwd":"/home/u/.t3/caches/run"}}`,
		`{"timestamp":"2026-12-08T12:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"cache workspace"}]}}`,
		`{"timestamp":"2026-12-08T12:00:02Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}}`,
	)
	res, err = engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "codex", Cwd: repo, TranscriptPath: cachePath,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Skipped || res.Reason != "transient" || res.Written != 0 {
		t.Fatalf("cache cwd transcript result: %+v", res)
	}
}

func TestHookStopIngestsAcrossHostsAndTurnEndAliases(t *testing.T) {
	fixture := newHookFixture(t)
	t.Setenv("DURA_MEMORY_DISABLE", "")
	t.Setenv("DURA_MEM_WORKER", "")
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	ws := fixture.workspace

	cases := []struct {
		host      string
		event     string
		sessionID string
		source    string
		payload   string
	}{
		{
			host: "codex", event: "stop", sessionID: "hook-codex", source: "session:codex",
			payload: fmt.Sprintf(`{"session_id":"hook-codex","cwd":%q,"turn_key":"t1","turn_seq":2,"user_text":"codex 问题","assistant_text":"codex 回答","tool_names":["shell"],"ts":"2026-12-08T12:00:00Z"}`, ws),
		},
		{
			host: "agy", event: "stop", sessionID: "hook-agy", source: "session:antigravity",
			payload: fmt.Sprintf(`{"conversationId":"hook-agy","workspacePaths":[%q],"turn_key":"t1","user_text":"agy 问题","assistant_text":"agy 回答","fullyIdle":true,"terminationReason":"done","ts":"2026-12-08T12:00:00Z"}`, ws),
		},
		{
			host: "pi", event: "turn-end", sessionID: "hook-pi", source: "session:pi",
			payload: fmt.Sprintf(`{"session_id":"hook-pi","cwd":%q,"turnKey":"t1","userText":"pi 问题","assistantText":"pi 回答","ts":"2026-12-08T12:00:00Z"}`, ws),
		},
		{
			host: "pi-roam", event: "stop", sessionID: "hook-pi-roam", source: "session:pi-roam",
			payload: fmt.Sprintf(`{"session_id":"hook-pi-roam","cwd":%q,"turn_key":"t1","user_text":"pi-roam 问题","assistant_text":"pi-roam 回答","ts":"2026-12-08T12:00:00Z"}`, ws),
		},
		{
			host: "pi_roam", event: "turn-end", sessionID: "hook-pi-roam-alias", source: "session:pi-roam",
			payload: fmt.Sprintf(`{"session_id":"hook-pi-roam-alias","cwd":%q,"turn_key":"t1","user_text":"alias 问题","assistant_text":"alias 回答"}`, ws),
		},
		{
			host: "dura", event: "turn-end", sessionID: "hook-dura", source: "session:dura",
			payload: fmt.Sprintf(`{"session_id":"hook-dura","cwd":%q,"turn_key":"t1","user_text":"dura 问题","assistant_text":"dura 回答","session_ended":true}`, ws),
		},
	}
	for _, tc := range cases {
		t.Run(tc.host+"/"+tc.event, func(t *testing.T) {
			out, stderr := runHook(t, []string{tc.host, tc.event}, tc.payload)
			if out != "{}" {
				t.Fatalf("stdout = %q, want {}", out)
			}
			if stderr != "" {
				t.Fatalf("stderr = %q", stderr)
			}
			var count int
			if err := fixture.store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE session_id = ? AND source = ?`,
				tc.sessionID, tc.source).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 1 {
				t.Fatalf("%s/%s wrote %d events, want 1", tc.host, tc.event, count)
			}
		})
	}

	// Stop without a user prompt must still ingest when assistant text exists.
	out, stderr := runHook(t, []string{"codex", "stop"},
		fmt.Sprintf(`{"session_id":"hook-no-user","cwd":%q,"turn_key":"t1","assistant_text":"只有 assistant 回复"}`, ws))
	if out != "{}" || stderr != "" {
		t.Fatalf("no-user stop: out=%q stderr=%q", out, stderr)
	}
	var body string
	if err := fixture.store.db.QueryRow(`SELECT body FROM events WHERE session_id = 'hook-no-user'`).Scan(&body); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(body, "只有 assistant 回复") {
		t.Fatalf("no-user stop body = %q", body)
	}
}

func TestHookStopAntigravityGatesReturnEmptyWithoutIO(t *testing.T) {
	root := t.TempDir()
	blocker := filepath.Join(root, "blocker")
	if err := os.WriteFile(blocker, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(dataDirEnv, filepath.Join(blocker, "data"))
	t.Setenv(duraMemoryEnv, filepath.Join(root, "memory"))
	t.Setenv("DURA_MEMORY_DISABLE", "")
	t.Setenv("DURA_MEM_WORKER", "")
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")

	cases := []struct {
		name  string
		args  []string
		stdin string
	}{
		{
			name: "fullyIdle false", args: []string{"agy", "stop"},
			stdin: `{"conversationId":"c","workspacePaths":["/repo"],"fullyIdle":false,"user_text":"x","assistant_text":"y"}`,
		},
		{
			name: "continuationActive true", args: []string{"agy", "stop"},
			stdin: `{"conversationId":"c","workspacePaths":["/repo"],"fullyIdle":true,"continuationActive":true,"user_text":"x","assistant_text":"y"}`,
		},
		{
			name: "termination error", args: []string{"agy", "stop"},
			stdin: `{"conversationId":"c","workspacePaths":["/repo"],"terminationReason":"Error","user_text":"x","assistant_text":"y"}`,
		},
		{
			name: "termination cancelled", args: []string{"agy", "turn-end"},
			stdin: `{"conversationId":"c","workspacePaths":["/repo"],"terminationReason":"cancelled","user_text":"x"}`,
		},
		{
			name: "termination canceled", args: []string{"agy", "turn_end"},
			stdin: `{"conversationId":"c","workspacePaths":["/repo"],"terminationReason":"canceled","user_text":"x"}`,
		},
		{
			name: "termination USER_CANCELED", args: []string{"agy", "stop"},
			stdin: `{"conversationId":"c","workspacePaths":["/repo"],"terminationReason":"USER_CANCELED","lastUserInput":"x"}`,
		},
		{
			name: "termination TERMINAL_CUSTOM_HOOK", args: []string{"agy", "stop"},
			stdin: `{"conversationId":"c","workspacePaths":["/repo"],"terminationReason":"TERMINAL_CUSTOM_HOOK","lastUserInput":"x"}`,
		},
		{
			name: "termination aborted", args: []string{"agy", "agent-end"},
			stdin: `{"conversationId":"c","workspacePaths":["/repo"],"terminationReason":"ABORTED","user_text":"x"}`,
		},
		{
			name: "subagent flag", args: []string{"codex", "stop"},
			stdin: `{"session_id":"s","cwd":"/repo","is_subagent":true,"user_text":"x"}`,
		},
		{
			name: "subagent camel flag", args: []string{"pi", "run-end"},
			stdin: `{"session_id":"s","cwd":"/repo","isSubagent":true,"userText":"x"}`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, stderr := runHook(t, tc.args, tc.stdin)
			if out != "{}" || stderr != "" {
				t.Fatalf("gate should return {} before I/O: out=%q stderr=%q", out, stderr)
			}
		})
	}
}

func TestHookStopFailsOpenWhenMemoryUnavailable(t *testing.T) {
	root := t.TempDir()
	blocker := filepath.Join(root, "blocker")
	if err := os.WriteFile(blocker, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(dataDirEnv, filepath.Join(blocker, "data"))
	t.Setenv(duraMemoryEnv, filepath.Join(root, "memory"))
	t.Setenv("DURA_MEMORY_DISABLE", "")
	t.Setenv("DURA_MEM_WORKER", "")
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")

	out, stderr := runHook(t, []string{"codex", "stop"},
		`{"session_id":"offline","cwd":"/repo","user_text":"hi","assistant_text":"ok"}`)
	if out != "{}" {
		t.Fatalf("stdout = %q, want {} on failure", out)
	}
	if stderr == "" {
		t.Fatal("expected failure diagnostic on stderr")
	}
}

func TestMemorySQLiteRemainsFiveTableWhitelist(t *testing.T) {
	fixture := newHookFixture(t)
	t.Setenv("DURA_MEMORY_DISABLE", "")
	t.Setenv("DURA_MEM_WORKER", "")
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	if _, err := fixture.engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent: "pi-roam", SessionID: "table-check", TurnKey: "t1",
		Cwd: fixture.workspace, UserText: "检查表白名单", AssistantText: "完成",
	}); err != nil {
		t.Fatal(err)
	}
	out, stderr := runHook(t, []string{"codex", "stop"},
		fmt.Sprintf(`{"session_id":"table-hook","cwd":%q,"turn_key":"t1","user_text":"hook 表检查","assistant_text":"ok"}`, fixture.workspace))
	if out != "{}" || stderr != "" {
		t.Fatalf("hook stop: out=%q stderr=%q", out, stderr)
	}
	rows, err := fixture.store.db.Query(`SELECT name FROM sqlite_master
		WHERE type = 'table' AND name NOT GLOB 'sqlite_*' ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		t.Fatal(err)
	}
	const want = "events,file_ownership,route_events,route_state,watermarks"
	if got := strings.Join(names, ","); got != want {
		t.Fatalf("sqlite tables = %q, want %q", got, want)
	}
	// The schema guard's own rejection query must still see zero out-of-list tables.
	var extra int
	if err := fixture.store.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'
		AND name NOT IN ('events', 'watermarks', 'file_ownership', 'route_state', 'route_events')
		AND name NOT GLOB 'sqlite_*'`).Scan(&extra); err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(err)
		}
	}
	if extra != 0 {
		t.Fatalf("unexpected extra sqlite tables: %d", extra)
	}
}

func TestIngestTurnPreservesToolLinesOnlyTurn(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	now := mustTime(t, "2026-12-08T12:00:00Z")
	engine.now = func() time.Time { return now }
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "git@github.com:example/demo.git")

	res, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent:     "pi-roam",
		SessionID: "sess-tool-lines-only",
		TurnKey:   "tl-1",
		TurnSeq:   2,
		Cwd:       repo,
		ToolLines: []string{"bash: go test ./... FAIL exit 1"},
		TS:        "2026-12-08T11:59:30Z",
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Written != 1 || res.Skipped || res.Duplicate {
		t.Fatalf("tool-lines-only turn should persist, got %+v", res)
	}
	var body string
	if err := store.db.QueryRow(`SELECT body FROM events WHERE id = ?`, res.EventID).Scan(&body); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(body, "[tools: bash: go test ./... FAIL exit 1]:") {
		t.Fatalf("persisted body missing tool line summary:\n%s", body)
	}

	// Whitespace-only ToolLines still collapse to empty and are skipped.
	emptyRes, err := engine.IngestTurn(context.Background(), IngestTurnInput{
		Agent:     "pi-roam",
		SessionID: "sess-tool-lines-only",
		TurnKey:   "tl-empty",
		Cwd:       repo,
		ToolLines: []string{"   ", "\t"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !emptyRes.Skipped || emptyRes.Reason != ingestReasonEmpty || emptyRes.Written != 0 {
		t.Fatalf("whitespace-only ToolLines should skip as empty, got %+v", emptyRes)
	}
}
