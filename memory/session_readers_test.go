package memory

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// These tests drive the four session readers on fixtures written into a
// temporary directory: no test reads the real ~/.codex, ~/.pi or ~/.gopi, and no
// test depends on which harnesses happen to be installed.

// writeSessionFile writes one fixture file under root and returns its path.
func writeSessionFile(t *testing.T, root, rel string, lines ...string) string {
	t.Helper()
	path := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	body := strings.Join(lines, "\n")
	if body != "" {
		body += "\n"
	}
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

// sessionEngine is an engine whose memory root and database are temporary.
func sessionEngine(t *testing.T) (*MemoryEngine, *Store, string) {
	t.Helper()
	engine, store, memRoot := testEngine(t)
	return engine, store, memRoot
}

func codexFixture(t *testing.T, root string) string {
	t.Helper()
	path := writeSessionFile(t, root, "codex/2026/11/27/rollout-2026-11-27T10-00-00-0199aabb-ccdd-eeff-0011-223344556677.jsonl",
		`{"timestamp":"2026-11-27T10:00:00Z","type":"session_meta","payload":{"session_id":"0199aabb-ccdd-eeff-0011-223344556677","id":"0199aabb-ccdd-eeff-0011-223344556677","cwd":"`+root+`/repo","timestamp":"2026-11-27T10:00:00Z"}}`,
		`{"timestamp":"2026-11-27T10:00:01Z","type":"turn_context","payload":{"cwd":"`+root+`/repo"}}`,
		`{"timestamp":"2026-11-27T10:00:02Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"# AGENTS.md instructions for /x\n\nhuge system text"}]}}`,
		`{"timestamp":"2026-11-27T10:00:03Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"# My request for Codex:\n把缓存改成在构造函数里初始化"}]}}`,
		`{"timestamp":"2026-11-27T10:00:04Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"先看一下 store.go"}]}}`,
		`{"timestamp":"2026-11-27T10:00:05Z","type":"response_item","payload":{"type":"function_call","name":"shell","arguments":"{\"command\":\"go test ./... /x/store.go\"}"}}`,
		`{"timestamp":"2026-11-27T10:00:06Z","type":"response_item","payload":{"type":"function_call_output","output":[{"type":"input_text","text":"--- FAIL: TestCache\npanic: assignment to entry in nil map\n`+strings.Repeat("trace line ", 400)+`"}]}}`,
		`{"timestamp":"2026-11-27T10:00:07Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"改成在 NewStore 里初始化 map"}]}}`,
	)
	ts := mustTime(t, "2026-11-27T10:00:07Z")
	if err := os.Chtimes(path, ts, ts); err != nil {
		t.Fatal(err)
	}
	return path
}

func antigravityFixture(t *testing.T, root, id string) string {
	t.Helper()
	return writeSessionFile(t, root, "antigravity/"+id+"/.system_generated/logs/transcript_full.jsonl",
		`{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","created_at":"2026-11-27T09:00:00Z","content":"<USER_REQUEST>\n<t3_code_instructions>\n## T3 Code interaction mode\nnoise that must go\n</t3_code_instructions>\n<workspace_folders>\n- Your working directory: `+root+`/repo\n- other (Git repository): `+root+`/repo/reference\n</workspace_folders>\n\n<user_request>\n请把 set 的超时改成 5 秒\n</user_request>\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\ncurrent time\n</ADDITIONAL_METADATA>\n<SYSTEM_MESSAGE>\ninternal only\n</SYSTEM_MESSAGE>"}`,
		`{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","created_at":"2026-11-27T09:00:05Z","content":"先读文件","tool_calls":[{"name":"read_file","args":{"Path":"`+root+`/repo/set.go"}}]}`,
		`{"step_index":2,"source":"MODEL","type":"GENERIC","created_at":"2026-11-27T09:00:09Z","content":"`+strings.Repeat("long tool body ", 300)+`"}`,
		`{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","created_at":"2026-11-27T09:00:12Z","content":"已把超时改为 5 秒"}`,
	)
}

func piFixture(t *testing.T, root string) string {
	t.Helper()
	return writeSessionFile(t, root, "pi/--repo--/2026-11-27T08-00-00-000Z_01a2aaaa-bbbb-cccc-dddd-eeeeffff0000.jsonl",
		`{"type":"session","version":3,"id":"01a2aaaa-bbbb-cccc-dddd-eeeeffff0000","timestamp":"2026-11-27T08:00:00Z","cwd":"`+root+`/repo"}`,
		`{"type":"model_change","id":"m1","timestamp":"2026-11-27T08:00:01Z","provider":"magpie","modelId":"group/ds-flash"}`,
		`{"type":"message","id":"u1","timestamp":"2026-11-27T08:00:02Z","message":{"role":"user","content":[{"type":"text","text":"跑一下测试"}]}}`,
		`{"type":"message","id":"a1","timestamp":"2026-11-27T08:00:03Z","message":{"role":"assistant","content":[{"type":"text","text":"我先跑测试"},{"type":"toolCall","id":"c1","name":"bash","arguments":{"command":"go test ./... /x/store.go"}}]}}`,
		`{"type":"message","id":"t1","timestamp":"2026-11-27T08:00:04Z","message":{"role":"toolResult","toolCallId":"c1","toolName":"bash","isError":true,"content":[{"type":"text","text":"exit status 1\n--- FAIL: TestCache"}]}}`,
		`{"type":"message","id":"a2","timestamp":"2026-11-27T08:00:05Z","message":{"role":"assistant","content":[{"type":"text","text":"修好了"}]}}`,
	)
}

func gopiFixture(t *testing.T, root string) string {
	t.Helper()
	return writeSessionFile(t, root, "gopi/agent-1/20261127-070000-ABCDEFGHIJKLMNOPQRSTUVWXYZ.jsonl",
		`{"id":"m1","type":"message","time":"2026-11-27T07:00:00Z","message":{"role":"user","content":[{"type":"text","text":"你好"}]}}`,
		`{"id":"m2","type":"message","time":"2026-11-27T07:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"先看看仓库"},{"type":"tool_call","id":"c1","name":"bash","arguments":{"command":"ls"}}]}}`,
		`{"id":"m3","type":"message","time":"2026-11-27T07:00:03Z","message":{"role":"tool","toolCallId":"c1","content":[{"type":"text","text":"command not found: rgx"}]}}`,
		`{"id":"m4","type":"message","time":"2026-11-27T07:00:04Z","message":{"role":"assistant","content":[{"type":"text","text":"改用 rg"}]}}`,
	)
}

func claudeFixture(t *testing.T, root string) string {
	t.Helper()
	return writeSessionFile(t, root, "claude/-Users-me-repo/session-01a2ff.jsonl",
		`{"type":"summary","sessionId":"01a2ff","summary":"x"}`,
		`{"type":"user","sessionId":"01a2ff","cwd":"`+root+`/repo","timestamp":"2026-11-27T06:00:00Z","message":{"role":"user","content":"把超时改成 5 秒"}}`,
		`{"type":"assistant","sessionId":"01a2ff","timestamp":"2026-11-27T06:00:05Z","message":{"role":"assistant","content":[{"type":"text","text":"先读文件"},{"type":"tool_use","id":"t1","name":"Read","input":{"file_path":"`+root+`/repo/set.go"}}]}}`,
		`{"type":"user","sessionId":"01a2ff","timestamp":"2026-11-27T06:00:06Z","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","is_error":true,"content":[{"type":"text","text":"Error: file does not exist"}]}]}}`,
		`{"type":"assistant","sessionId":"01a2ff","timestamp":"2026-11-27T06:00:08Z","message":{"role":"assistant","content":[{"type":"text","text":"改成读取 config.go"}]}}`,
	)
}

func fixtureRoots(root string) *SessionSourceRoots {
	return &SessionSourceRoots{
		Codex:               []string{filepath.Join(root, "codex")},
		Antigravity:         []string{filepath.Join(root, "antigravity")},
		AntigravityProvider: []string{filepath.Join(root, "t3provider")},
		Pi:                  []string{filepath.Join(root, "pi")},
		GoPi:                []string{filepath.Join(root, "gopi")},
		ClaudeCode:          []string{filepath.Join(root, "claude")},
	}
}

func TestSessionReadersParseAllFourHarnesses(t *testing.T) {
	engine, _, memRoot := sessionEngine(t)
	root := t.TempDir()
	codex := codexFixture(t, root)
	antigravity := antigravityFixture(t, root, "0e9801a6-dda9-4156-a133-e779d86fd6f4")
	pi := piFixture(t, root)
	gopi := gopiFixture(t, root)
	claude := claudeFixture(t, root)
	// A T3 provider brain directory: the reader must find it through the
	// provider root, which is how T3 Codex keeps T3 Gemini conversations.
	t3 := writeSessionFile(t, root, "t3provider/abc123hash/antigravity-acp/brain/11111111-2222-3333-4444-555555555555/.system_generated/logs/transcript_full.jsonl",
		`{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","created_at":"2026-11-27T05:00:00Z","content":"<USER_REQUEST>\n<user_request>\nT3 里的真实请求\n</user_request>\n</USER_REQUEST>"}`)

	for _, tc := range []struct {
		agent     string
		path      string
		wantScope string
		wantTurns int
		check     func(t *testing.T, transcript SessionTranscript)
	}{
		{agent: "codex", path: codex, wantTurns: 3, check: func(t *testing.T, transcript SessionTranscript) {
			if transcript.SessionID != "0199aabb-ccdd-eeff-0011-223344556677" {
				t.Fatalf("session id: %q", transcript.SessionID)
			}
			if !strings.HasSuffix(transcript.Cwd, "/repo") {
				t.Fatalf("cwd: %q", transcript.Cwd)
			}
			user := transcript.Turns[0]
			if user.Role != "user" || !strings.Contains(user.Text, "构造函数里初始化") ||
				strings.Contains(user.Text, "AGENTS.md") {
				t.Fatalf("codex user turn not cleaned: %+v", user)
			}
			var failed bool
			for _, turn := range transcript.Turns {
				if strings.Contains(turn.ErrorSnippet, "nil map") {
					failed = true
					if len(turn.ErrorSnippet) > sessionErrorLimit*4 {
						t.Fatalf("error snippet not trimmed: %d", len(turn.ErrorSnippet))
					}
					if strings.Contains(turn.ErrorSnippet, "trace line") {
						t.Fatalf("error snippet kept the whole output: %q", turn.ErrorSnippet)
					}
				}
			}
			if !failed {
				t.Fatalf("codex failure lost: %+v", transcript.Turns)
			}
			if transcript.Turns[1].ToolNames[0] != "shell" {
				t.Fatalf("codex tool name: %+v", transcript.Turns[1])
			}
			if transcript.Turns[2].Text == "" || !strings.Contains(transcript.Turns[2].Text, "NewStore") {
				t.Fatalf("codex final assistant turn: %+v", transcript.Turns[2])
			}
		}},
		{agent: "antigravity", path: antigravity, wantTurns: 3, check: func(t *testing.T, transcript SessionTranscript) {
			if transcript.SessionID != "0e9801a6-dda9-4156-a133-e779d86fd6f4" {
				t.Fatalf("brain id not used as session id: %q", transcript.SessionID)
			}
			user := transcript.Turns[0]
			if user.Text != "请把 set 的超时改成 5 秒" {
				t.Fatalf("antigravity user text not stripped: %q", user.Text)
			}
			for _, noisy := range []string{"t3_code_instructions", "ADDITIONAL_METADATA", "SYSTEM_MESSAGE", "workspace_folders", "internal only"} {
				if strings.Contains(user.Text, noisy) {
					t.Fatalf("noise %q survived: %q", noisy, user.Text)
				}
			}
			if transcript.Cwd != filepath.Join(root, "repo") {
				t.Fatalf("workspace folder not extracted: %q", transcript.Cwd)
			}
			if len(transcript.Turns[1].ToolNames) != 1 || transcript.Turns[1].ToolNames[0] != "read_file" {
				t.Fatalf("antigravity tool call: %+v", transcript.Turns[1])
			}
			if len(transcript.Turns[1].Files) == 0 || !strings.HasSuffix(transcript.Turns[1].Files[0], "/repo/set.go") {
				t.Fatalf("antigravity files: %+v", transcript.Turns[1])
			}
		}},
		{agent: "pi", path: pi, wantTurns: 3, check: func(t *testing.T, transcript SessionTranscript) {
			if transcript.SessionID != "01a2aaaa-bbbb-cccc-dddd-eeeeffff0000" {
				t.Fatalf("pi session id: %q", transcript.SessionID)
			}
			if !strings.HasPrefix(transcript.Cwd, root) {
				t.Fatalf("pi cwd: %q", transcript.Cwd)
			}
			if transcript.Turns[1].ToolNames[0] != "bash" {
				t.Fatalf("pi tool: %+v", transcript.Turns[1])
			}
			// The failure belongs to the turn that made the call, which is also
			// how recall sees the tool and its error together.
			if !strings.Contains(transcript.Turns[1].ErrorSnippet, "exit status 1") {
				t.Fatalf("pi error turn: %+v", transcript.Turns[1])
			}
		}},
		{agent: "gopi", path: gopi, wantTurns: 3, check: func(t *testing.T, transcript SessionTranscript) {
			if transcript.SessionID != "20261127-070000-ABCDEFGHIJKLMNOPQRSTUVWXYZ" {
				t.Fatalf("gopi session id: %q", transcript.SessionID)
			}
			if transcript.Turns[0].Text != "你好" {
				t.Fatalf("gopi user text: %+v", transcript.Turns[0])
			}
			if !strings.Contains(transcript.Turns[1].ErrorSnippet, "command not found") {
				t.Fatalf("gopi error: %+v", transcript.Turns[1])
			}
		}},
		{agent: "claude-code", path: claude, wantTurns: 3, check: func(t *testing.T, transcript SessionTranscript) {
			if transcript.SessionID != "01a2ff" {
				t.Fatalf("claude session id: %q", transcript.SessionID)
			}
			if transcript.Turns[0].Text != "把超时改成 5 秒" {
				t.Fatalf("claude user text: %+v", transcript.Turns[0])
			}
			if transcript.Turns[1].ToolNames[0] != "Read" {
				t.Fatalf("claude tool: %+v", transcript.Turns[1])
			}
			if !strings.Contains(transcript.Turns[1].ErrorSnippet, "does not exist") {
				t.Fatalf("claude tool error: %+v", transcript.Turns[1])
			}
		}},
		{agent: "antigravity", path: t3, wantTurns: 1, check: func(t *testing.T, transcript SessionTranscript) {
			if transcript.SessionID != "11111111-2222-3333-4444-555555555555" {
				t.Fatalf("t3 brain id: %q", transcript.SessionID)
			}
			if transcript.Turns[0].Text != "T3 里的真实请求" {
				t.Fatalf("t3 request not stripped: %q", transcript.Turns[0].Text)
			}
		}},
	} {
		t.Run(tc.agent+"/"+filepath.Base(filepath.Dir(tc.path)), func(t *testing.T) {
			transcript, err := readSession(tc.agent, tc.path, 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(transcript.Turns) != tc.wantTurns {
				t.Fatalf("turns: got %d %+v", len(transcript.Turns), transcript.Turns)
			}
			if transcript.FileSize != fileSizeOf(t, tc.path) {
				t.Fatalf("file size: %d", transcript.FileSize)
			}
			if transcript.PrefixFingerprint == "" || transcript.LastTurnAt.IsZero() {
				t.Fatalf("missing fingerprint or last turn: %+v", transcript)
			}
			tc.check(t, transcript)
		})
	}
	// The provider brain directory is discovered by enumeration too.
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{QuietPeriod: 0, Roots: fixtureRoots(root)})
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 6 {
		t.Fatalf("scan did not reach every fixture: %+v", report.Sessions)
	}
	if report.Events == 0 {
		t.Fatal("no session events")
	}
	if _, err := os.Stat(filepath.Join(memRoot, memoryDailyDir)); err != nil {
		t.Fatalf("memory layout: %v", err)
	}
}

func fileSizeOf(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

// TestSessionScanDoubleKeyWatermark covers the four decisions the watermark
// makes: quiet skip, unchanged skip, rewrite re-read and failure retry.
func TestSessionScanDoubleKeyWatermark(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	root := t.TempDir()
	path := codexFixture(t, root)
	roots := fixtureRoots(root)
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T10:05:00Z") }

	// 1. The session is still active: nothing is read and no watermark is ok.
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		QuietPeriod: 30 * time.Minute, Roots: roots})
	if err != nil {
		t.Fatal(err)
	}
	if report.SkippedActive != 1 || report.Scanned != 0 || report.Events != 0 {
		t.Fatalf("active session read: %+v", report)
	}
	if row, ok, _ := loadWatermark(store, sessionScanJob, "codex/0199aabb-ccdd-eeff-0011-223344556677"); ok && row.Status == sessionStatusOK {
		t.Fatalf("active session marked ok: %+v", row)
	}

	// 2. Past the quiet period the session is read once.
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T10:31:00Z") }
	report, err = engine.ScanSessions(context.Background(), SessionScanOptions{
		QuietPeriod: 30 * time.Minute, Roots: roots})
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 1 || report.Events != 1 {
		t.Fatalf("first read: %+v", report)
	}
	key := "codex/0199aabb-ccdd-eeff-0011-223344556677"
	first, ok, err := loadWatermark(store, sessionScanJob, key)
	if err != nil || !ok {
		t.Fatalf("watermark: %v %+v", err, first)
	}
	if first.Status != sessionStatusOK || first.CursorOffset != fileSizeOf(t, path) || first.PrefixFingerprint == "" {
		t.Fatalf("watermark after read: %+v", first)
	}

	// 3. Nothing changed: the same file is skipped without an event.
	report, err = engine.ScanSessions(context.Background(), SessionScanOptions{
		QuietPeriod: 30 * time.Minute, Roots: roots})
	if err != nil {
		t.Fatal(err)
	}
	if report.SkippedUnchanged != 1 || report.Events != 0 {
		t.Fatalf("unchanged file read again: %+v", report)
	}

	// 4. Appending after the quiet period reads only the tail, and the event id
	//    of the first span does not change.
	appendSessionLine(t, path, `{"timestamp":"2026-11-27T11:40:00Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"再补一条：超时改为 10 秒"}]}}`)
	appendTS := mustTime(t, "2026-11-27T11:40:00Z")
	if err := os.Chtimes(path, appendTS, appendTS); err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T12:10:00Z") }
	report, err = engine.ScanSessions(context.Background(), SessionScanOptions{
		QuietPeriod: 30 * time.Minute, Roots: roots})
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 1 || report.Events != 1 {
		t.Fatalf("tail read: %+v", report)
	}
	second, _, _ := loadWatermark(store, sessionScanJob, key)
	if second.CursorOffset <= first.CursorOffset {
		t.Fatalf("cursor did not advance: %d -> %d", first.CursorOffset, second.CursorOffset)
	}
	var tailBodies int
	rows, err := store.db.Query(`SELECT body FROM events WHERE source = 'session:codex'`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var body string
		if err := rows.Scan(&body); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(body, "超时改为 10 秒") {
			tailBodies++
			if strings.Contains(body, "构造函数里初始化") {
				t.Fatalf("tail read re-sent the whole file: %q", body)
			}
		}
	}
	rows.Close()
	if tailBodies != 1 {
		t.Fatalf("tail event count: %d", tailBodies)
	}

	// 5. A rewrite changes the prefix fingerprint: the file is read from zero and
	//    the replaced content is ingested rather than assumed unchanged.
	rewriteSession(t, path, strings.ReplaceAll(readFileString(t, path), "构造函数里初始化", "在 NewStore 里初始化"))
	engine.now = func() time.Time { return mustTime(t, "2026-11-27T13:00:00Z") }
	report, err = engine.ScanSessions(context.Background(), SessionScanOptions{
		QuietPeriod: 0, Roots: roots})
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 1 {
		t.Fatalf("rewrite not re-read: %+v", report)
	}
	var found bool
	rows, _ = store.db.Query(`SELECT body FROM events WHERE source = 'session:codex'`)
	for rows.Next() {
		var body string
		_ = rows.Scan(&body)
		if strings.Contains(body, "在 NewStore 里初始化") {
			found = true
		}
	}
	rows.Close()
	if !found {
		t.Fatal("rewritten content not ingested")
	}
	third, _, _ := loadWatermark(store, sessionScanJob, key)
	if third.PrefixFingerprint == first.PrefixFingerprint {
		t.Fatal("fingerprint did not change with the rewrite")
	}
}

// TestSessionScanFailureIsRetryable covers the failure half of the double key:
// a broken line is stored as retryable_error with an incremented counter, never
// as ok, and the file is read again once it is whole.
func TestSessionScanFailureIsRetryable(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	root := t.TempDir()
	path := filepath.Join(root, "pi", "broken.jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	// A complete line that is not JSON is corruption; a torn tail line would
	// simply be left for the next scan.
	broken := `{"type":"session","version":3,"id":"broken","timestamp":"2026-11-01T00:00:00Z","cwd":"/tmp"}` + "\n" +
		"this line is not json\n"
	if err := os.WriteFile(path, []byte(broken), 0600); err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return mustTime(t, "2026-11-01T01:00:00Z") }
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		QuietPeriod: 0, Roots: fixtureRoots(root)})
	if err != nil {
		t.Fatal(err)
	}
	if report.Retryable != 1 {
		t.Fatalf("broken line not reported: %+v", report.Sessions)
	}
	row, ok, err := loadWatermark(store, sessionScanJob, "pi/broken")
	if err != nil || !ok {
		t.Fatalf("watermark: %v", err)
	}
	if row.Status != sessionStatusRetry || row.RetryCount != 1 || row.LastError == "" {
		t.Fatalf("failure not recorded as retryable: %+v", row)
	}
	var events int
	store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE source = 'session:pi'`).Scan(&events)
	if events != 0 {
		t.Fatalf("failed parse still wrote %d events", events)
	}

	// Every later scan retries: the status is never ok, so the file cannot be
	// hidden by a single bad read.
	for range 2 {
		if _, err := engine.ScanSessions(context.Background(), SessionScanOptions{
			QuietPeriod: 0, Roots: fixtureRoots(root)}); err != nil {
			t.Fatal(err)
		}
	}
	row, _, _ = loadWatermark(store, sessionScanJob, "pi/broken")
	if row.Status != sessionStatusRetry || row.RetryCount != 3 {
		t.Fatalf("retry did not grow: %+v", row)
	}

	// The file is fixed: the next scan reads it and only then says ok.
	whole := `{"type":"session","version":3,"id":"broken","timestamp":"2026-11-01T00:00:00Z","cwd":"/tmp"}` + "\n" +
		`{"type":"message","id":"u1","timestamp":"2026-11-01T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"修好了"}]}}` + "\n"
	if err := os.WriteFile(path, []byte(whole), 0600); err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return mustTime(t, "2026-11-01T02:00:00Z") }
	report, err = engine.ScanSessions(context.Background(), SessionScanOptions{
		QuietPeriod: 0, Roots: fixtureRoots(root)})
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 1 {
		t.Fatalf("retry did not read the fixed file: %+v", report.Sessions)
	}
	row, _, _ = loadWatermark(store, sessionScanJob, "pi/broken")
	if row.Status != sessionStatusOK {
		t.Fatalf("fixed file not ok: %+v", row)
	}
	store.db.QueryRow(`SELECT COUNT(*) FROM events WHERE source = 'session:pi'`).Scan(&events)
	if events == 0 {
		t.Fatal("fixed file produced no event")
	}

	// Past the retry limit the scan stops trying and says so, without writing ok
	// over the failure.
	for range sessionMaxRetry + 2 {
		if err := os.WriteFile(path, []byte(broken), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := engine.ScanSessions(context.Background(), SessionScanOptions{
			QuietPeriod: 0, Roots: fixtureRoots(root)}); err != nil {
			t.Fatal(err)
		}
	}
	row, _, _ = loadWatermark(store, sessionScanJob, "pi/broken")
	if row.Status == sessionStatusOK {
		t.Fatalf("a failing file was marked ok: %+v", row)
	}
	if row.RetryCount < sessionMaxRetry {
		t.Fatalf("retry count did not grow: %+v", row)
	}
	report, err = engine.ScanSessions(context.Background(), SessionScanOptions{
		QuietPeriod: 0, Roots: fixtureRoots(root)})
	if err != nil {
		t.Fatal(err)
	}
	if report.GaveUp != 1 {
		t.Fatalf("retry limit not reported: %+v", report.Sessions)
	}
}

// TestSessionScanTornTailWaits keeps a half-written last line for the next
// scan: reading it as corruption would make every live session a failure.
func TestSessionScanTornTailWaits(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	root := t.TempDir()
	path := filepath.Join(root, "pi", "torn.jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	head := `{"type":"session","version":3,"id":"torn","timestamp":"2026-11-01T00:00:00Z","cwd":"/tmp"}` + "\n"
	if err := os.WriteFile(path, []byte(head+`{"type":"message","id":"u1","timestamp"`), 0600); err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return mustTime(t, "2026-11-01T01:00:00Z") }
	report, err := engine.ScanSessions(context.Background(), SessionScanOptions{
		QuietPeriod: 0, Roots: fixtureRoots(root)})
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 1 || report.Retryable != 0 {
		t.Fatalf("torn tail treated as failure: %+v", report.Sessions)
	}
	row, _, _ := loadWatermark(store, sessionScanJob, "pi/torn")
	if row.CursorOffset != int64(len(head)) {
		t.Fatalf("cursor consumed the torn line: %+v", row)
	}
	// Finishing the line makes it readable without re-reading the whole file.
	if err := os.WriteFile(path, []byte(head+`{"type":"message","id":"u1","timestamp":"2026-11-01T00:00:01Z","message":{"role":"user","content":"完成的行"}}`+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	report, err = engine.ScanSessions(context.Background(), SessionScanOptions{
		QuietPeriod: 0, Roots: fixtureRoots(root)})
	if err != nil || report.Events != 1 {
		t.Fatalf("completed line not read: %+v %v", report.Sessions, err)
	}
}

func appendSessionLine(t *testing.T, path, line string) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString(line + "\n"); err != nil {
		file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func rewriteSession(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

func readFileString(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// TestSessionScopeMatchesExplicitMemory checks that a session and an explicit
// entry from one checkout share a scope: the补漏 only helps if it lands beside
// what the harness wrote by hand.
func TestSessionScopeMatchesExplicitMemory(t *testing.T) {
	engine, _, _ := sessionEngine(t)
	root := t.TempDir()
	repo := filepath.Join(root, "repo")
	writeGitRepo(t, repo, "git@github.com:owner/repo.git")
	path := writeSessionFile(t, root, "claude/x/s.jsonl",
		`{"type":"user","sessionId":"s","cwd":"`+repo+`","timestamp":"2026-11-27T00:00:00Z","message":{"role":"user","content":"一条真实需求"}}`)
	transcript, err := readSession("claude-code", path, 0)
	if err != nil {
		t.Fatal(err)
	}
	added, err := engine.AddMemory(context.Background(), MemoryAddInput{Text: "一条显式记忆", Cwd: repo})
	if err != nil {
		t.Fatal(err)
	}
	if transcript.Scope == "" || transcript.Scope != added.Scope {
		t.Fatalf("session scope %q != memory scope %q", transcript.Scope, added.Scope)
	}
}

// TestConsolidateClientUsesPreferences keeps the consolidator on the same
// endpoint the rest of the app uses, with the documented default model.
func TestConsolidateClientUsesPreferences(t *testing.T) {
	engine, _, _ := sessionEngine(t)
	if client := engine.consolidateClient(); client.Model != defaultAgentModel ||
		client.BaseURL != strings.TrimRight(defaultAPIBaseURL, "/") {
		t.Fatalf("default client: %+v", client)
	}
	engine.UpdateConfig(Config{APIBaseURL: "http://10.0.0.5:9000/v1", APIKey: "k", AgentModel: "fixture/chat"})
	client := engine.consolidateClient()
	if client.BaseURL != "http://10.0.0.5:9000/v1" || client.APIKey != "k" || client.Model != "fixture/chat" {
		t.Fatalf("preference client: %+v", client)
	}
}

// TestSessionReadToolsAreReadOnly covers the two tools the consolidator gives
// the model: they read the daily archive and refuse a path out of it.
func TestSessionReadToolsAreReadOnly(t *testing.T) {
	engine, _, memRoot := sessionEngine(t)
	if _, err := engine.AddMemory(context.Background(), MemoryAddInput{Text: "测试失败是因为没初始化 map", Scope: memoryGlobalScope, Cwd: memRoot}); err != nil {
		t.Fatal(err)
	}
	grep, read := engine.consolidateTools()[0], engine.consolidateTools()[1]
	out, err := grep.Run(context.Background(), `{"query":"初始化"}`)
	if err != nil || !strings.Contains(out, "初始化") {
		t.Fatalf("grep_daily: %q %v", out, err)
	}
	if _, err := grep.Run(context.Background(), `{"query":""}`); err == nil {
		t.Fatal("grep_daily accepted an empty query")
	}
	day := engine.now().Format("2006-01-02") + ".md"
	out, err = read.Run(context.Background(), `{"file":"`+day+`"}`)
	if err != nil || !strings.Contains(out, "初始化") {
		t.Fatalf("read_daily: %q %v", out, err)
	}
	for _, bad := range []string{`{"file":"../../etc/passwd"}`, `{"file":"notaday.md"}`, `{"file":".system.md"}`} {
		if _, err := read.Run(context.Background(), bad); err == nil {
			t.Fatalf("read_daily accepted %s", bad)
		}
	}
}

// TestSessionSourceRootsDefaults keeps the default layout pointed at the four
// harnesses, derived from the home directory rather than hard-coded.
func TestSessionSourceRootsDefaults(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	roots, err := DefaultSessionSourceRoots()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		filepath.Join(home, ".codex", "sessions"),
		filepath.Join(home, ".pi", "agent", "sessions"),
		filepath.Join(home, ".gopi", "sessions"),
		filepath.Join(home, ".claude", "projects"),
	} {
		if !containsPath(roots.Codex, want) && !containsPath(roots.Pi, want) &&
			!containsPath(roots.GoPi, want) && !containsPath(roots.ClaudeCode, want) {
			t.Fatalf("missing source root %s in %+v", want, roots)
		}
	}
	if !containsPath(roots.Antigravity, filepath.Join(home, ".gemini", "antigravity-cli", "brain")) {
		t.Fatalf("missing agy brain: %+v", roots.Antigravity)
	}
	if len(roots.AntigravityProvider) == 0 {
		t.Fatal("missing T3 provider root")
	}
}

func containsPath(paths []string, want string) bool {
	for _, path := range paths {
		if path == want {
			return true
		}
	}
	return false
}

// TestAntigravityMetadataSuppliesScope covers the sessions whose transcript
// never repeats the working directory: the metadata cache beside the brain
// directory is the only place their scope can come from.
func TestAntigravityMetadataSuppliesScope(t *testing.T) {
	engine, store, _ := sessionEngine(t)
	root := t.TempDir()
	repo := writeGitRepo(t, filepath.Join(t.TempDir(), "repo"), "git@github.com:owner/meta.git")
	id := "abc12345-0000-1111-2222-333333333333"
	writeSessionFile(t, root, "agy/cache/conversation_metadata.json",
		`{"conversations":{`+
			quote(id)+`:{"summary":{"ID":`+quote(id)+`,"WorkspaceURIs":["file://`+repo+`"]}}}}`)
	writeSessionFile(t, root, "agy/brain/"+id+"/.system_generated/logs/transcript_full.jsonl",
		`{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","created_at":"2026-11-27T04:00:00Z","content":"<USER_REQUEST>\n<user_request>\n只有请求，没有 cwd\n</user_request>\n</USER_REQUEST>"}`)
	roots := &SessionSourceRoots{Antigravity: []string{filepath.Join(root, "agy", "brain")}}
	sources, err := roots.sessionSources()
	if err != nil || len(sources) != 1 {
		t.Fatalf("sources: %+v %v", sources, err)
	}
	transcript, err := readSessionWithMeta(sources[0].Agent, sources[0].Path, sources[0].Meta, 0)
	if err != nil {
		t.Fatal(err)
	}
	if transcript.Cwd != repo {
		t.Fatalf("metadata cwd not used: %q (want %q)", transcript.Cwd, repo)
	}
	if transcript.Scope != "project:github.com/owner/meta" {
		t.Fatalf("metadata scope: %q", transcript.Scope)
	}
	// A missing metadata file leaves the session readable, just unscoped.
	transcript, err = readSession(sources[0].Agent, sources[0].Path, 0)
	if err != nil {
		t.Fatalf("missing metadata broke the read: %v", err)
	}
	if transcript.Cwd != "" || transcript.Scope != "" {
		t.Fatalf("unexpected cwd without metadata: %q %q", transcript.Cwd, transcript.Scope)
	}
	if len(transcript.Turns) != 1 || transcript.Turns[0].Text != "只有请求，没有 cwd" {
		t.Fatalf("turns: %+v", transcript.Turns)
	}
	if _, err := engine.ScanSessions(context.Background(), SessionScanOptions{QuietPeriod: 0, Roots: roots}); err != nil {
		t.Fatal(err)
	}
	var scope string
	if err := store.db.QueryRow(`SELECT scope FROM events WHERE source = 'session:antigravity'`).Scan(&scope); err != nil {
		t.Fatal(err)
	}
	if scope != "project:github.com/owner/meta" {
		t.Fatalf("event scope: %q", scope)
	}
}

func quote(value string) string {
	data, _ := json.Marshal(value)
	return string(data)
}
