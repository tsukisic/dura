package memory

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The hook command is a protocol adapter, so these tests check the wire
// contract each host documents: the stdin shape it sends, the stdout shape it
// accepts, and the promise that nothing ever fails the host.

// hookFixture is an isolated memory root plus the engine behind it.
type hookFixture struct {
	engine *MemoryEngine
	store  *Store
	// workspace is a plain directory, so its scope is project:dir:<abs path>.
	workspace string
	scope     string
}

func newHookFixture(t *testing.T) hookFixture {
	t.Helper()
	engine, store, _ := testEngine(t)
	workspace := t.TempDir()
	scope, err := engine.resolveMemoryScope(workspace, "")
	if err != nil {
		t.Fatal(err)
	}
	return hookFixture{engine: engine, store: store, workspace: workspace, scope: scope.Scope}
}

// runHook feeds one stdin payload through the adapter and returns stdout and
// stderr. It goes through openMemoryAccess exactly as a real hook process
// does, so the test also covers the offline path.
func runHook(t *testing.T, args []string, stdin string) (string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	if err := runHookCommand(context.Background(), args, strings.NewReader(stdin), &stdout, &stderr); err != nil {
		t.Fatalf("hook returned an error: %v", err)
	}
	return strings.TrimSpace(stdout.String()), stderr.String()
}

func hookJSON(t *testing.T, out string) map[string]any {
	t.Helper()
	var value map[string]any
	if err := json.Unmarshal([]byte(out), &value); err != nil {
		t.Fatalf("stdout is not one JSON object: %q (%v)", out, err)
	}
	return value
}

// additionalContext reads hookSpecificOutput.additionalContext.
func additionalContext(t *testing.T, out string) string {
	t.Helper()
	output, ok := hookJSON(t, out)["hookSpecificOutput"].(map[string]any)
	if !ok {
		t.Fatalf("no hookSpecificOutput: %q", out)
	}
	text, _ := output["additionalContext"].(string)
	return text
}

// injectSteps reads injectSteps[0].systemMessage.systemMessage.
func injectSteps(t *testing.T, out string) string {
	t.Helper()
	steps, ok := hookJSON(t, out)["injectSteps"].([]any)
	if !ok || len(steps) != 1 {
		t.Fatalf("no single injectSteps entry: %q", out)
	}
	step, _ := steps[0].(map[string]any)
	message, _ := step["systemMessage"].(map[string]any)
	text, _ := message["systemMessage"].(string)
	return text
}

func TestHookSessionStartUsesEachHostSchema(t *testing.T) {
	fixture := newHookFixture(t)
	seedMemory(t, fixture.store, "m_head", []seedRevision{
		{id: "h1", scope: fixture.scope, title: "构建顺序", status: "active",
			content: "先清了 build cache 再跑 go build ./...", from: "2026-11-27T01:00:00Z"},
	}, nil)

	// Claude Code sends cwd + session_id and reads additionalContext.
	out, stderr := runHook(t, []string{"claude", "session-start"},
		`{"session_id":"s-1","cwd":"`+fixture.workspace+`","hook_event_name":"SessionStart","source":"startup"}`)
	if stderr != "" {
		t.Fatalf("claude stderr: %q", stderr)
	}
	output, ok := hookJSON(t, out)["hookSpecificOutput"].(map[string]any)
	if !ok || output["hookEventName"] != "SessionStart" {
		t.Fatalf("claude session-start: %q", out)
	}
	if text, _ := output["additionalContext"].(string); !strings.Contains(text, "清了 build cache") ||
		!strings.Contains(text, "<dura-memory>") || !strings.Contains(text, "</dura-memory>") {
		t.Fatalf("claude context: %q", text)
	}

	// Codex sends the same shape and gets the same shape back.
	out, _ = runHook(t, []string{"codex", "session-start"}, `{"session_id":"s-2","cwd":"`+fixture.workspace+`"}`)
	if text := additionalContext(t, out); !strings.Contains(text, "清了 build cache") {
		t.Fatalf("codex context: %q", text)
	}

	// Antigravity sends workspacePaths and wants injectSteps.
	out, _ = runHook(t, []string{"agy", "session-start"},
		`{"conversationId":"c-1","workspacePaths":["`+fixture.workspace+`"]}`)
	if text := injectSteps(t, out); !strings.Contains(text, "清了 build cache") {
		t.Fatalf("agy context: %q", text)
	}
}

func TestHookSessionStartStaysQuietWithoutMemory(t *testing.T) {
	newHookFixture(t)
	for _, host := range []string{"claude", "codex", "agy"} {
		out, stderr := runHook(t, []string{host, "session-start"}, `{"session_id":"empty","cwd":"/tmp"}`)
		if out != "{}" {
			t.Fatalf("%s injected without memory: %q (stderr %q)", host, out, stderr)
		}
	}
}

func TestHookToolEventsCountAndInjectAtTheWindow(t *testing.T) {
	fixture := newHookFixture(t)
	seedMemory(t, fixture.store, "m_window", []seedRevision{
		{id: "w1", scope: fixture.scope, title: "构建失败", status: "superseded",
			content: "直接跑 go build ./...", from: "2026-11-27T01:00:00Z"},
		{id: "w2", parent: "w1", scope: fixture.scope, title: "构建失败", status: "active",
			content: "先清了 build cache 再跑 go build ./...", from: "2026-11-27T02:00:00Z"},
	}, []MemoryAnchor{{ID: "a_build", RevisionID: "w1", Scope: fixture.scope, Type: "error_symptom",
		Signature: "store.go nil map panic after go build", Files: []string{"store.go"}, Weight: 1.3}})

	// The Claude Code payload: tool_input carries the shell command.
	input := `{"session_id":"win-1","cwd":"` + fixture.workspace + `","hook_event_name":"PreToolUse",
		"tool_name":"Bash","tool_input":{"command":"go build ./...","description":"build"}}`
	for i := 1; i < 50; i++ {
		out, stderr := runHook(t, []string{"claude", "pre-tool"}, input)
		if i == memoryHookDefaultNudgeWindow {
			nudgeOut, ok := hookJSON(t, out)["hookSpecificOutput"].(map[string]any)
			if !ok || nudgeOut["hookEventName"] != "PreToolUse" {
				t.Fatalf("call %d expected nudge output: %q (stderr %q)", i, out, stderr)
			}
			if text, _ := nudgeOut["additionalContext"].(string); !strings.Contains(text, "memory_recall") {
				t.Fatalf("call %d nudge context: %q", i, text)
			}
			continue
		}
		if out != "{}" {
			t.Fatalf("call %d injected early: %q (stderr %q)", i, out, stderr)
		}
	}
	out, stderr := runHook(t, []string{"claude", "pre-tool", "--window", "50"}, input)
	if stderr != "" {
		t.Fatalf("call 50 stderr: %q", stderr)
	}
	output, ok := hookJSON(t, out)["hookSpecificOutput"].(map[string]any)
	if !ok {
		t.Fatalf("call 50 did not inject: %q", out)
	}
	if output["hookEventName"] != "PreToolUse" {
		t.Fatalf("call 50 event name: %v", output["hookEventName"])
	}
	if text, _ := output["additionalContext"].(string); !strings.Contains(text, "清了 build cache") {
		t.Fatalf("call 50 context: %q", text)
	}

	// A Codex PostToolUse failure path injects at once, but the same memory is
	// not injected twice in one session.
	out, _ = runHook(t, []string{"codex", "post-tool"}, `{"session_id":"win-1","cwd":"`+fixture.workspace+`",
		"hook_event_name":"PostToolUse","tool_name":"Bash","tool_input":{"command":"go build ./..."},
		"tool_response":{"exit_code":1,"stderr":"panic: assignment to entry in nil map (store.go)"}}`)
	if out != "{}" {
		t.Fatalf("cooled memory re-injected: %q", out)
	}
}

func TestHookPostToolFailureInjectsOnFirstError(t *testing.T) {
	fixture := newHookFixture(t)
	seedMemory(t, fixture.store, "m_fail", []seedRevision{
		{id: "f1", scope: fixture.scope, title: "迁移", status: "active",
			content: "迁移前先锁表，否则 deadlock", from: "2026-11-27T01:00:00Z"},
	}, []MemoryAnchor{{ID: "a_migrate", RevisionID: "f1", Scope: fixture.scope, Type: "failed_hypothesis",
		Signature: "migration deadlock without table lock on migrate.go", Files: []string{"migrate.go"}, Weight: 1.4}})

	out, stderr := runHook(t, []string{"claude", "post-tool-failure"}, `{"session_id":"fail-1","cwd":"`+fixture.workspace+`",
		"hook_event_name":"PostToolUseFailure","tool_name":"Bash",
		"tool_input":{"command":"go run ./cmd/migrate","file_path":"db/migrate.go"},
		"error":"migration deadlock: table lock missing"}`)
	if stderr != "" {
		t.Fatalf("stderr: %q", stderr)
	}
	output, ok := hookJSON(t, out)["hookSpecificOutput"].(map[string]any)
	if !ok || output["hookEventName"] != "PostToolUseFailure" {
		t.Fatalf("post-tool-failure: %q", out)
	}
	if text, _ := output["additionalContext"].(string); !strings.Contains(text, "先锁表") {
		t.Fatalf("context: %q", text)
	}
}

func TestHookAntigravityPreInvocationInjectsThroughSteps(t *testing.T) {
	fixture := newHookFixture(t)
	seedMemory(t, fixture.store, "m_agy", []seedRevision{
		{id: "g1", scope: fixture.scope, title: "迁移", status: "active",
			content: "迁移前先锁表，否则会 deadlock", from: "2026-11-27T01:00:00Z"},
	}, []MemoryAnchor{{ID: "a_migrate", RevisionID: "g1", Scope: fixture.scope, Type: "failed_hypothesis",
		Signature: "migration deadlock without table lock on migrate.go", Files: []string{"migrate.go"}, Weight: 1.4}})

	// The transcript tail is the only view of recent steps a PreInvocation
	// hook has: write one with a step type, a path and an error line.
	transcript := filepath.Join(fixture.workspace, "transcript.jsonl")
	body := strings.Repeat(`{"step":"CORTEX_STEP_TYPE_VIEW_FILE","path":"/tmp/x.go"}`+"\n", 400) +
		`{"step":"CORTEX_STEP_TYPE_RUN_COMMAND","path":"/tmp/db/migrate.go","output":"migration deadlock: table lock missing"}` + "\n"
	if err := os.WriteFile(transcript, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	payload := `{"conversationId":"agy-1","workspacePaths":["` + fixture.workspace + `"],
		"invocationNum":3,"lastUserInput":"修掉迁移死锁","transcriptPath":"` + transcript + `"}`
	out, stderr := runHook(t, []string{"agy", "pre-invocation"}, payload)
	if stderr != "" {
		t.Fatalf("pre-invocation stderr: %q", stderr)
	}
	if text := injectSteps(t, out); !strings.Contains(text, "先锁表") {
		t.Fatalf("pre-invocation context: %q", text)
	}

	// An Antigravity tool event has nowhere to inject, so it stays silent even
	// when the same evidence would have matched.
	out, _ = runHook(t, []string{"agy", "pre-tool"}, `{"conversationId":"agy-1","workspacePaths":["`+fixture.workspace+`"],
		"toolCall":{"name":"run_command","args":{"CommandLine":"go build ./..."}}}`)
	if out != "{}" {
		t.Fatalf("agy pre-tool injected: %q", out)
	}
}

func TestHookAlwaysAnswersJSONAndExitsZero(t *testing.T) {
	newHookFixture(t)
	cases := []struct {
		name  string
		args  []string
		stdin string
	}{
		{"unknown host", []string{"pi", "session-start"}, `{}`},
		{"unknown event", []string{"claude", "on-think"}, `{}`},
		{"one argument", []string{"claude"}, `{}`},
		{"empty stdin", []string{"claude", "session-start"}, ""},
		{"not json", []string{"claude", "session-start"}, "hello"},
		{"bad window", []string{"claude", "pre-tool", "--window", "x"}, `{}`},
		{"missing value", []string{"claude", "pre-tool", "--window"}, `{}`},
		{"unknown flag", []string{"claude", "pre-tool", "--nope"}, `{}`},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			out, _ := runHook(t, testCase.args, testCase.stdin)
			if out != "{}" {
				t.Fatalf("stdout = %q, want {}", out)
			}
		})
	}
}

func TestHookHelpPrintsUsageAndStaysQuiet(t *testing.T) {
	var stdout bytes.Buffer
	if err := runHookCommand(context.Background(), []string{"-h"}, strings.NewReader(""), &stdout, new(bytes.Buffer)); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "dura hook <claude|codex|agy|dura>") {
		t.Fatalf("usage: %q", stdout.String())
	}
}

func TestHookPreToolExtractsFilesAndCommand(t *testing.T) {
	feature := hookJSONFeature(json.RawMessage(`{
		"file_path": "/Users/boobyyang/.t3/projects/control-2/store.go",
		"command": "go test ./...",
		"old_string": "a very long block of source that must not become the summary",
		"nested": {"other": "internal/api/handler.go"}}`))
	if len(feature.files) != 2 {
		t.Fatalf("files = %v", feature.files)
	}
	if !strings.Contains(feature.summary, "go test ./...") {
		t.Fatalf("summary = %q", feature.summary)
	}
	if strings.Contains(feature.summary, "very long block") {
		t.Fatalf("summary kept file content: %q", feature.summary)
	}
	if !hookLooksLikePath("a/b/c.go") || hookLooksLikePath("go test ./...") ||
		hookLooksLikePath("handler") || hookLooksLikePath("path/to/dir") {
		t.Fatal("path heuristic is wrong")
	}
}

func TestHookResponseErrorReadsExitStatusAndWording(t *testing.T) {
	cases := []struct{ raw, want string }{
		{`{"exit_code":1,"stderr":"panic: nil map"}`, "工具以退出码 1 结束"},
		{`{"stderr":"error: cannot find symbol"}`, "error: cannot find symbol"},
		{`{"stdout":"all good","exit_code":0}`, ""},
		{`{"is_error":true,"content":"tool blew up"}`, "工具以退出码 1 结束"},
	}
	for _, testCase := range cases {
		got := hookResponseError(json.RawMessage(testCase.raw))
		if testCase.want == "" {
			if got != "" {
				t.Fatalf("%s produced %q", testCase.raw, got)
			}
			continue
		}
		if !strings.Contains(got, testCase.want) {
			t.Fatalf("%s produced %q, want %q", testCase.raw, got, testCase.want)
		}
	}
}

func TestHookReadsOnlyTheTranscriptTail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "transcript.jsonl")
	// 16 KiB of noise in front means a whole-file read would be slower and the
	// noise would dominate the extracted features.
	body := strings.Repeat(`{"step":"NOISE_NOISE_NOISE"}`+"\n", 700) +
		`{"step":"CORTEX_STEP_TYPE_VIEW_FILE","path":"/tmp/pkg/store.go"}` + "\n" +
		`{"output":"error: undefined: buildCache"}` + "\n"
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	tail := readTranscriptTail(path, new(bytes.Buffer))
	if !strings.Contains(tail.errorText, "buildCache") {
		t.Fatalf("error text = %q", tail.errorText)
	}
	if len(tail.files) == 0 || !strings.Contains(tail.files[0], "store.go") {
		t.Fatalf("files = %v", tail.files)
	}
	if !strings.Contains(tail.summary, "view_file") {
		t.Fatalf("summary = %q", tail.summary)
	}
	// A missing transcript is not an error: the hook still answers.
	if empty := readTranscriptTail(filepath.Join(dir, "missing.jsonl"), new(bytes.Buffer)); empty.summary != "" {
		t.Fatalf("missing transcript produced %q", empty.summary)
	}
}

func TestHookTranscriptTailIgnoresUserSystemAndSuccessToolNoise(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "transcript.jsonl")
	noise := strings.Join([]string{
		`{"step_index":0,"type":"USER_INPUT","status":"DONE","content":"<USER_REQUEST>\n<t3_code_instructions>\nAgain only after an error or timeout in T3 Code.\n</t3_code_instructions>\n</USER_REQUEST>"}`,
		`{"step_index":1,"type":"SYSTEM_MESSAGE","status":"DONE","content":"<dura-memory>\n历史失败轨迹：panic: nil map\n</dura-memory>"}`,
		`{"step_index":2,"type":"SYSTEM_MESSAGE","status":"DONE","content":"<control-memory>\n旧版历史失败轨迹：panic: nil map\n</control-memory>"}`,
		`{"step_index":3,"type":"PLANNER_RESPONSE","status":"DONE","thinking":"Check finish_reason error handling","content":"No error found","tool_calls":[{"name":"read_file","args":{"Path":"/tmp/pkg/store.go"}}]}`,
		`{"step_index":4,"type":"GENERIC","status":"DONE","content":"Created At: 2026-11-28T16:00:00+08:00\nShowing lines 1-20 of 20\n10: return errors.New(\"fatal error\")"}`,
		`{"step_index":5,"type":"GENERIC","status":"DONE","content":"Created At: 2026-11-28T16:00:01+08:00\nCommand exited with code 0.\n\nCommand output:\nerror.go:12: failed check"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(path, []byte(noise), 0o600); err != nil {
		t.Fatal(err)
	}
	tail := readTranscriptTail(path, new(bytes.Buffer))
	if tail.errorText != "" {
		t.Fatalf("expected no error from user/system/success records, got %q", tail.errorText)
	}
	if len(tail.files) != 1 || tail.files[0] != "/tmp/pkg/store.go" {
		t.Fatalf("expected tool_call path preserved, got %v", tail.files)
	}

	// Appending a real non-zero command failure must surface the actual error line.
	realFail := `{"step_index":5,"type":"GENERIC","status":"DONE","content":"Created At: 2026-11-28T16:00:02+08:00\nCommand exited with code 1.\n\nCommand output:\n--- FAIL: TestCache\npanic: assignment to entry in nil map"}` + "\n"
	if err := os.WriteFile(path, []byte(noise+realFail), 0o600); err != nil {
		t.Fatal(err)
	}
	tail = readTranscriptTail(path, new(bytes.Buffer))
	if !strings.Contains(tail.errorText, "TestCache") && !strings.Contains(tail.errorText, "nil map") {
		t.Fatalf("expected real command error extracted, got %q", tail.errorText)
	}
}

func TestHookHasSystemWrapperRecognizesDuraAndLegacyControl(t *testing.T) {
	cases := []struct {
		name string
		text string
		want bool
	}{
		{name: "dura-memory", text: "<dura-memory>\n记忆内容\n</dura-memory>", want: true},
		{name: "legacy-control-memory", text: "<control-memory>\n历史记忆内容\n</control-memory>", want: true},
		{name: "system-message", text: "<SYSTEM_MESSAGE>ok</SYSTEM_MESSAGE>", want: true},
		{name: "user-request", text: "<USER_REQUEST>hello</USER_REQUEST>", want: true},
		{name: "t3-code-instructions", text: "<t3_code_instructions>rules</t3_code_instructions>", want: true},
		{name: "plain-error", text: "panic: assignment to entry in nil map", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := hookHasSystemWrapper(tc.text); got != tc.want {
				t.Fatalf("hookHasSystemWrapper(%q) = %v, want %v", tc.text, got, tc.want)
			}
		})
	}
}

func TestHookBudgetStaysInsideATurn(t *testing.T) {
	if hookTimeout <= 0 || hookTimeout > 10*time.Second {
		t.Fatalf("a hook must not hold a turn open: %v", hookTimeout)
	}
	if hookTranscriptTail > 64<<10 {
		t.Fatalf("transcript tail read is too large: %d", hookTranscriptTail)
	}
}

// TestHookPreInvocationIsAntigravityOnly: the other two hosts have no
// pre-invocation event, and answering with an empty hookEventName would break
// their schema, so the adapter declines instead.
func TestHookPreInvocationIsAntigravityOnly(t *testing.T) {
	newHookFixture(t)
	for _, host := range []string{"claude", "codex"} {
		out, stderr := runHook(t, []string{host, "pre-invocation"}, `{"session_id":"s","cwd":"/tmp"}`)
		if out != "{}" {
			t.Fatalf("%s pre-invocation answered %q", host, out)
		}
		if !strings.Contains(stderr, "pre-invocation") {
			t.Fatalf("%s stderr = %q", host, stderr)
		}
	}
}

// TestHookPathHeuristicAcceptsBareFilenames: a tool reports "store.go" while a
// session recorded the absolute path, and recall matches by suffix, so a bare
// name has to survive the heuristic or that memory can never be found.
func TestHookPathHeuristicAcceptsBareFilenames(t *testing.T) {
	for _, want := range []string{"store.go", "a/b/c.go", "view_memory.go", "Makefile.am", "x.md"} {
		if !hookLooksLikePath(want) {
			t.Fatalf("%q should be a path", want)
		}
	}
	for _, reject := range []string{"go test ./...", "handler", "1.2.3", "v0.10.0", "", "a b.go", "README"} {
		if hookLooksLikePath(reject) {
			t.Fatalf("%q should not be a path", reject)
		}
	}
}

// TestHookReadsPathsOutOfAnApplyPatch: Codex reports a file edit as one patch
// string. Its body is skipped from the summary, so the header is the only place
// the touched path appears.
func TestHookReadsPathsOutOfAnApplyPatch(t *testing.T) {
	feature := hookJSONFeature(json.RawMessage(`{"command": "*** Begin Patch\n*** Update File: /tmp/ws/store.go\n@@\n-old line\n+new line\n*** Add File: internal/api/handler.go\n+x\n*** End Patch"}`))
	if len(feature.files) != 2 {
		t.Fatalf("files = %v", feature.files)
	}
	if feature.files[0] != "/tmp/ws/store.go" || feature.files[1] != "internal/api/handler.go" {
		t.Fatalf("files = %v", feature.files)
	}
	if strings.Contains(feature.summary, "old line") {
		t.Fatalf("summary kept the patch body: %q", feature.summary)
	}
	if paths := hookPatchPaths("no patch here"); paths != nil {
		t.Fatalf("non-patch produced %v", paths)
	}
}
