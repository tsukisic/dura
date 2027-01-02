package memory

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestIsTransientSessionPathCoversT3CachesAndScratch(t *testing.T) {
	t.Parallel()
	cases := []struct {
		cwd, scope string
		want       bool
	}{
		{"/home/u/.t3/caches/abc", "", true},
		{"/home/u/.t3/scratch/run", "", true},
		{"/home/u/project/scratchpad", "", true},
		{"", "project:dir:/home/u/.t3/caches/abc", true},
		{"/tmp/proj", "", true},
		{"/var/folders/ab/cd/T/x", "", true},
		{"/Users/dev/project", "project:github.com/example/project", false},
	}
	for _, tc := range cases {
		if got := isTransientSessionPath(tc.cwd, tc.scope); got != tc.want {
			t.Errorf("isTransientSessionPath(%q, %q) = %v, want %v", tc.cwd, tc.scope, got, tc.want)
		}
	}
}

func TestHookEnvGatesReturnEmptyBeforeTouchingMemory(t *testing.T) {
	root := t.TempDir()
	blocker := filepath.Join(root, "blocker")
	if err := os.WriteFile(blocker, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Pointing DURA_DATA_DIR at a regular file makes any attempt to open the
	// store fail loudly on stderr; a silent {} proves the gate ran before I/O.
	t.Setenv(dataDirEnv, filepath.Join(blocker, "data"))
	t.Setenv(duraMemoryEnv, filepath.Join(root, "memory"))
	for _, tc := range []struct {
		name, value string
	}{
		{"DURA_MEMORY_DISABLE", "1"},
		{"DURA_MEMORY_DISABLE", " TRUE "},
		{"DURA_MEM_WORKER", "1"},
		{"DURA_MEM_WORKER", "true"},
	} {
		t.Run(tc.name+"="+tc.value, func(t *testing.T) {
			t.Setenv("DURA_MEMORY_DISABLE", "")
			t.Setenv("DURA_MEM_WORKER", "")
			t.Setenv(tc.name, tc.value)
			out, stderr := runHook(t, []string{"codex", "session-start"}, `{"session_id":"s","cwd":"/repo"}`)
			if out != "{}" || stderr != "" {
				t.Fatalf("env gate did not short-circuit: out=%q stderr=%q", out, stderr)
			}
		})
	}
}

func TestHookPayloadGatesReturnEmptyWithoutOpeningStore(t *testing.T) {
	root := t.TempDir()
	blocker := filepath.Join(root, "blocker")
	if err := os.WriteFile(blocker, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(dataDirEnv, filepath.Join(blocker, "data"))
	t.Setenv(duraMemoryEnv, filepath.Join(root, "memory"))
	t.Setenv("DURA_MEMORY_DISABLE", "")
	t.Setenv("DURA_MEM_WORKER", "")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "")

	cases := []struct {
		name  string
		args  []string
		stdin string
	}{
		{"agy intermediate turn", []string{"agy", "pre-invocation"}, `{"conversationId":"c","workspacePaths":["/repo"],"invocationNum":2,"lastUserInput":"请检查主题路由"}`},
		{"non-main agent type", []string{"codex", "user-prompt"}, `{"session_id":"s","cwd":"/repo","agent_type":"Explorer","prompt":"请检查主题路由"}`},
		{"t3 cache cwd", []string{"codex", "session-start"}, `{"session_id":"s","cwd":"/home/u/.t3/caches/abc"}`},
		{"t3 scratch cwd", []string{"codex", "session-start"}, `{"session_id":"s","workspacePaths":["/home/u/.t3/scratch/run"]}`},
		{"scratchpad cwd", []string{"codex", "session-start"}, `{"session_id":"s","cwd":"/work/scratchpad/run"}`},
		{"tmp cwd", []string{"codex", "session-start"}, `{"session_id":"s","cwd":"/tmp/project"}`},
		{"var folders cwd", []string{"codex", "session-start"}, `{"session_id":"s","cwd":"/var/folders/ab/cd/T/x"}`},
		{"delegated subagent without session_id", []string{"codex", "user-prompt"}, `{"cwd":"/repo","prompt":"[T3 Code: the agent in T3 thread \"x\" sent this message, not the user.] work"}`},
		{"delegated wakeup", []string{"codex", "user-prompt"}, `{"session_id":"s","cwd":"/repo","prompt":"Delegated task 123 [completed] t3-thread://abc"}`},
		{"pull request callback", []string{"codex", "user-prompt"}, `{"session_id":"s","cwd":"/repo","prompt":"Update on pull request #42: checks passed"}`},
		{"title callback", []string{"codex", "user-prompt"}, `{"session_id":"s","cwd":"/repo","prompt":"Generate a title for this conversation: 排查路由"}`},
		{"subagent notification tag", []string{"codex", "user-prompt"}, `{"session_id":"s","cwd":"/repo","prompt":"<subagent_notification>done</subagent_notification>请继续"}`},
		{"slash compact", []string{"codex", "user-prompt"}, `{"session_id":"s","cwd":"/repo","prompt":"/compact"}`},
		{"slash clear", []string{"codex", "user-prompt"}, `{"session_id":"s","cwd":"/repo","prompt":"/clear"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, stderr := runHook(t, tc.args, tc.stdin)
			if out != "{}" || stderr != "" {
				t.Fatalf("gate should return {} without I/O: out=%q stderr=%q", out, stderr)
			}
		})
	}

	// Native Antigravity subagent ids differ from the root conversation id.
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "child-conv")
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "root-conv")
	out, stderr := runHook(t, []string{"agy", "session-start"}, `{"conversationId":"child-conv","workspacePaths":["/repo"]}`)
	if out != "{}" || stderr != "" {
		t.Fatalf("agy native subagent not gated: out=%q stderr=%q", out, stderr)
	}
}

func TestHookTempCwdRequiresExplicitOptIn(t *testing.T) {
	fixture := newHookFixture(t)
	if err := os.WriteFile(filepath.Join(fixture.engine.root, memorySummaryFile), []byte("# 总览\n\n- 临时目录测试记忆"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("DURA_MEMORY_DISABLE", "")
	t.Setenv("DURA_MEM_WORKER", "")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")

	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	out, stderr := runHook(t, []string{"codex", "session-start"}, `{"session_id":"allow-tmp","cwd":"/tmp"}`)
	if stderr != "" || !strings.Contains(out, "临时目录测试记忆") {
		t.Fatalf("allowed temp cwd did not proceed: out=%q stderr=%q", out, stderr)
	}

	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "")
	for _, cwd := range []string{"/tmp/proj", "/private/tmp/proj", "/var/folders/ab/cd/T/x", "/private/var/folders/ab/cd/T/x"} {
		out, stderr = runHook(t, []string{"codex", "session-start"}, `{"session_id":"block-tmp","cwd":"`+cwd+`"}`)
		if out != "{}" || stderr != "" {
			t.Fatalf("temp cwd %q not blocked by default: out=%q stderr=%q", cwd, out, stderr)
		}
	}

	// Cache/scratch paths are always blocked even when temp cwd is allowed.
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	for _, cwd := range []string{"/home/u/.t3/caches/run", "/home/u/.t3/scratch/run", "/work/scratchpad/run"} {
		out, stderr = runHook(t, []string{"codex", "session-start"}, `{"session_id":"block-t3","cwd":"`+cwd+`"}`)
		if out != "{}" || stderr != "" {
			t.Fatalf("always-transient cwd %q not blocked: out=%q stderr=%q", cwd, out, stderr)
		}
	}
}

func TestHookPayloadExtendedFieldsAndGateEdgeCases(t *testing.T) {
	t.Setenv("DURA_MEMORY_DISABLE", "")
	t.Setenv("DURA_MEM_WORKER", "")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "")
	t.Setenv("DURA_HOOK_ALLOW_TEMP_CWD", "1")
	var payload hookPayload
	raw := `{
		"session_id":"s","cwd":"/repo","prompt":"请检查主题路由",
		"invocationNum":1,"agent_type":"main","source":"cli","terminationReason":"done",
		"fullyIdle":true,"continuationActive":false,
		"transcriptPath":"/tmp/camel.json","transcript_path":"/tmp/snake.json",
		"last_assistant_message":"ok"
	}`
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.InvocationNum == nil || *payload.InvocationNum != 1 ||
		payload.FullyIdle == nil || !*payload.FullyIdle ||
		payload.ContinuationActive == nil || *payload.ContinuationActive ||
		payload.AgentType != "main" || payload.Source != "cli" ||
		payload.TerminationReason != "done" || payload.LastAssistantMessage != "ok" {
		t.Fatalf("extended hook payload fields not decoded: %+v", payload)
	}
	if got := payload.transcriptPath(); got != "/tmp/camel.json" {
		t.Fatalf("transcriptPath preference = %q", got)
	}
	payload.TranscriptPath = ""
	if got := payload.transcriptPath(); got != "/tmp/snake.json" {
		t.Fatalf("transcriptPath snake fallback = %q", got)
	}

	req := hookRequest{host: hookHostAntigravity, event: hookPreInvocation}
	zero := 0
	payload.InvocationNum = &zero
	if shouldSilentlyDropHook(req, payload) {
		t.Fatal("invocationNum=0 should not be gated")
	}
	payload.AgentType = "default"
	payload.Cwd = "/repo"
	payload.UserPrompt = "请检查主题路由"
	payload.Prompt = ""
	if shouldSilentlyDropHook(req, payload) {
		t.Fatal("main/default agent with normal prompt should pass gates")
	}
	payload.AgentType = ""
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "same")
	t.Setenv("ANTIGRAVITY_ROOT_CONVERSATION_ID", "same")
	if shouldSilentlyDropHook(req, payload) {
		t.Fatal("matching root/child conversation ids should pass")
	}
	// Slash-looking absolute paths and slash commands carrying a substantive
	// prompt body (e.g. "/plan ...") are human requests, not bare control commands.
	payload.Prompt = "/Users/dev/project"
	if shouldSilentlyDropHook(req, payload) {
		t.Fatal("absolute path was mistaken for a slash command")
	}
	payload.Prompt = "/plan 请检查记忆路由阈值与隔离"
	if shouldSilentlyDropHook(req, payload) {
		t.Fatal("slash command with substantive body was dropped")
	}
	if isDelegatedSubagentTranscript([]SessionTurn{
		{Role: "user", Text: "/compact"},
		{Role: "user", Text: "真正的人类任务"},
	}) {
		t.Fatal("human transcript starting with /compact must not be marked delegated")
	}
}
