package memory

import (
	"bytes"
	"context"
	"encoding/json"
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
		{"unknown flag", []string{"claude", "session-start", "--nope"}, `{}`},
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

func TestHookBudgetStaysInsideATurn(t *testing.T) {
	if hookTimeout <= 0 || hookTimeout > 10*time.Second {
		t.Fatalf("a hook must not hold a turn open: %v", hookTimeout)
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
// TestHookReadsPathsOutOfAnApplyPatch: Codex reports a file edit as one patch
// string. Its body is skipped from the summary, so the header is the only place
// the touched path appears.
