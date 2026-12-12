package memory

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHookDuraEventsAndHostAlias(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fixture := newHookFixture(t)
	if err := SaveConfig(os.Getenv(dataDirEnv), Config{JevEndpoint: "http://127.0.0.1:1"}); err != nil {
		t.Fatal(err)
	}
	// Seed the memory summary and topic card.
	if err := os.WriteFile(filepath.Join(fixture.engine.root, memorySummaryFile), []byte("用户画像：Dura 测试"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(fixture.engine.root, "core", "topics", "dura-topic.md"),
		[]byte("---\nslug: dura-topic\ntitle: Dura 主题\nscopes:\n  - "+fixture.scope+"\nupdated_at: 2026-11-28T00:00:00Z\n---\nDura 主题卡正文。\n"), 0600); err != nil {
		t.Fatal(err)
	}

	// 1. Control hook dura session-start
	outStart, stderr := runHook(t, []string{"dura", "session-start", "--route-topics"},
		`{"session_id":"dura-s1","cwd":"`+fixture.workspace+`"}`)
	if stderr != "" {
		t.Fatalf("dura session-start stderr: %q", stderr)
	}
	startObj, ok := hookJSON(t, outStart)["hookSpecificOutput"].(map[string]any)
	if !ok || startObj["hookEventName"] != "SessionStart" || strings.TrimSpace(fmt.Sprint(startObj["additionalContext"])) == "" {
		t.Fatalf("dura session-start unexpected output: %s", outStart)
	}

	// 2. Control hook dura user-prompt (with event_id replay)
	// A failed route emits one notice and Dura can replay the completed event.
	if err := os.WriteFile(filepath.Join(fixture.engine.root, "core", "topics", "dura-topic-2.md"),
		[]byte("---\nslug: dura-topic-2\ntitle: Dura 主题二\nscopes:\n  - "+fixture.scope+"\nupdated_at: 2026-11-28T00:00:00Z\n---\nDura 主题二正文。\n"), 0600); err != nil {
		t.Fatal(err)
	}
	promptPayload := `{"session_id":"dura-s2","event_id":"entry-1","cwd":"` + fixture.workspace + `","prompt":"请帮我看 Dura 主题"}`
	outPrompt1, _ := runHook(t, []string{"dura", "user-prompt"}, promptPayload)
	p1Obj, ok := hookJSON(t, outPrompt1)["hookSpecificOutput"].(map[string]any)
	if !ok || p1Obj["hookEventName"] != "UserPromptSubmit" || strings.TrimSpace(fmt.Sprint(p1Obj["additionalContext"])) == "" {
		t.Fatalf("dura user-prompt unexpected output: %s", outPrompt1)
	}
	outPrompt2, _ := runHook(t, []string{"--host", "dura", "user-prompt"}, promptPayload)
	if outPrompt2 != outPrompt1 {
		t.Fatalf("dura user-prompt replay mismatch:\nfirst=%s\nsecond=%s", outPrompt1, outPrompt2)
	}
}
