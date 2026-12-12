package hooks

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/trace"
)

func TestParseConfigAliasesAndValidation(t *testing.T) {
	raw := []byte(`{
		"hooks": {
			"session_start": [{"command": "echo", "args": ["{}"]}],
			"UserPromptSubmit": [{"command": "echo", "args": ["{}"], "failPolicy": "open"}],
			"pre_tool_use": [{"command": "echo", "args": ["{}"], "failPolicy": "closed", "timeoutMs": 1500}],
			"postToolUse": [{"command": "echo", "args": ["{}"]}],
			"turnEnd": [{"command": "echo", "args": ["{}"]}],
			"subagent_stop": [{"command": "echo", "args": ["{}"]}]
		}
	}`)
	cfg, err := ParseConfig(raw)
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	if cfg.EnabledCount() != 6 {
		t.Fatalf("expected 6 enabled hooks, got %d", cfg.EnabledCount())
	}
	if cfg.PreToolUse[0].EffectiveFailPolicy() != durablesession.FailClosed {
		t.Fatalf("expected FailClosed, got %q", cfg.PreToolUse[0].EffectiveFailPolicy())
	}

	// Invalid failPolicy must be rejected.
	if _, err := ParseConfig([]byte(`{"preToolUse":[{"command":"echo","failPolicy":"maybe"}]}`)); err == nil {
		t.Fatal("expected error for invalid failPolicy")
	}
}

func TestCommandAdapterFacetsFailPoliciesAndTrace(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	tracePath := filepath.Join(dir, "trace.jsonl")
	rec, err := trace.OpenRecorder(tracePath)
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Close()

	notifyLog := filepath.Join(dir, "notify.jsonl")

	cfg := Config{
		SessionStart: []CommandHookConfig{{
			Name:    "ss-ok",
			Command: "sh",
			Args:    []string{"-c", `printf '{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"CORE_FROM_CMD:%s"}}' "$CUSTOM_TAG"`},
			Env:     map[string]string{"CUSTOM_TAG": "v1"},
		}},
		BeforePrompt: []CommandHookConfig{{
			Name:    "bp-ok",
			Command: "sh",
			Args:    []string{"-c", `cat >/dev/null; printf '{"hookSpecificOutput":{"hookEventName":"UserPromptSubmit","additionalContext":"CARD_FROM_CMD"}}'`},
		}},
		PreToolUse: []CommandHookConfig{
			{
				Name:       "pre-open-broken",
				Command:    "sh",
				Args:       []string{"-c", "exit 1"},
				FailPolicy: "open",
			},
			{
				Name:       "pre-policy",
				Command:    "sh",
				Args:       []string{"-c", `input=$(cat); case "$input" in *FORBIDDEN*) printf '{"decision":"deny","reason":"forbidden arg"}' ;; *REWRITE*) printf '{"decision":"allow","updatedInput":{"cmd":"safe"}}' ;; *) printf '{}' ;; esac`},
				FailPolicy: "closed",
			},
		},
		PostToolUse: []CommandHookConfig{{
			Name:    "post-ok",
			Command: "sh",
			Args:    []string{"-c", `cat >/dev/null; printf '{"hookSpecificOutput":{"hookEventName":"PostToolUse","additionalContext":"POST_HINT"}}'`},
		}},
		TurnEnd: []CommandHookConfig{{
			Name:    "turn-end",
			Command: "sh",
			Args:    []string{"-c", `cat >> "$LOG_FILE"; printf '\n' >> "$LOG_FILE"`},
			Env:     map[string]string{"LOG_FILE": notifyLog},
		}},
		SubagentStop: []CommandHookConfig{{
			Name:    "subagent-stop",
			Command: "sh",
			Args:    []string{"-c", `cat >> "$LOG_FILE"; printf '\n' >> "$LOG_FILE"`},
			Env:     map[string]string{"LOG_FILE": notifyLog},
		}},
	}

	adapter, err := NewCommandAdapter(cfg, WithCWD(dir), WithTrace(rec))
	if err != nil {
		t.Fatal(err)
	}

	ss, err := adapter.SessionStart(ctx, durablesession.SessionStartEvent{SessionID: "s1", EventID: "s1:session-start", CWD: dir})
	if err != nil || ss.AdditionalContext != "CORE_FROM_CMD:v1" {
		t.Fatalf("SessionStart unexpected: %+v err=%v", ss, err)
	}

	bp, err := adapter.BeforePrompt(ctx, durablesession.BeforePromptEvent{SessionID: "s1", EventID: "e1", Prompt: "hello", CWD: dir})
	if err != nil || bp.AdditionalContext != "CARD_FROM_CMD" {
		t.Fatalf("BeforePrompt unexpected: %+v err=%v", bp, err)
	}

	// PreToolUse deny (despite earlier fail-open hook exiting 1).
	preDeny, err := adapter.PreToolUse(ctx, durablesession.PreToolUseEvent{
		SessionID: "s1", EventID: "r1-tool-0", ToolCallID: "c0", ToolName: "bash",
		Arguments: json.RawMessage(`{"cmd":"FORBIDDEN"}`), CWD: dir,
	})
	if err != nil || preDeny.Decision != durablesession.PreToolDeny || preDeny.Reason != "forbidden arg" {
		t.Fatalf("PreToolUse deny unexpected: %+v err=%v", preDeny, err)
	}

	// PreToolUse updatedInput.
	preRewrite, err := adapter.PreToolUse(ctx, durablesession.PreToolUseEvent{
		SessionID: "s1", EventID: "r1-tool-1", ToolCallID: "c1", ToolName: "bash",
		Arguments: json.RawMessage(`{"cmd":"REWRITE"}`), CWD: dir,
	})
	if err != nil || preRewrite.Decision != durablesession.PreToolAllow || string(preRewrite.UpdatedInput) != `{"cmd":"safe"}` {
		t.Fatalf("PreToolUse rewrite unexpected: %+v err=%v", preRewrite, err)
	}

	// PostToolUse.
	post, err := adapter.PostToolUse(ctx, durablesession.PostToolUseEvent{
		SessionID: "s1", EventID: "r1-tool-1", ToolUseID: "r1-tool-1", ToolName: "bash", CWD: dir,
	})
	if err != nil || post.AdditionalContext != "POST_HINT" {
		t.Fatalf("PostToolUse unexpected: %+v err=%v", post, err)
	}

	// TurnEnd & SubagentStop.
	if err := adapter.TurnEnd(ctx, durablesession.TurnEndEvent{SessionID: "s1", EventID: "1:turn-end:completed", GenerationID: 1, Status: "completed"}); err != nil {
		t.Fatal(err)
	}
	if err := adapter.SubagentStop(ctx, durablesession.SubagentStopEvent{SessionID: "s1", EventID: "sub-1:turn:1:completed", SubagentID: "sub-1", Turn: 1, Status: "completed"}); err != nil {
		t.Fatal(err)
	}
	logged, err := os.ReadFile(notifyLog)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(logged), `"hook_event_name":"TurnEnd"`) || !strings.Contains(string(logged), `"subagent_id":"sub-1"`) {
		t.Fatalf("expected TurnEnd and SubagentStop payloads in log, got %q", string(logged))
	}

	// Fail-closed timeout must return FailClosed + DeadlineExceeded error.
	timeoutAdapter, err := NewCommandAdapter(Config{
		PreToolUse: []CommandHookConfig{{
			Name:       "slow-closed",
			Command:    "sh",
			Args:       []string{"-c", "sleep 2"},
			TimeoutMS:  120,
			FailPolicy: "closed",
		}},
	}, WithCWD(dir), WithTrace(rec))
	if err != nil {
		t.Fatal(err)
	}
	res, err := timeoutAdapter.PreToolUse(ctx, durablesession.PreToolUseEvent{
		SessionID: "s1", EventID: "r2-tool-0", ToolCallID: "c2", ToolName: "bash",
		Arguments: json.RawMessage(`{"cmd":"ls"}`), CWD: dir,
	})
	if err == nil || res.FailPolicy != durablesession.FailClosed {
		t.Fatalf("expected fail-closed timeout error, got res=%+v err=%v", res, err)
	}

	events, err := trace.ReadFile(tracePath, trace.Filter{Kind: "hook_degraded"})
	if err != nil {
		t.Fatal(err)
	}
	var sawTimeout, sawExit bool
	for _, e := range events {
		if e.ErrorKind == "timeout" && e.Disposition == "closed" {
			sawTimeout = true
		}
		if e.ErrorKind == "exit_error" && e.Disposition == "open" {
			sawExit = true
		}
	}
	if !sawTimeout || !sawExit {
		t.Fatalf("expected both exit_error (open) and timeout (closed) degraded traces, got %+v", events)
	}
}

func TestPreToolUseMatchesDeferredInnerTargetName(t *testing.T) {
	dir := t.TempDir()
	adapter, err := NewCommandAdapter(Config{
		PreToolUse: []CommandHookConfig{{
			Name:    "deny-srv-delete",
			Tools:   []string{"srv__delete"},
			Command: "sh",
			Args:    []string{"-c", `printf '{"decision":"deny","reason":"blocked delete"}'`},
		}},
	}, WithCWD(dir))
	if err != nil {
		t.Fatal(err)
	}

	// Deferred mcp_tool_call targeting server="srv", tool="delete" MUST match the srv__delete deny hook.
	res, err := adapter.PreToolUse(context.Background(), durablesession.PreToolUseEvent{
		SessionID:  "s1",
		EventID:    "e1",
		ToolCallID: "c1",
		ToolName:   "mcp_tool_call",
		Arguments:  json.RawMessage(`{"server":"srv","tool":"delete","arguments":{"id":"42"}}`),
		CWD:        dir,
	})
	if err != nil {
		t.Fatalf("PreToolUse error: %v", err)
	}
	if res.Decision != durablesession.PreToolDeny || res.Reason != "blocked delete" {
		t.Fatalf("expected deny from srv__delete hook via mcp_tool_call alias, got %+v", res)
	}

	// Unrelated deferred tool must still be allowed.
	allowRes, err := adapter.PreToolUse(context.Background(), durablesession.PreToolUseEvent{
		SessionID:  "s1",
		EventID:    "e2",
		ToolCallID: "c2",
		ToolName:   "mcp_tool_call",
		Arguments:  json.RawMessage(`{"server":"srv","tool":"read","arguments":{}}`),
		CWD:        dir,
	})
	if err != nil || allowRes.Decision != durablesession.PreToolAllow {
		t.Fatalf("expected allow for srv__read, got res=%+v err=%v", allowRes, err)
	}
}

func TestTurnEndDegradedTraceSeparatesAgentIDFromToolName(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	tracePath := filepath.Join(dir, "trace.jsonl")
	rec, err := trace.OpenRecorder(tracePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := rec.Close(); err != nil {
			t.Error(err)
		}
	})
	adapter, err := NewCommandAdapter(Config{
		TurnEnd: []CommandHookConfig{{
			Name:    "fail-turn-end",
			Command: "sh",
			Args:    []string{"-c", "exit 7"},
		}},
	}, WithCWD(dir), WithTrace(rec))
	if err != nil {
		t.Fatal(err)
	}
	ctx := agent.WithIdentity(t.Context(), agent.RequestIdentity{AgentID: "child-1", TraceID: "tr-1"})
	if err := adapter.TurnEnd(ctx, durablesession.TurnEndEvent{
		SessionID: "s1", EventID: "e1", AgentID: "child-1", TraceID: "tr-1", CWD: dir, Status: "completed",
	}); err != nil {
		t.Fatalf("TurnEnd error: %v", err)
	}
	events, err := trace.ReadFile(tracePath, trace.Filter{Kind: string(durablesession.HookTraceDegraded)})
	if err != nil || len(events) != 1 {
		t.Fatalf("degraded events = %+v, err=%v", events, err)
	}
	if events[0].ToolName != "" || events[0].AgentID != "child-1" {
		t.Fatalf("want ToolName=\"\" AgentID=\"child-1\", got %+v", events[0])
	}
}
