package hooks

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/tsukisic/dura/durablesession"
)

func TestGuardDestructiveBashTemplate(t *testing.T) {
	ctx := context.Background()
	scriptPath, err := filepath.Abs(filepath.Join("templates", "guard-destructive-bash.sh"))
	if err != nil {
		t.Fatal(err)
	}

	adapter, err := NewCommandAdapter(Config{
		PreToolUse: []CommandHookConfig{
			{
				Command:    scriptPath,
				Tools:      []string{"bash"},
				FailPolicy: string(durablesession.FailClosed),
				TimeoutMS:  4000,
			},
		},
	})
	if err != nil {
		t.Fatalf("NewCommandAdapter: %v", err)
	}

	// 1. Destructive commands MUST be denied.
	denyCmds := []string{
		"rm -rf /",
		"rm -fr /",
		"rm -rf /*",
		"rm -rf .",
		"rm -rf ./",
		"rm -rf *",
		"echo hi && rm -rf /",
		"git reset --hard",
		"git reset --hard HEAD~1",
		"git clean -fd",
		"git clean -fdx",
		"git clean -df",
		"git push --force",
		"git push origin main --force",
		"git push -f origin main",
	}
	for _, cmd := range denyCmds {
		args, _ := json.Marshal(map[string]string{"command": cmd})
		res, err := adapter.PreToolUse(ctx, durablesession.PreToolUseEvent{
			SessionID:  "s1",
			EventID:    "ev1",
			ToolName:   "bash",
			ToolCallID: "tc1",
			Arguments:  args,
		})
		if err != nil {
			t.Fatalf("PreToolUse(%q) unexpected error: %v", cmd, err)
		}
		if res.Decision != durablesession.PreToolDeny {
			t.Errorf("PreToolUse(%q) decision = %q, want deny", cmd, res.Decision)
		}
		if res.Reason == "" {
			t.Errorf("PreToolUse(%q) deny reason must not be empty", cmd)
		}
	}

	// 2. Benign bash commands and non-bash tools MUST be allowed.
	allowCmds := []string{
		"go test ./...",
		"git status",
		"rm -rf build/tmp",
		"git reset HEAD file.go",
		"git push --force-with-lease origin feature",
	}
	for _, cmd := range allowCmds {
		args, _ := json.Marshal(map[string]string{"command": cmd})
		res, err := adapter.PreToolUse(ctx, durablesession.PreToolUseEvent{
			SessionID:  "s1",
			EventID:    "ev2",
			ToolName:   "bash",
			ToolCallID: "tc2",
			Arguments:  args,
		})
		if err != nil {
			t.Fatalf("PreToolUse(%q) unexpected error: %v", cmd, err)
		}
		if res.Decision != durablesession.PreToolAllow {
			t.Errorf("PreToolUse(%q) decision = %q (reason=%q), want allow", cmd, res.Decision, res.Reason)
		}
	}

	// Non-bash tool is untouched/allowed.
	writeRes, err := adapter.PreToolUse(ctx, durablesession.PreToolUseEvent{
		SessionID:  "s1",
		EventID:    "ev3",
		ToolName:   "write",
		ToolCallID: "tc3",
		Arguments:  json.RawMessage(`{"path":"a.txt","content":"rm -rf /"}`),
	})
	if err != nil || writeRes.Decision != durablesession.PreToolAllow {
		t.Fatalf("non-bash write tool should be allowed: res=%+v err=%v", writeRes, err)
	}

	// 3. Script error under failPolicy: open -> allow with nil err.
	openAdapter, err := NewCommandAdapter(Config{
		PreToolUse: []CommandHookConfig{
			{
				Command:    "/bin/sh",
				Args:       []string{"-c", "echo broken >&2; exit 1"},
				Tools:      []string{"bash"},
				FailPolicy: string(durablesession.FailOpen),
				TimeoutMS:  2000,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	openRes, err := openAdapter.PreToolUse(ctx, durablesession.PreToolUseEvent{
		SessionID:  "s1",
		EventID:    "ev4",
		ToolName:   "bash",
		ToolCallID: "tc4",
		Arguments:  json.RawMessage(`{"command":"echo ok"}`),
	})
	if err != nil || openRes.Decision != durablesession.PreToolAllow {
		t.Fatalf("failPolicy=open on script error: res=%+v err=%v; want allow, nil", openRes, err)
	}

	// 4. Script error under failPolicy: closed -> non-nil error with FailPolicy=closed.
	closedAdapter, err := NewCommandAdapter(Config{
		PreToolUse: []CommandHookConfig{
			{
				Command:    "/bin/sh",
				Args:       []string{"-c", "echo broken >&2; exit 1"},
				Tools:      []string{"bash"},
				FailPolicy: string(durablesession.FailClosed),
				TimeoutMS:  2000,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	closedRes, err := closedAdapter.PreToolUse(ctx, durablesession.PreToolUseEvent{
		SessionID:  "s1",
		EventID:    "ev5",
		ToolName:   "bash",
		ToolCallID: "tc5",
		Arguments:  json.RawMessage(`{"command":"echo ok"}`),
	})
	if err == nil || closedRes.FailPolicy != durablesession.FailClosed {
		t.Fatalf("failPolicy=closed on script error: res=%+v err=%v; want FailClosed error", closedRes, err)
	}
}
