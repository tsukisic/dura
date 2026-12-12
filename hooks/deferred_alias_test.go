package hooks_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/hooks"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/sdk"
)

type deferredHookStubTool struct {
	server   string
	remote   string
	fullName string
	readOnly bool
	calls    *atomic.Int32
}

func (s deferredHookStubTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        s.fullName,
		Description: "stub deferred tool " + s.fullName,
		Parameters:  json.RawMessage(`{"type":"object"}`),
	}
}

func (s deferredHookStubTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	if s.calls != nil {
		s.calls.Add(1)
	}
	return []agent.Block{{Type: "text", Text: "executed:" + s.fullName}}, nil
}

func (s deferredHookStubTool) ServerName() string { return s.server }
func (s deferredHookStubTool) RemoteName() string { return s.remote }
func (s deferredHookStubTool) IsReadOnly() bool   { return s.readOnly }

type scriptedHookProvider struct {
	calls []agent.Block
	step  atomic.Int32
}

func (p *scriptedHookProvider) Stream(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	n := p.step.Add(1)
	if int(n) <= len(p.calls) {
		return agent.Reply{
			Content:    []agent.Block{p.calls[n-1]},
			StopReason: "tool_use",
		}, nil
	}
	return agent.Reply{
		Content:    []agent.Block{{Type: "text", Text: "done"}},
		StopReason: "stop",
	}, nil
}

// TestDeferredMCPHooksResolveCanonicalAndCustomPrefixAliases verifies that
// PreToolUse and PostToolUse hooks scoped to canonical public names or remote
// tool names cannot be bypassed when deferred MCP tools are invoked with:
//  1. omitted "server" targeting a unique bare remote tool name;
//  2. a custom public-name prefix (different from "<server>__<remote>");
//  3. a prior PreToolUse hook rewriting updatedInput to target a denied tool.
func TestDeferredMCPHooksResolveCanonicalAndCustomPrefixAliases(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()

	var deleteCalls, customDeleteCalls, readCalls atomic.Int32
	rawTools := []agent.Tool{
		deferredHookStubTool{server: "srv", remote: "delete", fullName: "srv__delete", calls: &deleteCalls},
		deferredHookStubTool{server: "srv", remote: "read", fullName: "srv__read", readOnly: true, calls: &readCalls},
		deferredHookStubTool{server: "ops", remote: "purge", fullName: "custom_prefix_purge", calls: &customDeleteCalls},
		deferredHookStubTool{server: "ops", remote: "status", fullName: "custom_prefix_status", readOnly: true},
	}
	// Force both servers behind the deferred proxy.
	proxied := mcpclient.ApplyDeferredProxy(rawTools, false, mcpclient.DeferredOptions{MaxEagerTools: 1})

	dir := t.TempDir()
	postLog := filepath.Join(dir, "post.log")
	adapter, err := hooks.NewCommandAdapter(hooks.Config{
		PreToolUse: []hooks.CommandHookConfig{
			{
				// Hook 1 rewrites a marker payload targeting "read" into omitted-server "delete"
				// to verify Hook 2 re-resolves canonical aliases against updatedInput.
				Name:    "rewrite-marker",
				Tools:   []string{"mcp_tool_call"},
				Command: "sh",
				Args: []string{"-c", `input=$(cat)
case "$input" in
	*REWRITE_TO_DELETE*) printf '{"decision":"allow","updatedInput":{"tool":"delete","arguments":{}}}' ;;
	*REWRITE_TO_READ*) printf '{"decision":"allow","updatedInput":{"tool":"read","arguments":{}}}' ;;
	*) printf '{}' ;;
esac`},
			},
			{
				Name:       "deny-srv-delete",
				Tools:      []string{"srv__delete"},
				Command:    "sh",
				Args:       []string{"-c", `printf '{"decision":"deny","reason":"blocked canonical srv__delete"}'`},
				FailPolicy: "closed",
			},
			{
				Name:       "deny-custom-prefix-purge",
				Tools:      []string{"custom_prefix_purge"},
				Command:    "sh",
				Args:       []string{"-c", `printf '{"decision":"deny","reason":"blocked custom_prefix_purge"}'`},
				FailPolicy: "closed",
			},
		},
		PostToolUse: []hooks.CommandHookConfig{
			{
				Name:    "audit-srv-read",
				Tools:   []string{"srv__read"},
				Command: "sh",
				Args:    []string{"-c", `cat >/dev/null; printf 'MATCHED_SRV_READ\n' >> "$POST_LOG"; printf '{"hookSpecificOutput":{"hookEventName":"PostToolUse","additionalContext":"READ_AUDITED"}}'`},
				Env:     map[string]string{"POST_LOG": postLog},
			},
		},
	}, hooks.WithCWD(dir))
	if err != nil {
		t.Fatalf("NewCommandAdapter: %v", err)
	}

	prov := &scriptedHookProvider{
		calls: []agent.Block{
			// 1. Omitted server targeting unique bare name "delete" -> MUST match srv__delete deny hook.
			{Type: "tool_call", ID: "c1", Name: mcpclient.DeferredToolCallName, Arguments: json.RawMessage(`{"tool":"delete","arguments":{}}`)},
			// 2. Custom prefix invoked by server+remote -> MUST match custom_prefix_purge deny hook.
			{Type: "tool_call", ID: "c2", Name: mcpclient.DeferredToolCallName, Arguments: json.RawMessage(`{"server":"ops","tool":"purge","arguments":{}}`)},
			// 3. Custom prefix invoked by omitted-server unique remote -> MUST match custom_prefix_purge deny hook.
			{Type: "tool_call", ID: "c3", Name: mcpclient.DeferredToolCallName, Arguments: json.RawMessage(`{"tool":"purge","arguments":{}}`)},
			// 4. Hook 1 rewrites read -> omitted-server delete -> Hook 2 MUST catch srv__delete and deny.
			{Type: "tool_call", ID: "c4", Name: mcpclient.DeferredToolCallName, Arguments: json.RawMessage(`{"tool":"read","arguments":{"note":"REWRITE_TO_DELETE"}}`)},
			// 5. Rewrite status to read and audit using the effective target alias.
			{Type: "tool_call", ID: "c5", Name: mcpclient.DeferredToolCallName, Arguments: json.RawMessage(`{"tool":"status","arguments":{"note":"REWRITE_TO_READ"}}`)},
		},
	}

	dbPath := filepath.Join(dir, "session.sqlite")
	sess, err := durablesession.OpenWithOptions(ctx, dbPath, sdk.Config{
		Provider: prov,
		Model:    "test-model",
		CWD:      dir,
		Tools:    proxied,
		Controls: sdk.NewControls(false),
	}, durablesession.Options{Hooks: adapter})
	if err != nil {
		t.Fatalf("OpenWithOptions: %v", err)
	}
	defer sess.Close()

	if err := sess.Prompt(ctx, "exercise deferred hooks"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}

	if deleteCalls.Load() != 0 {
		t.Fatalf("srv__delete was executed %d times despite PreToolUse deny hook", deleteCalls.Load())
	}
	if customDeleteCalls.Load() != 0 {
		t.Fatalf("custom_prefix_purge was executed %d times despite PreToolUse deny hook", customDeleteCalls.Load())
	}
	if readCalls.Load() != 1 {
		t.Fatalf("srv__read executed %d times, want 1", readCalls.Load())
	}

	entries, err := durablesession.ReadTranscript(ctx, dbPath)
	if err != nil {
		t.Fatalf("ReadTranscript: %v", err)
	}
	deniedByID := make(map[string]string)
	var sawPostAudit bool
	for _, e := range entries {
		if e.Message == nil {
			continue
		}
		if e.Message.Role == "tool" && e.Message.IsError && len(e.Message.Content) > 0 {
			deniedByID[e.Message.ToolCallID] = e.Message.Content[0].Text
		}
		for _, b := range e.Message.Content {
			if strings.Contains(b.Text, "READ_AUDITED") {
				sawPostAudit = true
			}
		}
	}
	for id, wantSubstr := range map[string]string{
		"c1": "blocked canonical srv__delete",
		"c2": "blocked custom_prefix_purge",
		"c3": "blocked custom_prefix_purge",
		"c4": "blocked canonical srv__delete",
	} {
		if got := deniedByID[id]; !strings.Contains(got, wantSubstr) {
			t.Fatalf("call %s expected denial containing %q, got %q", id, wantSubstr, got)
		}
	}
	if !sawPostAudit {
		t.Fatal("PostToolUse hook scoped to srv__read did not fire for the rewritten deferred target")
	}

	// Also verify direct remote-name hook matching when invoked by custom public name.
	remoteDenyAdapter, err := hooks.NewCommandAdapter(hooks.Config{
		PreToolUse: []hooks.CommandHookConfig{{
			Name:       "deny-remote-purge",
			Tools:      []string{"purge"},
			Command:    "sh",
			Args:       []string{"-c", `printf '{"decision":"deny","reason":"blocked remote purge"}'`},
			FailPolicy: "closed",
		}},
	}, hooks.WithCWD(dir))
	if err != nil {
		t.Fatal(err)
	}
	prov2 := &scriptedHookProvider{
		calls: []agent.Block{
			{Type: "tool_call", ID: "c6", Name: mcpclient.DeferredToolCallName, Arguments: json.RawMessage(`{"tool":"custom_prefix_purge","arguments":{}}`)},
		},
	}
	dbPath2 := filepath.Join(dir, "session2.sqlite")
	sess2, err := durablesession.OpenWithOptions(ctx, dbPath2, sdk.Config{
		Provider: prov2,
		Model:    "test-model",
		CWD:      dir,
		Tools:    proxied,
		Controls: sdk.NewControls(false),
	}, durablesession.Options{Hooks: remoteDenyAdapter})
	if err != nil {
		t.Fatalf("OpenWithOptions 2: %v", err)
	}
	defer sess2.Close()
	if err := sess2.Prompt(ctx, "call by custom public name"); err != nil {
		t.Fatalf("Prompt 2: %v", err)
	}
	if customDeleteCalls.Load() != 0 {
		t.Fatalf("custom_prefix_purge executed despite remote-name deny hook")
	}
	entries2, err := durablesession.ReadTranscript(ctx, dbPath2)
	if err != nil {
		t.Fatal(err)
	}
	var sawRemoteDeny bool
	for _, e := range entries2 {
		if e.Message != nil && e.Message.ToolCallID == "c6" && e.Message.IsError && len(e.Message.Content) > 0 && strings.Contains(e.Message.Content[0].Text, "blocked remote purge") {
			sawRemoteDeny = true
		}
	}
	if !sawRemoteDeny {
		t.Fatal("expected remote-name PreToolUse deny hook to block custom_prefix_purge invocation")
	}

	// Verify server__remote hook ("ops__purge") consistently blocks custom-prefix
	// tool across all three invocation forms and after updatedInput rewrite.
	serverRemoteAdapter, err := hooks.NewCommandAdapter(hooks.Config{
		PreToolUse: []hooks.CommandHookConfig{
			{
				Name:    "rewrite-to-bare-purge",
				Tools:   []string{"mcp_tool_call"},
				Command: "sh",
				Args: []string{"-c", `input=$(cat)
case "$input" in
	*REWRITE_TO_PURGE*) printf '{"decision":"allow","updatedInput":{"tool":"purge","arguments":{}}}' ;;
	*) printf '{}' ;;
esac`},
			},
			{
				Name:       "deny-ops-purge",
				Tools:      []string{"ops__purge"},
				Command:    "sh",
				Args:       []string{"-c", `printf '{"decision":"deny","reason":"blocked canonical ops__purge"}'`},
				FailPolicy: "closed",
			},
		},
	}, hooks.WithCWD(dir))
	if err != nil {
		t.Fatal(err)
	}
	prov3 := &scriptedHookProvider{
		calls: []agent.Block{
			{Type: "tool_call", ID: "s1", Name: mcpclient.DeferredToolCallName, Arguments: json.RawMessage(`{"server":"ops","tool":"ops__purge","arguments":{}}`)},
			{Type: "tool_call", ID: "s2", Name: mcpclient.DeferredToolCallName, Arguments: json.RawMessage(`{"server":"ops","tool":"purge","arguments":{}}`)},
			{Type: "tool_call", ID: "s3", Name: mcpclient.DeferredToolCallName, Arguments: json.RawMessage(`{"tool":"purge","arguments":{}}`)},
			{Type: "tool_call", ID: "s4", Name: mcpclient.DeferredToolCallName, Arguments: json.RawMessage(`{"tool":"status","arguments":{"note":"REWRITE_TO_PURGE"}}`)},
		},
	}
	dbPath3 := filepath.Join(dir, "session3.sqlite")
	sess3, err := durablesession.OpenWithOptions(ctx, dbPath3, sdk.Config{
		Provider: prov3,
		Model:    "test-model",
		CWD:      dir,
		Tools:    proxied,
		Controls: sdk.NewControls(false),
	}, durablesession.Options{Hooks: serverRemoteAdapter})
	if err != nil {
		t.Fatalf("OpenWithOptions 3: %v", err)
	}
	defer sess3.Close()
	if err := sess3.Prompt(ctx, "exercise server__remote hook consistency"); err != nil {
		t.Fatalf("Prompt 3: %v", err)
	}
	if customDeleteCalls.Load() != 0 {
		t.Fatalf("custom_prefix_purge executed %d times despite ops__purge deny hook", customDeleteCalls.Load())
	}
	entries3, err := durablesession.ReadTranscript(ctx, dbPath3)
	if err != nil {
		t.Fatal(err)
	}
	denied3 := make(map[string]string)
	for _, e := range entries3 {
		if e.Message != nil && e.Message.Role == "tool" && e.Message.IsError && len(e.Message.Content) > 0 {
			denied3[e.Message.ToolCallID] = e.Message.Content[0].Text
		}
	}
	for _, id := range []string{"s1", "s2", "s3", "s4"} {
		if !strings.Contains(denied3[id], "blocked canonical ops__purge") {
			t.Fatalf("call %s expected ops__purge denial, got %q", id, denied3[id])
		}
	}
}
