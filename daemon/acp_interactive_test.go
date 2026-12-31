package daemon_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/inspect"
	"github.com/tsukisic/dura/trace"
)

// lastPromptText returns the text of the newest message in the request.
func lastPromptText(req agent.Request) string {
	if len(req.Messages) == 0 {
		return ""
	}
	last := req.Messages[len(req.Messages)-1]
	var parts []string
	for _, block := range last.Content {
		if block.Type == "text" {
			parts = append(parts, block.Text)
		}
	}
	return strings.Join(parts, "\n")
}

func lastRole(req agent.Request) string {
	if len(req.Messages) == 0 {
		return ""
	}
	return req.Messages[len(req.Messages)-1].Role
}

func toolCallReply(id, name string, args map[string]any) agent.Reply {
	encoded, _ := json.Marshal(args)
	return agent.Reply{
		Content:    []agent.Block{{Type: "tool_call", ID: id, Name: name, Arguments: encoded}},
		StopReason: "tool_use",
	}
}

func textReply(text string) agent.Reply {
	return agent.Reply{Content: []agent.Block{{Type: "text", Text: text}}, StopReason: "stop"}
}

// sessionUpdateFrames returns every session/update payload of one kind.
func sessionUpdateFrames(frames []map[string]any, kind string) []map[string]any {
	var out []map[string]any
	for _, frame := range frames {
		params, _ := frame["params"].(map[string]any)
		update, _ := params["update"].(map[string]any)
		if update["sessionUpdate"] == kind {
			out = append(out, update)
		}
	}
	return out
}

// requestFrames returns every agent-initiated request of one method.
func requestFrames(frames []map[string]any, method string) []map[string]any {
	var out []map[string]any
	for _, frame := range frames {
		if frame["method"] == method && frame["id"] != nil {
			out = append(out, frame)
		}
	}
	return out
}

func configOption(t *testing.T, resp map[string]any, id string) map[string]any {
	t.Helper()
	result, ok := resp["result"].(map[string]any)
	if !ok {
		t.Fatalf("response has no result: %v", resp)
	}
	options, _ := result["configOptions"].([]any)
	for _, raw := range options {
		option, _ := raw.(map[string]any)
		if option["id"] == id || option["configId"] == id {
			return option
		}
	}
	t.Fatalf("config option %q not found in %v", id, options)
	return nil
}

func TestACPToolApprovalAskMode(t *testing.T) {
	t.Parallel()
	var toolSeq atomic.Int64
	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
			if lastRole(req) == "tool" {
				return textReply("tool result: " + lastPromptText(req)), nil
			}
			if lastRole(req) != "user" {
				return textReply("done"), nil
			}
			id := fmt.Sprintf("tc_%d", toolSeq.Add(1))
			switch strings.TrimSpace(lastPromptText(req)) {
			case "edit", "write again":
				return toolCallReply(id, "edit", map[string]any{"path": "note.txt", "content": "hello from approval test"}), nil
			case "read":
				return toolCallReply(id, "read", map[string]any{"path": "note.txt"}), nil
			}
			return textReply("done"), nil
		},
	}
	d, workDir := startSlashTestDaemon(t, prov, "workspace-write", false)
	notePath := filepath.Join(workDir, "note.txt")

	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()
	if resp, _ := c.call("initialize", map[string]any{"protocolVersion": 1}); resp["error"] != nil {
		t.Fatalf("initialize: %v", resp["error"])
	}
	newResp := mustCall(t, c, "session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification() // available_commands_update

	// The approval option defaults to external for new ACP sessions, advertises
	// all 3 modes (auto, external, ask), and switches cleanly to ask.
	option := configOption(t, newResp, "approval")
	if option["currentValue"] != "external" {
		t.Fatalf("default approval mode = %v, want external", option["currentValue"])
	}
	var values []string
	for _, raw := range option["options"].([]any) {
		if m, ok := raw.(map[string]any); ok {
			if v, ok := m["value"].(string); ok {
				values = append(values, v)
			}
		}
	}
	if !slices.Equal(values, []string{"auto", "external", "ask"}) {
		t.Fatalf("approval config options = %v, want [auto external ask]", values)
	}
	setResp, _ := c.call("session/set_config_option", map[string]any{"sessionId": sessionID, "configId": "approval", "value": "ask"})
	if setResp["error"] != nil {
		t.Fatalf("set approval: %v", setResp["error"])
	}
	if option := configOption(t, setResp, "approval"); option["currentValue"] != "ask" {
		t.Fatalf("approval mode after switch = %v, want ask", option["currentValue"])
	}

	var (
		permits     atomic.Int64
		nextOutcome = "reject_once"
	)
	c.onRequest = func(method string, frame map[string]any) (any, map[string]any) {
		if method != "session/request_permission" {
			return map[string]any{}, nil
		}
		permits.Add(1)
		return map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": nextOutcome}}, nil
	}

	// 1. reject_once blocks the write.
	nextOutcome = "reject_once"
	resp, _, notifs := c.promptText(sessionID, "edit")
	if resp["error"] != nil {
		t.Fatalf("prompt failed: %v", resp["error"])
	}
	if _, err := os.Stat(notePath); !os.IsNotExist(err) {
		t.Fatalf("write must not happen after reject_once: err=%v", err)
	}
	if permits.Load() != 1 {
		t.Fatalf("permission requests = %d, want 1", permits.Load())
	}
	if frames := requestFrames(notifs, "session/request_permission"); len(frames) != 1 {
		t.Fatalf("expected one permission request, got %v", frames)
	}
	// The pending tool_call must be announced before the request references it.
	requestIndex, pendingIndex := -1, -1
	for i, frame := range notifs {
		if frame["method"] == "session/request_permission" {
			requestIndex = i
		}
		for _, update := range sessionUpdateFrames([]map[string]any{frame}, "tool_call") {
			if update["status"] == "pending" {
				pendingIndex = i
			}
		}
	}
	if pendingIndex == -1 || requestIndex == -1 || pendingIndex > requestIndex {
		t.Fatalf("pending tool_call (%d) must precede the permission request (%d): %v", pendingIndex, requestIndex, notifs)
	}

	// 2. allow_once lets the same write through.
	nextOutcome = "allow_once"
	if resp, _, _ := c.promptText(sessionID, "edit"); resp["error"] != nil {
		t.Fatalf("prompt failed: %v", resp["error"])
	}
	if _, err := os.Stat(notePath); err != nil {
		t.Fatalf("write after allow_once: %v", err)
	}

	// 3. allow_always is remembered per tool, so the next write asks nobody.
	nextOutcome = "allow_always"
	if resp, _, _ := c.promptText(sessionID, "edit"); resp["error"] != nil {
		t.Fatalf("prompt failed: %v", resp["error"])
	}
	if permits.Load() != 3 {
		t.Fatalf("permission requests after allow_always = %d, want 3", permits.Load())
	}
	if resp, _, _ := c.promptText(sessionID, "write again"); resp["error"] != nil {
		t.Fatalf("prompt failed: %v", resp["error"])
	}
	if permits.Load() != 3 {
		t.Fatalf("remembered allow_always must not ask again, permission requests = %d", permits.Load())
	}

	// 4. read-only tools never prompt, even in ask mode.
	resp, text, readNotifs := c.promptText(sessionID, "read")
	if resp["error"] != nil {
		t.Fatalf("prompt failed: %v", resp["error"])
	}
	if permits.Load() != 3 {
		t.Fatalf("read must not request permission, permission requests = %d", permits.Load())
	}
	if frames := requestFrames(readNotifs, "session/request_permission"); len(frames) != 0 {
		t.Fatalf("read triggered a permission request: %v", frames)
	}
	if !strings.Contains(text, "hello from approval test") {
		t.Fatalf("read result = %q", text)
	}
}

// mustCall issues one RPC and fails the test on a transport error.
func mustCall(t *testing.T, c *slashACPClient, method string, params any) map[string]any {
	t.Helper()
	resp, _ := c.call(method, params)
	if resp["error"] != nil {
		t.Fatalf("%s: %v", method, resp["error"])
	}
	return resp
}

func declareElicitation(t *testing.T, c *slashACPClient, capabilities map[string]any) {
	t.Helper()
	params := map[string]any{"protocolVersion": 1}
	if capabilities != nil {
		params["clientCapabilities"] = capabilities
	}
	if resp, _ := c.call("initialize", params); resp["error"] != nil {
		t.Fatalf("initialize: %v", resp["error"])
	}
}

// observingProvider records the tool names offered to the model and answers
// prompts with a scripted tool call.
func observingProvider() (*cwScriptedProvider, *sync.Mutex, *[]string) {
	var (
		mu    sync.Mutex
		names []string
	)
	var seq atomic.Int64
	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(_ context.Context, req agent.Request) (agent.Reply, error) {
			mu.Lock()
			var offered []string
			for _, tool := range req.Tools {
				offered = append(offered, tool.Name)
			}
			names = offered
			mu.Unlock()

			if lastRole(req) != "user" {
				if lastRole(req) == "tool" {
					return textReply("tool result: " + lastPromptText(req)), nil
				}
				return textReply("done"), nil
			}
			id := fmt.Sprintf("tc_%d", seq.Add(1))
			switch strings.TrimSpace(lastPromptText(req)) {
			case "ask":
				return toolCallReply(id, "ask_user", map[string]any{
					"message": "Which colour?",
					"requestedSchema": map[string]any{
						"type":       "object",
						"properties": map[string]any{"colour": map[string]any{"type": "string"}},
						"required":   []any{"colour"},
					},
				}), nil
			case "plan":
				return toolCallReply(id, "update_plan", map[string]any{
					"entries": []any{
						map[string]any{"content": "inspect the repo", "priority": "high", "status": "completed"},
						map[string]any{"content": "write the slice", "status": "in_progress"},
					},
				}), nil
			case "clear plan":
				return toolCallReply(id, "update_plan", map[string]any{"clear": true}), nil
			}
			return textReply("probe"), nil
		},
	}
	return prov, &mu, &names
}

func TestACPElicitationAskUserExposure(t *testing.T) {
	t.Parallel()
	prov, mu, names := observingProvider()
	d, workDir := startSlashTestDaemon(t, prov, "workspace-write", false)

	// 1. A client without the form capability must not be offered ask_user.
	plain := dialSlashACPClient(t, d.ACPSocketPath())
	defer plain.close()
	declareElicitation(t, plain, map[string]any{"elicitation": map[string]any{}})
	plainResp := mustCall(t, plain, "session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	plainSession := plainResp["result"].(map[string]any)["sessionId"].(string)
	_ = plain.readNextNotification()
	if resp, _, _ := plain.promptText(plainSession, "probe"); resp["error"] != nil {
		t.Fatalf("prompt: %v", resp["error"])
	}
	mu.Lock()
	plainTools := slices.Clone(*names)
	mu.Unlock()
	if slices.Contains(plainTools, "ask_user") {
		t.Fatalf("ask_user must not be offered without elicitation.form: %v", plainTools)
	}
	planCount := 0
	for _, name := range plainTools {
		if name == "update_plan" {
			planCount++
		}
	}
	if planCount != 1 {
		t.Fatalf("update_plan must be offered exactly once to ACP sessions, got %d in %v", planCount, plainTools)
	}

	// 2. A capable client gets ask_user and can answer the form.
	capable := dialSlashACPClient(t, d.ACPSocketPath())
	defer capable.close()
	declareElicitation(t, capable, map[string]any{"elicitation": map[string]any{"form": map[string]any{}}})
	capableResp := mustCall(t, capable, "session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := capableResp["result"].(map[string]any)["sessionId"].(string)
	_ = capable.readNextNotification()

	questions := 0
	capable.onRequest = func(method string, frame map[string]any) (any, map[string]any) {
		if method != "elicitation/create" {
			return map[string]any{}, nil
		}
		questions++
		params := frame["params"].(map[string]any)
		if params["mode"] != "form" || params["sessionId"] != sessionID {
			t.Errorf("unexpected elicitation params: %v", params)
		}
		if params["message"] != "Which colour?" {
			t.Errorf("unexpected elicitation message: %v", params["message"])
		}
		return map[string]any{"action": "accept", "content": map[string]any{"colour": "blue"}}, nil
	}
	resp, text, notifs := capable.promptText(sessionID, "ask")
	if resp["error"] != nil {
		t.Fatalf("prompt: %v", resp["error"])
	}
	if questions != 1 {
		t.Fatalf("elicitation requests = %d, want 1", questions)
	}
	if len(requestFrames(notifs, "elicitation/create")) != 1 {
		t.Fatalf("expected one elicitation/create frame, got %v", notifs)
	}
	mu.Lock()
	capableTools := slices.Clone(*names)
	mu.Unlock()
	if !slices.Contains(capableTools, "ask_user") {
		t.Fatalf("ask_user must be offered when elicitation.form is declared: %v", capableTools)
	}
	if !strings.Contains(text, `"colour":"blue"`) || !strings.Contains(text, `"action":"accept"`) {
		t.Fatalf("the model did not see the form answer: %q", text)
	}
}

func TestACPUpdatePlanEndToEnd(t *testing.T) {
	t.Parallel()
	prov, _, _ := observingProvider()
	d, workDir := startSlashTestDaemon(t, prov, "workspace-write", false)

	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()
	declareElicitation(t, c, nil)
	planNew := mustCall(t, c, "session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := planNew["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification()

	resp, _, notifs := c.promptText(sessionID, "plan")
	if resp["error"] != nil {
		t.Fatalf("prompt: %v", resp["error"])
	}
	plans := sessionUpdateFrames(notifs, "plan")
	if len(plans) != 1 {
		t.Fatalf("expected one plan update, got %v", notifs)
	}
	entries, _ := plans[0]["entries"].([]any)
	if len(entries) != 2 {
		t.Fatalf("plan entries = %v", entries)
	}
	first := entries[0].(map[string]any)
	if first["content"] != "inspect the repo" || first["priority"] != "high" || first["status"] != "completed" {
		t.Fatalf("unexpected first plan entry: %v", first)
	}
	second := entries[1].(map[string]any)
	if second["content"] != "write the slice" || second["priority"] != "medium" || second["status"] != "in_progress" {
		t.Fatalf("unexpected second plan entry: %v", second)
	}

	resp, _, notifs = c.promptText(sessionID, "clear plan")
	if resp["error"] != nil {
		t.Fatalf("prompt: %v", resp["error"])
	}
	cleared := sessionUpdateFrames(notifs, "plan")
	if len(cleared) != 1 {
		t.Fatalf("expected one cleared plan update, got %v", notifs)
	}
	entries, present := cleared[0]["entries"].([]any)
	if !present || len(entries) != 0 {
		t.Fatalf("cleared plan entries = %v", cleared[0]["entries"])
	}
}

func TestACPApprovalAskGatesWritableSubagentWithShellHooks(t *testing.T) {
	root := shortTempDir(t)
	home := t.TempDir()
	dataDir := filepath.Join(root, "data")
	memDir := filepath.Join(root, "mem")
	workDir := filepath.Join(root, "work")
	for _, dir := range []string{dataDir, workDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("HOME", home)
	t.Setenv("DURA_DATA_DIR", dataDir)
	t.Setenv("DURA_MEMORY_DIR", memDir)

	// Install a shell PreToolUse hook that allows every tool so rt.hookAdapter
	// is non-nil; interactive approval must still wrap it on the child tree.
	tracePath := filepath.Join(root, "trace.jsonl")
	settings := fmt.Sprintf(`{"traceFile":%q,"hooks":{"preToolUse":[{"name":"degrade","command":"/bin/sh","args":["-c","exit 7"]},{"name":"allow-all","command":"/bin/sh","args":["-c","printf '{\"decision\":\"allow\"}'"]}]}}`, tracePath)
	if err := os.WriteFile(filepath.Join(home, "settings.json"), []byte(settings), 0o600); err != nil {
		t.Fatal(err)
	}

	var rootTurn, childTurn int
	var stepMu sync.Mutex
	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(ctx context.Context, _ agent.Request) (agent.Reply, error) {
			identity := agent.IdentityFromContext(ctx)
			stepMu.Lock()
			defer stepMu.Unlock()
			if identity.AgentID != "" && identity.AgentID != durable.RootConversationID {
				childTurn++
				if childTurn == 1 {
					return agent.Reply{
						StopReason: "tool_use",
						Content: []agent.Block{{
							Type:      "tool_call",
							ID:        "child-write-1",
							Name:      "edit",
							Arguments: json.RawMessage(`{"path":"child-blocked.txt","content":"must-not-write"}`),
						}},
					}, nil
				}
				return agent.Reply{
					StopReason: "stop",
					Content:    []agent.Block{{Type: "text", Text: "child done"}},
				}, nil
			}
			rootTurn++
			if rootTurn == 1 {
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{{
						Type:      "tool_call",
						ID:        "root-spawn-1",
						Name:      "spawn_subagent",
						Arguments: json.RawMessage(`{"id":"worker-1","sandbox":"workspace-write","prompt":"write child-blocked.txt","wait":true}`),
					}},
				}, nil
			}
			return agent.Reply{
				StopReason: "stop",
				Content:    []agent.Block{{Type: "text", Text: "root done"}},
			}, nil
		},
	}

	factory := daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{
		HomeDir:            home,
		Provider:           prov,
		Model:              "test-model",
		DefaultSandboxMode: "workspace-write",
		AutoRetry:          false,
		SandboxRunnerFactory: func(_ codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error) {
			return &noopSandboxRunner{}, nil
		},
	})
	d, err := daemon.Start(t.Context(), daemon.Config{
		DataDir:            dataDir,
		HomeDir:            home,
		DefaultCWD:         workDir,
		DefaultSandboxMode: "workspace-write",
		Model:              "test-model",
		SessionFactory:     factory,
		DisableMemoryLoops: true,
		TickInterval:       50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := d.Close(); closeErr != nil {
			t.Errorf("daemon close: %v", closeErr)
		}
	})

	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()
	declareElicitation(t, c, nil)
	newResp := mustCall(t, c, "session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	_ = c.readNextNotification()

	mustCall(t, c, "session/set_config_option", map[string]any{
		"sessionId": sessionID, "configId": "approval", "value": "ask",
	})

	var (
		permMu    sync.Mutex
		permCalls []string
	)
	c.onRequest = func(method string, frame map[string]any) (any, map[string]any) {
		if method != "session/request_permission" {
			return map[string]any{}, nil
		}
		params, _ := frame["params"].(map[string]any)
		tc, _ := params["toolCall"].(map[string]any)
		callID, _ := tc["toolCallId"].(string)
		permMu.Lock()
		permCalls = append(permCalls, callID)
		permMu.Unlock()
		if callID == "root-spawn-1" {
			return map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow_once"}}, nil
		}
		return map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "reject_once"}}, nil
	}

	resp, _, _ := c.promptText(sessionID, "delegate write")
	if resp["error"] != nil {
		t.Fatalf("prompt failed: %v", resp["error"])
	}
	permMu.Lock()
	gotCalls := slices.Clone(permCalls)
	permMu.Unlock()
	if !slices.Contains(gotCalls, "root-spawn-1") || !slices.Contains(gotCalls, "child-write-1") {
		t.Fatalf("expected permission requests for both root spawn and child write, got %v", gotCalls)
	}
	if _, statErr := os.Stat(filepath.Join(workDir, "child-blocked.txt")); !os.IsNotExist(statErr) {
		t.Fatalf("rejected child write must not create file, stat err = %v", statErr)
	}
	// The database is still write-owned by durad when inspect reads it.
	path := filepath.Join(daemon.SessionDirectory(home, workDir), sessionID+".sqlite")
	foreign, err := trace.OpenRecorder(tracePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := foreign.Record(trace.Event{
		SessionID: "other-session", ConversationID: "worker-1", TraceID: "foreign", Kind: "hook_deny",
	}); err != nil {
		t.Fatal(err)
	}
	if err := foreign.Close(); err != nil {
		t.Fatal(err)
	}
	report, err := inspect.Build(t.Context(), path, tracePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Conversations) != 2 || len(report.TraceIDs) != 1 || len(report.Warnings) != 0 {
		t.Fatalf("report topology or trace scope: %+v", report)
	}
	rootReport, child := report.Conversations[0], report.Conversations[1]
	if child.ParentID != rootReport.ID || child.ID != "worker-1" ||
		len(rootReport.Tools) != 1 || child.OwnerTaskID != rootReport.Tools[0].TaskID {
		t.Fatalf("root and child linkage: %+v -> %+v", rootReport, child)
	}
	if len(child.Tools) != 1 || !child.Tools[0].GateDenied || child.Tools[0].Result == nil || !child.Tools[0].Result.IsError {
		t.Fatalf("child ToolTask result: %+v", child.Tools)
	}
	var childModel, childReject, childDeny, childDegraded, childComplete, rootAllow bool
	for _, ev := range child.Events {
		childModel = childModel || ev.Kind == "model" && ev.ConversationID == child.ID
		childComplete = childComplete || ev.Kind == "subagent_complete" && ev.ConversationID == child.ID
		if ev.TraceID == "foreign" {
			t.Fatalf("another session leaked into the report: %+v", ev)
		}
	}
	for _, ev := range child.Tools[0].Events {
		childReject = childReject || ev.Kind == "approval" && ev.Status == "reject_once"
		childDeny = childDeny || ev.Kind == "hook_deny" && ev.Phase == "PreToolUse"
		childDegraded = childDegraded || ev.Kind == "hook_degraded" && ev.Phase == "PreToolUse" && ev.ExitCode != nil && *ev.ExitCode == 7
	}
	for _, ev := range rootReport.Tools[0].Events {
		rootAllow = rootAllow || ev.Kind == "approval" && ev.Status == "allow_once"
	}
	if !childModel || !childReject || !childDeny || !childDegraded || !childComplete || !rootAllow {
		t.Fatalf("missing trace: child model=%v approval=%v denial=%v degradation=%v completion=%v root approval=%v",
			childModel, childReject, childDeny, childDegraded, childComplete, rootAllow)
	}

}
