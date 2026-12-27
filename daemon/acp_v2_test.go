package daemon_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
)

// v2Update decodes one session/update notification into its kind and body.
func v2Update(t *testing.T, frame map[string]any) (string, map[string]any) {
	t.Helper()
	params, ok := frame["params"].(map[string]any)
	if !ok {
		t.Fatalf("notification has no params: %v", frame)
	}
	update, ok := params["update"].(map[string]any)
	if !ok {
		t.Fatalf("notification has no update: %v", frame)
	}
	kind, _ := update["sessionUpdate"].(string)
	return kind, update
}

// v2BackgroundIDs lists the session ids named by a state_update background.
func v2BackgroundIDs(t *testing.T, update map[string]any) []string {
	t.Helper()
	raw, ok := update["background"].([]any)
	if !ok {
		t.Fatalf("state_update must always carry a background array: %v", update)
	}
	ids := make([]string, 0, len(raw))
	for _, item := range raw {
		entry, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("background entry is not an object: %v", item)
		}
		id, _ := entry["sessionId"].(string)
		ids = append(ids, id)
	}
	return ids
}

// lastUserText returns the last user text block of a model request.
func lastUserText(req agent.Request) string {
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i].Role != "user" {
			continue
		}
		var parts []string
		for _, block := range req.Messages[i].Content {
			if block.Type == "text" && block.Text != "" {
				parts = append(parts, block.Text)
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

func TestACPDaemonV2SessionNegotiationPromptAndResume(t *testing.T) {
	t.Parallel()
	d, workDir := startSlashTestDaemon(t, echoProvider(), "workspace-write", false)
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	initResp, _ := c.call("initialize", map[string]any{"protocolVersion": 2})
	if initResp["error"] != nil {
		t.Fatalf("initialize: %v", initResp["error"])
	}
	initRes := initResp["result"].(map[string]any)
	if initRes["protocolVersion"].(float64) != 2 {
		t.Fatalf("protocolVersion = %v, want 2", initRes["protocolVersion"])
	}
	info, ok := initRes["info"].(map[string]any)
	if !ok || info["name"] == "" {
		t.Fatalf("v2 initialize must carry info: %v", initRes)
	}
	sessionCaps := initRes["capabilities"].(map[string]any)["session"].(map[string]any)
	if _, ok := sessionCaps["prompt"].(map[string]any)["image"].(map[string]any); !ok {
		t.Fatalf("capabilities must use presence objects: %v", sessionCaps)
	}

	// session/new inlines configId options and availableCommands.
	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	if newResp["error"] != nil {
		t.Fatalf("session/new: %v", newResp["error"])
	}
	newRes := newResp["result"].(map[string]any)
	sessionID := newRes["sessionId"].(string)
	if _, ok := newRes["modes"]; ok {
		t.Fatalf("v2 session/new must not carry modes: %v", newRes)
	}
	options, ok := newRes["configOptions"].([]any)
	if !ok || len(options) == 0 {
		t.Fatalf("v2 session/new must inline configOptions: %v", newRes)
	}
	for _, raw := range options {
		option := raw.(map[string]any)
		if _, ok := option["configId"].(string); !ok {
			t.Fatalf("config option must use configId: %v", option)
		}
	}
	commands, ok := newRes["availableCommands"].([]any)
	if !ok || len(commands) == 0 {
		t.Fatalf("v2 session/new must inline availableCommands: %v", newRes)
	}
	var names []string
	for _, raw := range commands {
		names = append(names, raw.(map[string]any)["name"].(string))
	}
	if !slices.Contains(names, "compact") {
		t.Fatalf("inline commands = %v, want compact", names)
	}

	// A v2 prompt is acknowledged immediately with a message id; the turn then
	// reports its own state machine.
	promptResp, _ := c.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "hello"}},
	})
	if promptResp["error"] != nil {
		t.Fatalf("session/prompt: %v", promptResp["error"])
	}
	messageID, _ := promptResp["result"].(map[string]any)["messageId"].(string)
	if messageID == "" {
		t.Fatalf("v2 prompt must be acknowledged with a messageId: %v", promptResp["result"])
	}

	var (
		sawEcho     bool
		sawRunning  bool
		answerText  strings.Builder
		idle        map[string]any
		idleReached bool
	)
	for !idleReached {
		frame := c.readNextNotification()
		kind, update := v2Update(t, frame)
		switch kind {
		case "user_message_chunk":
			if update["messageId"] != messageID {
				t.Fatalf("user echo messageId = %v, want %v", update["messageId"], messageID)
			}
			sawEcho = true
		case "state_update":
			switch update["state"] {
			case "running":
				sawRunning = true
			case "idle":
				idleReached = true
				idle = update
			}
		case "agent_message_chunk":
			if content, ok := update["content"].(map[string]any); ok {
				if text, ok := content["text"].(string); ok {
					answerText.WriteString(text)
				}
			}
		}
	}
	if !sawEcho || !sawRunning {
		t.Fatalf("missing echo/running frames: echo=%v running=%v", sawEcho, sawRunning)
	}
	if idle["stopReason"] != "end_turn" {
		t.Fatalf("idle stopReason = %v", idle["stopReason"])
	}
	if usage, ok := idle["usage"].(map[string]any); !ok || usage["inputTokens"] == nil {
		t.Fatalf("idle usage = %v", idle["usage"])
	}
	if ids := v2BackgroundIDs(t, idle); len(ids) != 0 {
		t.Fatalf("idle background = %v, want empty", ids)
	}
	if answerText.String() != "reply:hello" {
		t.Fatalf("streamed answer = %q", answerText.String())
	}

	// session/resume replays the history before the response, then closes the
	// replay with replay_complete.
	resumeResp, resumeNotifs := c.call("session/resume", map[string]any{
		"sessionId":  sessionID,
		"cwd":        workDir,
		"replayFrom": map[string]any{"type": "start"},
	})
	if resumeResp["error"] != nil {
		t.Fatalf("session/resume: %v", resumeResp["error"])
	}
	resumeRes := resumeResp["result"].(map[string]any)
	if _, ok := resumeRes["availableCommands"].([]any); !ok {
		t.Fatalf("v2 session/resume must inline availableCommands: %v", resumeRes)
	}
	var (
		replayed int
		sawDone  bool
	)
	for _, frame := range resumeNotifs {
		kind, update := v2Update(t, frame)
		switch kind {
		case "user_message_chunk", "agent_message_chunk":
			meta, _ := frame["params"].(map[string]any)["_meta"].(map[string]any)
			if meta["isReplay"] != true {
				t.Fatalf("replayed chunk must carry _meta.isReplay: %v", frame)
			}
			replayed++
		case "replay_complete":
			if sawDone {
				t.Fatalf("duplicate replay_complete: %v", update)
			}
			sawDone = true
		}
	}
	if replayed == 0 || !sawDone {
		t.Fatalf("resume replay: chunks=%d replay_complete=%v", replayed, sawDone)
	}
}

func TestACPDaemonV2MidRunPromptQueuesFollowUp(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{})
	gate := make(chan struct{})
	var once sync.Once
	var calls atomic.Int32
	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
			calls.Add(1)
			last := lastUserText(req)
			if last == "first" {
				once.Do(func() { close(entered) })
				select {
				case <-gate:
				case <-ctx.Done():
					return agent.Reply{}, ctx.Err()
				}
			}
			return agent.Reply{
				Content:    []agent.Block{{Type: "text", Text: "reply:" + last}},
				StopReason: "stop",
			}, nil
		},
	}
	d, workDir := startSlashTestDaemon(t, prov, "workspace-write", false)
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	if resp, _ := c.call("initialize", map[string]any{"protocolVersion": 2}); resp["error"] != nil {
		t.Fatalf("initialize: %v", resp["error"])
	}
	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	if newResp["error"] != nil {
		t.Fatalf("session/new: %v", newResp["error"])
	}
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

	firstResp, _ := c.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "first"}},
	})
	if firstResp["error"] != nil {
		t.Fatalf("first prompt: %v", firstResp["error"])
	}
	if _, ok := firstResp["result"].(map[string]any)["messageId"].(string); !ok {
		t.Fatalf("first prompt must be acknowledged: %v", firstResp["result"])
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first prompt did not reach the model")
	}

	// The foreground turn is running: a second prompt must be queued instead of
	// rejected, and acknowledged with its own message id.
	secondResp, _ := c.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "second"}},
	})
	if secondResp["error"] != nil {
		t.Fatalf("mid-run prompt must not be rejected: %v", secondResp["error"])
	}
	secondID, _ := secondResp["result"].(map[string]any)["messageId"].(string)
	if secondID == "" {
		t.Fatalf("mid-run prompt must be acknowledged with a messageId: %v", secondResp["result"])
	}
	close(gate)

	var (
		answers     []string
		secondEcho  bool
		idleReached bool
	)
	for !idleReached {
		frame := c.readNextNotification()
		kind, update := v2Update(t, frame)
		switch kind {
		case "user_message_chunk":
			if update["messageId"] == secondID {
				secondEcho = true
			}
		case "agent_message_chunk":
			if content, ok := update["content"].(map[string]any); ok {
				if text, ok := content["text"].(string); ok && text != "" {
					answers = append(answers, text)
				}
			}
		case "state_update":
			if update["state"] == "idle" {
				idleReached = true
			}
		}
	}
	if !secondEcho {
		t.Fatal("queued input must be echoed with its own messageId")
	}
	joined := strings.Join(answers, "\n")
	for _, want := range []string{"reply:first", "reply:second"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("answers = %q, want %q", joined, want)
		}
	}
	if calls.Load() < 2 {
		t.Fatalf("both prompts must reach the model, calls = %d", calls.Load())
	}
}

func TestACPDaemonV2SubagentLifecycleAndBackground(t *testing.T) {
	t.Parallel()
	childEntered := make(chan struct{})
	releaseChild := make(chan struct{})
	var childOnce sync.Once
	var rootStep atomic.Int32
	prov := &cwScriptedProvider{
		cw: 128000,
		fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
			identity := agent.IdentityFromContext(ctx)
			if identity.AgentID != "" && identity.AgentID != durable.RootConversationID {
				childOnce.Do(func() { close(childEntered) })
				select {
				case <-releaseChild:
				case <-ctx.Done():
					return agent.Reply{}, ctx.Err()
				}
				return agent.Reply{
					Content:    []agent.Block{{Type: "text", Text: "child finished"}},
					StopReason: "stop",
				}, nil
			}
			if rootStep.Add(1) == 1 {
				return agent.Reply{
					StopReason: "tool_use",
					Content: []agent.Block{{
						Type:      "tool_call",
						ID:        "call-spawn",
						Name:      "spawn_subagent",
						Arguments: json.RawMessage(`{"id":"sub-e2e","prompt":"do the thing","wait":false}`),
					}},
				}, nil
			}
			return agent.Reply{
				Content:    []agent.Block{{Type: "text", Text: "spawned"}},
				StopReason: "stop",
			}, nil
		},
	}
	d, workDir := startSlashTestDaemon(t, prov, "workspace-write", false)
	c := dialSlashACPClient(t, d.ACPSocketPath())
	defer c.close()

	if resp, _ := c.call("initialize", map[string]any{"protocolVersion": 2}); resp["error"] != nil {
		t.Fatalf("initialize: %v", resp["error"])
	}
	newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
	if newResp["error"] != nil {
		t.Fatalf("session/new: %v", newResp["error"])
	}
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	promptResp, _ := c.call("session/prompt", map[string]any{
		"sessionId": sessionID,
		"prompt":    []any{map[string]any{"type": "text", "text": "spawn a subagent"}},
	})
	if promptResp["error"] != nil {
		t.Fatalf("session/prompt: %v", promptResp["error"])
	}

	// The subagent must be announced before any state_update background names it,
	// and the foreground going idle must keep it in the background list.
	var (
		announced     bool
		sawBackground bool
		sawIdle       bool
	)
	for !sawBackground || !sawIdle {
		frame := c.readNextNotification()
		kind, update := v2Update(t, frame)
		switch kind {
		case "subagent_update":
			if update["sessionId"] != "sub-e2e" {
				continue
			}
			state, _ := update["state"].(map[string]any)
			if state["state"] != "running" {
				t.Fatalf("first subagent_update must be running: %v", update)
			}
			if update["title"] == "" {
				t.Fatalf("subagent_update must carry a title: %v", update)
			}
			announced = true
		case "state_update":
			ids := v2BackgroundIDs(t, update)
			if len(ids) > 0 && !announced {
				t.Fatalf("background named a subagent before subagent_update: %v", update)
			}
			if slices.Contains(ids, "sub-e2e") {
				sawBackground = true
			}
			if update["state"] == "idle" {
				if !slices.Contains(ids, "sub-e2e") {
					t.Fatalf("idle foreground must keep the running subagent in background: %v", update)
				}
				sawIdle = true
			}
		}
	}
	select {
	case <-childEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("subagent did not start")
	}

	// Once the subagent settles, both frames are pushed even though the
	// foreground is idle: subagent_update(idle), then state_update with no
	// background.
	close(releaseChild)
	var (
		sawEnd     bool
		sawCleared bool
	)
	for !sawEnd || !sawCleared {
		frame := c.readNextNotification()
		kind, update := v2Update(t, frame)
		switch kind {
		case "subagent_update":
			if update["sessionId"] != "sub-e2e" {
				continue
			}
			state, _ := update["state"].(map[string]any)
			if state["state"] != "idle" || state["stopReason"] != "end_turn" {
				t.Fatalf("settled subagent_update = %v", update)
			}
			if title, _ := update["title"].(string); !strings.Contains(title, "read-only sub-e2e: do the thing") {
				t.Fatalf("settled subagent_update title = %q, want full subagent title", title)
			}
			sawEnd = true
		case "state_update":
			if update["state"] != "idle" {
				t.Fatalf("unexpected state after subagent end: %v", update)
			}
			if ids := v2BackgroundIDs(t, update); len(ids) != 0 {
				t.Fatalf("background must be empty after the subagent ends: %v", ids)
			}
			if !sawEnd {
				t.Fatalf("state_update cleared background before subagent_update: %v", update)
			}
			sawCleared = true
		}
	}
}

func TestACPDaemonV2PipelinedPromptsAndCancelDropsFollowUp(t *testing.T) {
	t.Parallel()
	t.Run("pipelined_prompts_succeed", func(t *testing.T) {
		d, workDir := startSlashTestDaemon(t, echoProvider(), "workspace-write", false)
		c := dialSlashACPClient(t, d.ACPSocketPath())
		defer c.close()

		if resp, _ := c.call("initialize", map[string]any{"protocolVersion": 2}); resp["error"] != nil {
			t.Fatalf("initialize: %v", resp["error"])
		}
		newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
		if newResp["error"] != nil {
			t.Fatalf("session/new: %v", newResp["error"])
		}
		sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

		// Send two prompts back-to-back without waiting for the first to hit the
		// model: neither may fail with sdk.ErrIdle.
		resp1, notifs1 := c.call("session/prompt", map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "one"}},
		})
		if resp1["error"] != nil {
			t.Fatalf("prompt 1: %v", resp1["error"])
		}
		resp2, notifs2 := c.call("session/prompt", map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "two"}},
		})
		if resp2["error"] != nil {
			t.Fatalf("prompt 2: %v", resp2["error"])
		}

		var (
			answers      []string
			sawBoth      bool
			idleAfterAll bool
		)
		collect := func(frame map[string]any) {
			kind, update := v2Update(t, frame)
			if kind == "agent_message_chunk" {
				if content, ok := update["content"].(map[string]any); ok {
					if text, ok := content["text"].(string); ok && text != "" {
						answers = append(answers, text)
						joined := strings.Join(answers, "\n")
						if strings.Contains(joined, "reply:one") && strings.Contains(joined, "reply:two") {
							sawBoth = true
						}
					}
				}
			}
			if kind == "state_update" && update["state"] == "idle" && sawBoth {
				idleAfterAll = true
			}
		}
		for _, frame := range append(notifs1, notifs2...) {
			collect(frame)
		}
		for !idleAfterAll {
			collect(c.readNextNotification())
		}
	})

	t.Run("cancel_does_not_drain_followup", func(t *testing.T) {
		entered := make(chan struct{})
		var (
			once sync.Once
			mu   sync.Mutex
			seen []string
		)
		prov := &cwScriptedProvider{
			cw: 128000,
			fn: func(ctx context.Context, req agent.Request) (agent.Reply, error) {
				last := lastUserText(req)
				mu.Lock()
				seen = append(seen, last)
				mu.Unlock()
				if last == "first" {
					once.Do(func() { close(entered) })
					<-ctx.Done()
					return agent.Reply{}, ctx.Err()
				}
				return agent.Reply{
					Content:    []agent.Block{{Type: "text", Text: "reply:" + last}},
					StopReason: "stop",
				}, nil
			},
		}
		d, workDir := startSlashTestDaemon(t, prov, "workspace-write", false)
		c := dialSlashACPClient(t, d.ACPSocketPath())
		defer c.close()

		if resp, _ := c.call("initialize", map[string]any{"protocolVersion": 2}); resp["error"] != nil {
			t.Fatalf("initialize: %v", resp["error"])
		}
		newResp, _ := c.call("session/new", map[string]any{"cwd": workDir, "mcpServers": []any{}})
		sessionID := newResp["result"].(map[string]any)["sessionId"].(string)

		if resp, _ := c.call("session/prompt", map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "first"}},
		}); resp["error"] != nil {
			t.Fatalf("first prompt: %v", resp["error"])
		}
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("first prompt did not reach model")
		}
		if resp, _ := c.call("session/prompt", map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "queued-after-cancel"}},
		}); resp["error"] != nil {
			t.Fatalf("second prompt: %v", resp["error"])
		}
		cancelResp, cancelNotifs := c.call("session/cancel", map[string]any{"sessionId": sessionID})
		if cancelResp["error"] != nil {
			t.Fatalf("session/cancel: %v", cancelResp["error"])
		}

		checkIdle := func(frame map[string]any) bool {
			kind, update := v2Update(t, frame)
			if kind == "state_update" && update["state"] == "idle" {
				if update["stopReason"] != "cancelled" {
					t.Fatalf("idle stopReason = %v, want cancelled", update["stopReason"])
				}
				return true
			}
			return false
		}
		var sawIdle bool
		for _, frame := range cancelNotifs {
			if checkIdle(frame) {
				sawIdle = true
				break
			}
		}
		for !sawIdle {
			if checkIdle(c.readNextNotification()) {
				sawIdle = true
			}
		}
		mu.Lock()
		gotSeen := append([]string(nil), seen...)
		mu.Unlock()
		if slices.Contains(gotSeen, "queued-after-cancel") {
			t.Fatalf("cancelled turn must not drain queued follow-up, model saw %v", gotSeen)
		}
	})
}
