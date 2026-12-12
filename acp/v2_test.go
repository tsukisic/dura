package acp_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/sdk"
)

// v2Session adds the ACP v2 optional capabilities on top of the shared fakes:
// follow-up input, slash commands and a bound client bridge.
type v2Session struct {
	*slashFakeSession

	mu          sync.Mutex
	followUps   []string
	followUpErr error
	onResume    func(context.Context) error
	bridge      acp.ClientBridge
}

func (s *v2Session) FollowUp(ctx context.Context, msg agent.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.followUpErr != nil {
		return s.followUpErr
	}
	text := ""
	if len(msg.Content) > 0 {
		text = msg.Content[0].Text
	}
	s.followUps = append(s.followUps, text)
	return nil
}

func (s *v2Session) setFollowUpErr(err error) {
	s.mu.Lock()
	s.followUpErr = err
	s.mu.Unlock()
}

func (s *v2Session) Tasks(context.Context) (acp.SessionTasksResult, error) {
	return acp.SessionTasksResult{}, nil
}

func (s *v2Session) SignalTask(context.Context, int64, string, json.RawMessage) (string, error) {
	return "delivered", nil
}

func (s *v2Session) ResumeTurn(ctx context.Context) error {
	s.mu.Lock()
	resume := s.onResume
	s.mu.Unlock()
	if resume != nil {
		return resume(ctx)
	}
	return nil
}

func (s *v2Session) followUpTexts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.followUps...)
}

func (s *v2Session) BindClientBridge(bridge acp.ClientBridge) {
	s.mu.Lock()
	s.bridge = bridge
	s.mu.Unlock()
}

func (s *v2Session) Bridge() acp.ClientBridge {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bridge
}

// v2Backend wraps every created session in a v2Session and can fork sessions.
type v2Backend struct {
	*fakeBackend

	cmds []acp.AvailableCommand
	mu   sync.Mutex
	sess *v2Session
}

func newV2Backend(cmds []acp.AvailableCommand, onPrompt func(context.Context, *fakeSession, agent.Message) error) *v2Backend {
	return &v2Backend{fakeBackend: newFakeBackend(onPrompt), cmds: cmds}
}

func (b *v2Backend) wrap(handle acp.SessionHandle) acp.SessionHandle {
	fs, ok := handle.(*fakeSession)
	if !ok {
		return handle
	}
	v := &v2Session{slashFakeSession: &slashFakeSession{fakeSession: fs, cmds: b.cmds}}
	b.mu.Lock()
	b.sess = v
	b.mu.Unlock()
	return v
}

func (b *v2Backend) CreateSession(ctx context.Context, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	handle, err := b.fakeBackend.CreateSession(ctx, req)
	if err != nil {
		return nil, err
	}
	return b.wrap(handle), nil
}

func (b *v2Backend) OpenSession(ctx context.Context, req acp.OpenSessionRequest) (acp.SessionHandle, error) {
	handle, err := b.fakeBackend.OpenSession(ctx, req)
	if err != nil {
		return nil, err
	}
	return b.wrap(handle), nil
}

// ForkSession branches an existing session into a brand new one.
func (b *v2Backend) ForkSession(ctx context.Context, req acp.ForkSessionRequest) (acp.SessionHandle, error) {
	if _, err := b.fakeBackend.OpenSession(ctx, acp.OpenSessionRequest{SessionID: req.SessionID}); err != nil {
		return nil, err
	}
	return b.CreateSession(ctx, acp.CreateSessionRequest{CWD: req.CWD})
}

func (b *v2Backend) session() *v2Session {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sess
}

// initializeV2 negotiates ACP v2 and returns the initialize result.
func initializeV2(t *testing.T, h *rpcHarness, extra map[string]any) map[string]any {
	t.Helper()
	params := map[string]any{"protocolVersion": acp.ProtocolVersionV2}
	for key, value := range extra {
		params[key] = value
	}
	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": params})
	resp := h.readFrame()
	if resp["error"] != nil {
		t.Fatalf("initialize: %v", resp["error"])
	}
	return resp["result"].(map[string]any)
}

func (h *rpcHarness) update(frame map[string]any) (string, map[string]any) {
	update, ok := frameUpdate(frame)
	if !ok {
		return "", nil
	}
	kind, _ := update["sessionUpdate"].(string)
	return kind, update
}

func assertNoKnife(t *testing.T, update map[string]any) {
	t.Helper()
	if update["sessionUpdate"] == "tool_call" {
		t.Fatalf("ACP v2 must never open a tool call with tool_call: %v", update)
	}
}

func TestACPV2InitializeNegotiation(t *testing.T) {
	cases := []struct {
		name      string
		version   any
		wantProto float64
		wantV2    bool
	}{
		{name: "explicit v1", version: 1, wantProto: 1},
		{name: "omitted version defaults to v1", version: nil, wantProto: 1},
		{name: "zero defaults to v1", version: 0, wantProto: 1},
		{name: "negative defaults to v1", version: -3, wantProto: 1},
		{name: "v2", version: 2, wantProto: 2, wantV2: true},
		{name: "newer clamps to v2", version: 3, wantProto: 2, wantV2: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			backend := newV2Backend(nil, nil)
			h := startHarness(t, backend)
			params := map[string]any{}
			if tc.version != nil {
				params["protocolVersion"] = tc.version
			}
			h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": params})
			resp := h.readFrame()
			if resp["error"] != nil {
				t.Fatalf("initialize: %v", resp["error"])
			}
			res := resp["result"].(map[string]any)
			if got := res["protocolVersion"].(float64); got != tc.wantProto {
				t.Fatalf("protocolVersion = %v, want %v", got, tc.wantProto)
			}
			if !tc.wantV2 {
				if _, ok := res["agentInfo"].(map[string]any); !ok {
					t.Fatalf("v1 initialize must carry agentInfo: %v", res)
				}
				if _, ok := res["agentCapabilities"].(map[string]any); !ok {
					t.Fatalf("v1 initialize must carry agentCapabilities: %v", res)
				}
				if _, ok := res["info"]; ok {
					t.Fatalf("v1 initialize must not carry v2 info: %v", res)
				}
				return
			}

			// ACP v2 clients detect this agent with `"info" in response`.
			info, ok := res["info"].(map[string]any)
			if !ok || info["name"] != "dura" {
				t.Fatalf("v2 initialize must carry info: %v", res)
			}
			if _, ok := res["agentInfo"]; ok {
				t.Fatalf("v2 initialize must not carry v1 agentInfo: %v", res)
			}
			if auth, ok := res["authMethods"].([]any); !ok || len(auth) != 0 {
				t.Fatalf("authMethods = %v, want empty array", res["authMethods"])
			}
			session := res["capabilities"].(map[string]any)["session"].(map[string]any)
			prompt := session["prompt"].(map[string]any)
			if _, ok := prompt["image"].(map[string]any); !ok {
				t.Fatalf("prompt.image must be a presence object: %v", prompt)
			}
			if _, ok := prompt["embeddedContext"].(map[string]any); !ok {
				t.Fatalf("prompt.embeddedContext must be a presence object: %v", prompt)
			}
			mcp := session["mcp"].(map[string]any)
			for _, transport := range []string{"stdio", "http"} {
				if _, ok := mcp[transport].(map[string]any); !ok {
					t.Fatalf("mcp.%s must be a presence object: %v", transport, mcp)
				}
			}
			for _, capability := range []string{"delete", "additionalDirectories", "fork"} {
				if _, ok := session[capability].(map[string]any); !ok {
					t.Fatalf("session.%s must be a presence object: %v", capability, session)
				}
			}
		})
	}
}

func TestACPV2InitializeCanBeRenegotiated(t *testing.T) {
	backend := newV2Backend(nil, nil)
	h := startHarness(t, backend)

	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	first := h.readFrame()["result"].(map[string]any)
	if _, ok := first["agentInfo"].(map[string]any); !ok {
		t.Fatalf("first handshake must answer v1: %v", first)
	}
	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "initialize", "params": map[string]any{"protocolVersion": 2}})
	second := h.readFrame()["result"].(map[string]any)
	if second["protocolVersion"].(float64) != 2 {
		t.Fatalf("second handshake must renegotiate to v2: %v", second)
	}
	if _, ok := second["info"].(map[string]any); !ok {
		t.Fatalf("second handshake must answer v2: %v", second)
	}
}

func TestACPV2SessionLifecycle(t *testing.T) {
	cmds := []acp.AvailableCommand{
		{Name: "compact", Description: "Compact history"},
		{Name: "context", Description: "Show context"},
	}
	backend := newV2Backend(cmds, nil)
	h := startHarness(t, backend)
	initializeV2(t, h, nil)

	// 1. session/new inlines configOptions (configId) and availableCommands and
	//    never pushes available_commands_update.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp/work", "mcpServers": []any{}}})
	newResp := h.readFrame()
	if newResp["error"] != nil {
		t.Fatalf("session/new: %v", newResp["error"])
	}
	newRes := newResp["result"].(map[string]any)
	sessionID := newRes["sessionId"].(string)
	if _, ok := newRes["modes"]; ok {
		t.Fatalf("v2 session/new must not carry v1 modes: %v", newRes)
	}
	if _, ok := newRes["models"]; ok {
		t.Fatalf("v2 session/new must not carry v1 models: %v", newRes)
	}
	configOptions := newRes["configOptions"].([]any)
	if len(configOptions) < 3 {
		t.Fatalf("expected inline configOptions, got %v", newRes["configOptions"])
	}
	for _, raw := range configOptions {
		option := raw.(map[string]any)
		if _, ok := option["configId"].(string); !ok {
			t.Fatalf("v2 config option must use configId: %v", option)
		}
		if _, ok := option["id"]; ok {
			t.Fatalf("v2 config option must not use v1 id: %v", option)
		}
	}
	commands := newRes["availableCommands"].([]any)
	if len(commands) != len(cmds) {
		t.Fatalf("expected %d inline availableCommands, got %v", len(cmds), newRes["availableCommands"])
	}
	// History the resume below must replay.
	backend.session().messages = []agent.Message{
		{Role: "user", Content: []agent.Block{{Type: "text", Text: "hello"}}},
		{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "hi"}}},
	}
	// The next frame must be the session/list response: no pushed command update.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/list", "params": map[string]any{}})
	if frame := h.readFrame(); frame["id"] == nil {
		t.Fatalf("v2 must not push available_commands_update, got %v", frame)
	}

	// 2. set_config_option answers with the v2 configId list and pushes a v2
	//    config_option_update (never current_mode_update) when the mode changes.
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "session/set_config_option",
		"params": map[string]any{"sessionId": sessionID, "configId": "mode", "type": "id", "value": "readonly"},
	})
	// The handler pushes config_option_update before answering, so collect frames
	// until the response arrives.
	cfgResp, cfgSeen := h.readUntilResponse(4)
	if cfgResp["error"] != nil {
		t.Fatalf("set_config_option: %v", cfgResp["error"])
	}
	for _, raw := range cfgResp["result"].(map[string]any)["configOptions"].([]any) {
		if _, ok := raw.(map[string]any)["configId"].(string); !ok {
			t.Fatalf("v2 set_config_option must answer configId: %v", raw)
		}
	}
	var sawConfigUpdate bool
	for _, frame := range cfgSeen {
		kind, update := h.update(frame)
		if kind == "current_mode_update" {
			t.Fatalf("ACP v2 must not push current_mode_update: %v", update)
		}
		if kind != "config_option_update" {
			continue
		}
		firstOption := update["configOptions"].([]any)[0].(map[string]any)
		if _, ok := firstOption["configId"]; !ok {
			t.Fatalf("v2 config_option_update must use configId: %v", firstOption)
		}
		sawConfigUpdate = true
	}
	if !sawConfigUpdate {
		t.Fatalf("mode switch must push config_option_update, saw %v", cfgSeen)
	}

	// A boolean-typed option value is accepted as a JSON boolean and normalized
	// to its string form.
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "session/set_config_option",
		"params": map[string]any{"sessionId": sessionID, "configId": "thought_level", "type": "boolean", "value": true},
	})
	thoughtResp, _ := h.readUntilResponse(5)
	if thoughtResp["error"] != nil {
		t.Fatalf("boolean-typed option: %v", thoughtResp["error"])
	}
	if backend.session().thinking != "true" {
		t.Fatalf("boolean-typed option value = %q, want %q", backend.session().thinking, "true")
	}

	// 3. session/fork answers with configId options plus inline commands.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 6, "method": "session/fork", "params": map[string]any{"sessionId": sessionID, "cwd": "/tmp/work"}})
	forkResp := h.readFrame()
	if forkResp["error"] != nil {
		t.Fatalf("session/fork: %v", forkResp["error"])
	}
	forkRes := forkResp["result"].(map[string]any)
	if _, ok := forkRes["modes"]; ok {
		t.Fatalf("v2 session/fork must not carry modes: %v", forkRes)
	}
	if _, ok := forkRes["availableCommands"].([]any); !ok {
		t.Fatalf("v2 session/fork must inline availableCommands: %v", forkRes)
	}
	if _, ok := forkRes["configOptions"].([]any)[0].(map[string]any)["configId"]; !ok {
		t.Fatalf("v2 session/fork must answer configId: %v", forkRes["configOptions"])
	}

	// 4. session/load and session/set_mode are gone in ACP v2.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 7, "method": "session/load", "params": map[string]any{"sessionId": sessionID, "cwd": "/tmp/work", "mcpServers": []any{}}})
	if resp := h.readFrame(); resp["error"] == nil || int(resp["error"].(map[string]any)["code"].(float64)) != acp.ErrCodeMethodNotFound {
		t.Fatalf("v2 session/load must be method-not-found, got %v", resp)
	}
	h.send(map[string]any{"jsonrpc": "2.0", "id": 8, "method": "session/set_mode", "params": map[string]any{"sessionId": sessionID, "modeId": "readonly"}})
	if resp := h.readFrame(); resp["error"] == nil || int(resp["error"].(map[string]any)["code"].(float64)) != acp.ErrCodeMethodNotFound {
		t.Fatalf("v2 session/set_mode must be method-not-found, got %v", resp)
	}

	// 5. session/resume with replayFrom replays history, then replay_complete,
	//    then the resume result.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 9, "method": "session/close", "params": map[string]any{"sessionId": sessionID}})
	if resp := h.readFrame(); resp["error"] != nil {
		t.Fatalf("session/close: %v", resp["error"])
	}
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 10, "method": "session/resume",
		"params": map[string]any{"sessionId": sessionID, "cwd": "/tmp/work", "replayFrom": map[string]any{"type": "start"}},
	})
	var (
		replayed []string
		sawDone  bool
	)
	for {
		frame := h.readFrame()
		if frame["id"] != nil {
			if frame["error"] != nil {
				t.Fatalf("session/resume: %v", frame["error"])
			}
			resumeRes := frame["result"].(map[string]any)
			if _, ok := resumeRes["availableCommands"].([]any); !ok {
				t.Fatalf("v2 session/resume must inline availableCommands: %v", resumeRes)
			}
			if _, ok := resumeRes["configOptions"].([]any)[0].(map[string]any)["configId"]; !ok {
				t.Fatalf("v2 session/resume must answer configId: %v", resumeRes["configOptions"])
			}
			break
		}
		kind, update := h.update(frame)
		switch kind {
		case "user_message_chunk", "agent_message_chunk":
			params := frame["params"].(map[string]any)
			if meta, ok := params["_meta"].(map[string]any); !ok || meta["isReplay"] != true {
				t.Fatalf("replayed chunk must carry _meta.isReplay: %v", frame)
			}
			replayed = append(replayed, kind)
		case "replay_complete":
			if update["sessionUpdate"] != "replay_complete" {
				t.Fatalf("unexpected replay marker: %v", update)
			}
			sawDone = true
		}
	}
	if !slices.Equal(replayed, []string{"user_message_chunk", "agent_message_chunk"}) {
		t.Fatalf("replayed chunks = %v", replayed)
	}
	if !sawDone {
		t.Fatal("session/resume with replayFrom must send replay_complete")
	}
}

func TestACPV2PromptStreamsStateToolCallsAndPlan(t *testing.T) {
	preview := planToolPreview(t, codingtools.PlanPreview{Entries: []codingtools.PlanEntry{
		{Content: "read the spec", Priority: "high", Status: "in_progress"},
	}})
	backend := newV2Backend(nil, func(_ context.Context, s *fakeSession, msg agent.Message) error {
		s.messages = append(s.messages, msg)
		s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: "tc-read", ToolName: "read"})
		s.emit(agent.Event{
			Type: agent.EventToolExecutionStart, ToolCallID: "tc-plan", ToolName: "update_plan",
		})
		s.emit(agent.Event{
			Type:        agent.EventToolExecutionEnd,
			ToolCallID:  "tc-plan",
			ToolName:    "update_plan",
			ToolPreview: preview,
			Message:     &agent.Message{Role: "tool", ToolCallID: "tc-plan", Content: []agent.Block{{Type: "text", Text: "ok"}}},
		})
		s.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "end_turn", Usage: &agent.Usage{Input: 100, Output: 40}})
		return nil
	})
	h := startHarness(t, backend)
	initializeV2(t, h, nil)

	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp/work", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)

	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
	})
	// The acknowledgement arrives first and carries the turn's message id.
	promptResp := h.readFrame()
	if promptResp["id"] == nil || promptResp["error"] != nil {
		t.Fatalf("v2 prompt must be acknowledged first: %v", promptResp)
	}
	messageID, ok := promptResp["result"].(map[string]any)["messageId"].(string)
	if !ok || messageID == "" {
		t.Fatalf("v2 prompt result must carry messageId: %v", promptResp["result"])
	}

	var (
		sawEcho, sawRunning, sawIdle bool
		sawToolUpdate, sawPlan       bool
		idle                         map[string]any
	)
	for !sawIdle {
		frame := h.readFrame()
		kind, update := h.update(frame)
		if kind == "" {
			t.Fatalf("unexpected frame before idle: %v", frame)
		}
		assertNoKnife(t, update)
		switch kind {
		case "user_message_chunk":
			if update["messageId"] != messageID {
				t.Fatalf("user echo must carry the acknowledged messageId: %v", update)
			}
			sawEcho = true
		case "state_update":
			switch update["state"] {
			case "running":
				sawRunning = true
				if history, ok := update["background"].([]any); !ok || len(history) != 0 {
					t.Fatalf("running state_update must carry an empty background array: %v", update)
				}
			case "idle":
				sawIdle = true
				idle = update
			}
		case "tool_call_update":
			sawToolUpdate = true
		case "plan_update":
			sawPlan = true
		}
	}
	if !sawEcho || !sawRunning {
		t.Fatalf("missing echo/running frames: echo=%v running=%v", sawEcho, sawRunning)
	}
	if !sawToolUpdate {
		t.Fatal("v2 must stream tool calls as tool_call_update")
	}
	if !sawPlan {
		t.Fatal("v2 must stream plans as plan_update")
	}
	if idle["stopReason"] != "end_turn" {
		t.Fatalf("idle stopReason = %v", idle["stopReason"])
	}
	usage, ok := idle["usage"].(map[string]any)
	if !ok || int(usage["inputTokens"].(float64)) != 100 {
		t.Fatalf("idle usage = %v", idle["usage"])
	}
	if background, ok := idle["background"].([]any); !ok || len(background) != 0 {
		t.Fatalf("idle background must be an empty array: %v", idle)
	}
}

func TestACPV2PromptErrorAndCancelStates(t *testing.T) {
	t.Run("error", func(t *testing.T) {
		backend := newV2Backend(nil, func(_ context.Context, _ *fakeSession, _ agent.Message) error {
			return errors.New("model exploded")
		})
		h := startHarness(t, backend)
		initializeV2(t, h, nil)
		h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
		sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
		h.send(map[string]any{
			"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
			"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
		})
		if resp := h.readFrame(); resp["error"] != nil {
			t.Fatalf("v2 prompt must not fail on a model error: %v", resp["error"])
		}
		for {
			frame := h.readFrame()
			kind, update := h.update(frame)
			if kind != "state_update" || update["state"] != "idle" {
				continue
			}
			if update["stopReason"] != "error" {
				t.Fatalf("stopReason = %v, want error", update["stopReason"])
			}
			rpcErr, ok := update["error"].(map[string]any)
			if !ok || !strings.Contains(rpcErr["message"].(string), "model exploded") {
				t.Fatalf("idle error = %v", update["error"])
			}
			return
		}
	})

	t.Run("cancelled", func(t *testing.T) {
		started := make(chan struct{})
		backend := newV2Backend(nil, func(ctx context.Context, s *fakeSession, _ agent.Message) error {
			close(started)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-s.abortChan:
				return context.Canceled
			}
		})
		h := startHarness(t, backend)
		initializeV2(t, h, nil)
		h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
		sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
		h.send(map[string]any{
			"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
			"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
		})
		var running bool
		for !running {
			frame := h.readFrame()
			if frame["id"] != nil {
				continue
			}
			if kind, update := h.update(frame); kind == "state_update" && update["state"] == "running" {
				running = true
			}
		}
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("prompt did not start")
		}
		h.send(map[string]any{"jsonrpc": "2.0", "method": "session/cancel", "params": map[string]any{"sessionId": sessionID}})
		for {
			frame := h.readFrame()
			kind, update := h.update(frame)
			if kind != "state_update" || update["state"] != "idle" {
				continue
			}
			if update["stopReason"] != "cancelled" {
				t.Fatalf("stopReason = %v, want cancelled", update["stopReason"])
			}
			return
		}
	})
}

func TestACPV2MidRunPromptQueuesFollowUp(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	backend := newV2Backend(nil, func(ctx context.Context, _ *fakeSession, _ agent.Message) error {
		once.Do(func() { close(entered) })
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	h := startHarness(t, backend)
	initializeV2(t, h, nil)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)

	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "first"}}},
	})
	if resp := h.readFrame(); resp["error"] != nil {
		t.Fatalf("first prompt: %v", resp["error"])
	}
	// The turn echoes the input and reports running before it calls the session,
	// and every frame write is unbuffered, so they must be drained here.
	for {
		kind, update := h.update(h.readFrame())
		if kind == "state_update" && update["state"] == "running" {
			break
		}
	}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first prompt did not start")
	}

	// A second prompt while the first runs must be queued, never rejected.
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "second"}}},
	})
	var followUpID string
	for followUpID == "" {
		frame := h.readFrame()
		if frame["id"] != nil {
			if frame["error"] != nil {
				t.Fatalf("mid-run prompt must be queued, got %v", frame["error"])
			}
			followUpID, _ = frame["result"].(map[string]any)["messageId"].(string)
		}
	}
	if followUpID == "" {
		t.Fatal("mid-run prompt must be acknowledged with a messageId")
	}
	// The queued input is echoed back with its own message id.
	for {
		kind, update := h.update(h.readFrame())
		if kind == "user_message_chunk" && update["messageId"] == followUpID {
			break
		}
	}
	if got := backend.session().followUpTexts(); !slices.Equal(got, []string{"second"}) {
		t.Fatalf("follow-up queue = %v", got)
	}
	close(release)
	for {
		kind, update := h.update(h.readFrame())
		if kind == "state_update" && update["state"] == "idle" {
			return
		}
	}
}

func TestACPV2PermissionAndElicitationRequireAction(t *testing.T) {
	form := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"answer": map[string]any{"type": "string"},
		},
	}
	decisions := make(chan acp.PermissionDecision, 1)
	elicited := make(chan acp.ElicitationResult, 1)
	var backend *v2Backend
	backend = newV2Backend(nil, func(ctx context.Context, s *fakeSession, _ agent.Message) error {
		bridge := backend.session().Bridge()
		s.emit(agent.Event{Type: agent.EventMessageEnd, Message: &agent.Message{
			Role:    "assistant",
			Content: []agent.Block{{Type: "tool_call", ID: "tc-write", Name: "write", Arguments: json.RawMessage(`{"path":"original.txt"}`)}},
		}})
		decision, err := bridge.RequestPermission(ctx, acp.PermissionRequest{
			SessionID: s.id, ToolCallID: "tc-write", ToolName: "write", RawInput: json.RawMessage(`{"path":"a.txt"}`),
		})
		if err != nil {
			return err
		}
		decisions <- decision
		result, err := bridge.CreateElicitation(ctx, acp.ElicitationRequest{
			SessionID: s.id, Message: "which answer?", RequestedSchema: form,
		})
		if err != nil {
			return err
		}
		elicited <- result
		return nil
	})
	h := startHarness(t, backend)
	initializeV2(t, h, map[string]any{
		"capabilities": map[string]any{"elicitation": map[string]any{"form": map[string]any{}}},
	})
	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
	})

	// Permission: tool announcement, then requires_action, then the v2 request.
	request, seen := h.readUntilRequest("session/request_permission")
	params := request["params"].(map[string]any)
	subject, ok := params["subject"].(map[string]any)
	if !ok || subject["type"] != "tool_call" {
		t.Fatalf("v2 permission subject = %v", params["subject"])
	}
	toolCall := subject["toolCall"].(map[string]any)
	if toolCall["toolCallId"] != "tc-write" || toolCall["status"] != "pending" {
		t.Fatalf("v2 permission toolCall = %v", toolCall)
	}
	assertEffectiveApprovalInput(t, toolCall)

	var announced, requiresAction bool
	for _, frame := range seen {
		kind, update := h.update(frame)
		if kind == "tool_call_update" && update["toolCallId"] == "tc-write" {
			assertEffectiveApprovalInput(t, update)
			announced = true
		}
		if kind == "state_update" && update["state"] == "requires_action" {
			if !announced {
				t.Fatalf("requires_action must follow the tool announcement: %v", seen)
			}
			requiresAction = true
		}
	}
	if !requiresAction {
		t.Fatalf("permission wait must report requires_action: %v", seen)
	}
	h.respond(request["id"], map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow_once"}})

	// Elicitation: requires_action again, then the form request.
	elicitRequest, seen := h.readUntilRequest("elicitation/create")
	var backToRunning, elicitationAction bool
	for _, frame := range seen {
		kind, update := h.update(frame)
		if kind == "state_update" && update["state"] == "running" {
			backToRunning = true
		}
		if kind == "state_update" && update["state"] == "requires_action" {
			if !backToRunning {
				t.Fatalf("requires_action must follow the resumed running state: %v", seen)
			}
			elicitationAction = true
		}
	}
	if !backToRunning || !elicitationAction {
		t.Fatalf("permission answer must restore running and elicitation must require action: %v", seen)
	}
	h.respond(elicitRequest["id"], map[string]any{"action": "accept", "content": map[string]any{"answer": "yes"}})

	for {
		frame := h.readFrame()
		kind, update := h.update(frame)
		if kind != "state_update" || update["state"] != "idle" {
			continue
		}
		if update["stopReason"] != "end_turn" {
			t.Fatalf("stopReason = %v", update["stopReason"])
		}
		break
	}
	if got := <-decisions; got != acp.PermissionAllowOnce {
		t.Fatalf("decision = %v", got)
	}
	if got := <-elicited; got.Action != "accept" {
		t.Fatalf("elicitation = %v", got)
	}
}

func TestACPV2SubagentUpdatesPrecedeBackground(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	backend := newV2Backend(nil, func(ctx context.Context, _ *fakeSession, _ agent.Message) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	h := startHarness(t, backend)
	initializeV2(t, h, nil)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
	})
	// Drain the echo and the running state update so the turn reaches the
	// session prompt.
	for {
		kind, update := h.update(h.readFrame())
		if kind == "state_update" && update["state"] == "running" {
			break
		}
	}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("prompt did not start")
	}

	session := backend.session().fakeSession
	// Emit from its own goroutine: the lifecycle callback writes frames, and
	// this test goroutine is the only reader.
	go session.emit(agent.Event{
		Type:       agent.EventSubagentStart,
		SubagentID: "sub-1",
		Title:      "explorer sub-1: look around",
		CWD:        "/tmp/work",
	})

	// The subagent must be announced before any background entry names it.
	var (
		seenAnnouncement bool
		sawBackground    bool
	)
	for !sawBackground {
		frame := h.readFrame()
		kind, update := h.update(frame)
		switch kind {
		case "subagent_update":
			if update["sessionId"] != "sub-1" || update["state"].(map[string]any)["state"] != "running" {
				t.Fatalf("unexpected subagent_update: %v", update)
			}
			seenAnnouncement = true
		case "state_update":
			background, _ := update["background"].([]any)
			if len(background) == 0 {
				continue
			}
			if !seenAnnouncement {
				t.Fatalf("background referenced a subagent before announcing it: %v", update)
			}
			item := background[0].(map[string]any)
			if item["type"] != "subagent" || item["sessionId"] != "sub-1" {
				t.Fatalf("background item = %v", item)
			}
			sawBackground = true
		}
	}

	// The foreground finishing must keep the still-running subagent in background.
	close(release)
	for {
		frame := h.readFrame()
		kind, update := h.update(frame)
		if kind != "state_update" || update["state"] != "idle" {
			continue
		}
		background := update["background"].([]any)
		if len(background) != 1 || background[0].(map[string]any)["sessionId"] != "sub-1" {
			t.Fatalf("idle must keep the running subagent in background: %v", update)
		}
		break
	}

	// A subagent finishing after the foreground went idle is still reported.
	go session.emit(agent.Event{
		Type:       agent.EventSubagentEnd,
		SubagentID: "sub-1",
		Title:      "explorer sub-1: look around",
		CWD:        "/tmp/work",
		StopReason: "end_turn",
	})
	var sawEnd, sawCleared bool
	for !sawEnd || !sawCleared {
		frame := h.readFrame()
		kind, update := h.update(frame)
		switch kind {
		case "subagent_update":
			state, _ := update["state"].(map[string]any)
			if update["sessionId"] != "sub-1" || state["state"] != "idle" || state["stopReason"] != "end_turn" {
				t.Fatalf("unexpected subagent_end update: %v", update)
			}
			if update["title"] != "explorer sub-1: look around" || update["cwd"] != "/tmp/work" {
				t.Fatalf("subagent_update must carry title and cwd: %v", update)
			}
			sawEnd = true
		case "state_update":
			if update["state"] != "idle" {
				t.Fatalf("unexpected state after subagent end: %v", update)
			}
			if background := update["background"].([]any); len(background) != 0 {
				t.Fatalf("background must be empty after the subagent ends: %v", update)
			}
			if !sawEnd {
				t.Fatalf("state_update cleared background before subagent_update: %v", update)
			}
			sawCleared = true
		}
	}
}

func TestACPV2DeferredPromptOnErrIdleAndBusyResumeTurn(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var (
		mu      sync.Mutex
		prompts []string
		once    sync.Once
	)
	backend := newV2Backend(nil, func(ctx context.Context, s *fakeSession, msg agent.Message) error {
		text := ""
		if len(msg.Content) > 0 {
			text = msg.Content[0].Text
		}
		mu.Lock()
		prompts = append(prompts, text)
		mu.Unlock()
		if text == "first" {
			once.Do(func() { close(entered) })
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		s.emit(agent.Event{
			Type:    agent.EventMessageEnd,
			Message: &agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "reply:" + text}}},
		})
		s.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "end_turn"})
		return nil
	})
	h := startHarness(t, backend)
	initializeV2(t, h, nil)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
	// Simulate the boundary window where FollowUp reports sdk.ErrIdle.
	backend.session().setFollowUpErr(sdk.ErrIdle)

	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "first"}}},
	})
	if resp := h.readFrame(); resp["error"] != nil {
		t.Fatalf("first prompt: %v", resp["error"])
	}
	for {
		kind, update := h.update(h.readFrame())
		if kind == "state_update" && update["state"] == "running" {
			break
		}
	}
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first prompt did not start")
	}

	// A rejected busy session/resume_turn must return an error without pushing a
	// bogus state_update(idle) while the first turn is still running.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/resume_turn", "params": map[string]any{"sessionId": sessionID}})
	resumeResp, resumeSeen := h.readUntilResponse(4)
	if resumeResp["error"] == nil {
		t.Fatalf("busy session/resume_turn must fail, got %v", resumeResp)
	}
	for _, frame := range resumeSeen {
		if kind, update := h.update(frame); kind == "state_update" {
			t.Fatalf("rejected session/resume_turn must not alter foreground state: %v", update)
		}
	}

	// A mid-run prompt whose FollowUp hits sdk.ErrIdle must still be accepted
	// and driven right after the first prompt finishes.
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "second"}}},
	})
	var secondID string
	for secondID == "" {
		frame := h.readFrame()
		if frame["id"] != nil {
			if frame["error"] != nil {
				t.Fatalf("deferred prompt must succeed, got %v", frame["error"])
			}
			secondID, _ = frame["result"].(map[string]any)["messageId"].(string)
		}
	}
	for {
		kind, update := h.update(h.readFrame())
		if kind == "user_message_chunk" && update["messageId"] == secondID {
			break
		}
	}

	close(release)
	var answers []string
	for {
		frame := h.readFrame()
		kind, update := h.update(frame)
		if kind == "agent_message_chunk" {
			if content, ok := update["content"].(map[string]any); ok {
				if text, ok := content["text"].(string); ok {
					answers = append(answers, text)
				}
			}
		}
		if kind == "state_update" && update["state"] == "idle" {
			if update["stopReason"] != "end_turn" {
				t.Fatalf("idle stopReason = %v, want end_turn", update["stopReason"])
			}
			break
		}
	}
	if !slices.Equal(answers, []string{"reply:first", "reply:second"}) {
		t.Fatalf("answers = %v, want [reply:first reply:second]", answers)
	}
	mu.Lock()
	gotPrompts := append([]string(nil), prompts...)
	mu.Unlock()
	if !slices.Equal(gotPrompts, []string{"first", "second"}) {
		t.Fatalf("prompts = %v, want [first second]", gotPrompts)
	}
}

func TestACPV2ResumeHandsOffAcknowledgedDeferredPrompt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
	}{
		{name: "resume completes"},
		{name: "explicit cancel", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			entered, release := make(chan struct{}), make(chan struct{})
			prompts := make(chan string, 4)
			backend := newV2Backend(nil, func(_ context.Context, s *fakeSession, msg agent.Message) error {
				prompts <- msg.Content[0].Text
				s.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "end_turn"})
				return nil
			})
			h := startHarness(t, backend)
			initializeV2(t, h, nil)
			h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": t.TempDir()}})
			sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
			session := backend.session()
			session.setFollowUpErr(sdk.ErrIdle)
			session.mu.Lock()
			session.onResume = func(ctx context.Context) error {
				close(entered)
				select {
				case <-release:
					return ctx.Err()
				case <-time.After(3 * time.Second):
					return context.DeadlineExceeded
				}
			}
			session.mu.Unlock()

			params := map[string]any{"sessionId": sessionID}
			h.send(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/resume_turn", "params": params})
			if kind, update := h.update(h.readFrame()); kind != "state_update" || update["state"] != "running" {
				t.Fatalf("resume foreground = %s %v", kind, update)
			}
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("resume did not enter")
			}
			prompt := func(id int, input string) map[string]any {
				t.Helper()
				h.send(map[string]any{"jsonrpc": "2.0", "id": id, "method": "session/prompt",
					"params": map[string]any{"sessionId": sessionID, "prompt": []map[string]string{{"type": "text", "text": input}}}})
				response, _ := h.readUntilResponse(id)
				result, _ := response["result"].(map[string]any)
				if result["messageId"] == nil {
					t.Fatalf("prompt acknowledgment: %v", response)
				}
				return result
			}
			ack := prompt(4, "deferred")
			if kind, update := h.update(h.readFrame()); kind != "user_message_chunk" || update["messageId"] != ack["messageId"] {
				t.Fatalf("deferred input echo = %s %v", kind, update)
			}
			if tc.cancel {
				h.send(map[string]any{"jsonrpc": "2.0", "id": 5, "method": "session/cancel", "params": params})
				h.readUntilResponse(5)
			}
			close(release)
			resume, _ := h.readUntilResponse(3)
			result, _ := resume["result"].(map[string]any)
			if tc.cancel {
				if result["stopReason"] != "cancelled" {
					t.Fatalf("cancelled resume result: %v", resume)
				}
			} else {
				if result["stopReason"] != "end_turn" {
					t.Fatalf("resume result: %v", resume)
				}
				for {
					if kind, update := h.update(h.readFrame()); kind == "state_update" && update["state"] == "idle" {
						break
					}
				}
				if got := <-prompts; got != "deferred" {
					t.Fatalf("ran %q, want deferred", got)
				}
			}

			// A fresh prompt provides a fence against a stray or duplicate run.
			prompt(6, "fresh")
			for {
				if kind, update := h.update(h.readFrame()); kind == "state_update" && update["state"] == "idle" {
					break
				}
			}
			if got := <-prompts; got != "fresh" || len(prompts) != 0 {
				t.Fatalf("ran %q with %d extra prompts, want only fresh", got, len(prompts))
			}
		})
	}
}
