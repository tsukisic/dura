package acp_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
)

type fakeSession struct {
	id       string
	cwd      string
	model    string
	thinking string
	mode     string
	messages []agent.Message

	mu        sync.Mutex
	subs      map[int]func(agent.Event)
	nextSub   int
	closed    bool
	aborted   bool
	onPrompt  func(ctx context.Context, s *fakeSession, msg agent.Message) error
	abortChan chan struct{}
}

func newFakeSession(id, cwd string) *fakeSession {
	return &fakeSession{
		id:        id,
		cwd:       cwd,
		model:     "magpie/group/ds-flash",
		thinking:  "default",
		mode:      "host",
		subs:      make(map[int]func(agent.Event)),
		abortChan: make(chan struct{}),
	}
}

func (s *fakeSession) ID() string                { return s.id }
func (s *fakeSession) CWD() string               { return s.cwd }
func (s *fakeSession) Messages() []agent.Message { return append([]agent.Message(nil), s.messages...) }

func (s *fakeSession) emit(ev agent.Event) {
	s.mu.Lock()
	cbs := make([]func(agent.Event), 0, len(s.subs))
	for _, cb := range s.subs {
		cbs = append(cbs, cb)
	}
	s.mu.Unlock()
	for _, cb := range cbs {
		cb(ev)
	}
}

func (s *fakeSession) Snapshot() acp.SessionSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return acp.SessionSnapshot{
		ContextWindow: 100000,
		Modes: &acp.SessionModeState{
			CurrentModeID: s.mode,
			AvailableModes: []acp.SessionMode{
				{ID: "host", Name: "Host"},
				{ID: "readonly", Name: "Read-only"},
			},
		},
		Models: &acp.SessionModelState{
			CurrentModelID: s.model,
			AvailableModels: []acp.ModelInfo{
				{ModelID: "magpie/group/ds-flash", Name: "ds-flash"},
				{ModelID: "magpie/codex/gpt-6.2-sol", Name: "gpt-6.2-sol"},
			},
		},
		ConfigOptions: []acp.SessionConfigOption{
			{
				ID: "model", Name: "Model", Category: "model", Type: "select", CurrentValue: s.model,
				Options: []acp.SessionConfigSelectOption{
					{Value: "magpie/group/ds-flash", Name: "ds-flash"},
					{Value: "magpie/codex/gpt-6.2-sol", Name: "gpt-6.2-sol"},
				},
			},
			{
				ID: "thought_level", Name: "Thinking", Category: "thought_level", Type: "select", CurrentValue: s.thinking,
				Options: []acp.SessionConfigSelectOption{
					{Value: "default", Name: "Default"},
					{Value: "low", Name: "low"},
					{Value: "high", Name: "high"},
				},
			},
			{
				ID: "mode", Name: "Execution mode", Category: "mode", Type: "select", CurrentValue: s.mode,
				Options: []acp.SessionConfigSelectOption{
					{Value: "host", Name: "Host"},
					{Value: "readonly", Name: "Read-only"},
				},
			},
		},
	}
}

func (s *fakeSession) SetModel(_ context.Context, modelID string) (acp.SessionSnapshot, error) {
	s.mu.Lock()
	s.model = modelID
	s.mu.Unlock()
	return s.Snapshot(), nil
}

func (s *fakeSession) SetThinking(_ context.Context, level string) (acp.SessionSnapshot, error) {
	s.mu.Lock()
	s.thinking = level
	s.mu.Unlock()
	return s.Snapshot(), nil
}

func (s *fakeSession) SetMode(_ context.Context, modeID string) (acp.SessionSnapshot, error) {
	s.mu.Lock()
	s.mode = modeID
	s.mu.Unlock()
	return s.Snapshot(), nil
}

func (s *fakeSession) Prompt(ctx context.Context, msg agent.Message) error {
	if s.onPrompt != nil {
		return s.onPrompt(ctx, s, msg)
	}
	return nil
}

func (s *fakeSession) Abort() {
	s.mu.Lock()
	if !s.aborted {
		s.aborted = true
		close(s.abortChan)
	}
	s.mu.Unlock()
}

func (s *fakeSession) Subscribe(fn func(agent.Event)) func() {
	s.mu.Lock()
	id := s.nextSub
	s.nextSub++
	s.subs[id] = fn
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		delete(s.subs, id)
		s.mu.Unlock()
	}
}

func (s *fakeSession) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

type fakeBackend struct {
	mu       sync.Mutex
	sessions map[string]*fakeSession
	deleted  map[string]bool
	onPrompt func(ctx context.Context, s *fakeSession, msg agent.Message) error
}

func newFakeBackend(onPrompt func(ctx context.Context, s *fakeSession, msg agent.Message) error) *fakeBackend {
	return &fakeBackend{
		sessions: make(map[string]*fakeSession),
		deleted:  make(map[string]bool),
		onPrompt: onPrompt,
	}
}

func (b *fakeBackend) AgentInfo() acp.Implementation {
	return acp.Implementation{Name: "dura", Title: "Dura", Version: "test-1.0"}
}

func (b *fakeBackend) CreateSession(_ context.Context, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := "sess-1"
	if _, exists := b.sessions[id]; exists {
		id = "sess-2"
	}
	s := newFakeSession(id, req.CWD)
	s.onPrompt = b.onPrompt
	b.sessions[id] = s
	return s, nil
}

func (b *fakeBackend) OpenSession(_ context.Context, req acp.OpenSessionRequest) (acp.SessionHandle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s, ok := b.sessions[req.SessionID]
	if !ok || b.deleted[req.SessionID] {
		return nil, acp.ErrSessionNotFound
	}
	return s, nil
}

func (b *fakeBackend) ListSessions(_ context.Context, cwd string) ([]acp.SessionInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []acp.SessionInfo
	for id, s := range b.sessions {
		if b.deleted[id] {
			continue
		}
		if cwd != "" && s.cwd != cwd {
			continue
		}
		out = append(out, acp.SessionInfo{SessionID: id, CWD: s.cwd, Title: "Test Session"})
	}
	return out, nil
}

func (b *fakeBackend) DeleteSession(_ context.Context, sessionID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.sessions[sessionID]; !ok {
		return acp.ErrSessionNotFound
	}
	b.deleted[sessionID] = true
	return nil
}

type rpcHarness struct {
	t      *testing.T
	inW    *io.PipeWriter
	outR   *bufio.Scanner
	cancel context.CancelFunc
	done   chan error
	stderr bytes.Buffer
}

func startHarness(t *testing.T, backend acp.Backend) *rpcHarness {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	h := &rpcHarness{
		t:      t,
		inW:    inW,
		outR:   bufio.NewScanner(outR),
		cancel: cancel,
		done:   make(chan error, 1),
	}
	h.outR.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	srv := acp.NewServer(backend, inR, outW, &h.stderr)
	go func() {
		err := srv.Serve(ctx)
		_ = outW.Close()
		h.done <- err
	}()
	t.Cleanup(func() {
		_ = inW.Close()
		cancel()
		select {
		case <-h.done:
		case <-time.After(3 * time.Second):
			t.Errorf("server did not shut down in time")
		}
	})
	return h
}

func (h *rpcHarness) send(v any) {
	h.t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		h.t.Fatalf("marshal request: %v", err)
	}
	data = append(data, '\n')
	if _, err := h.inW.Write(data); err != nil {
		h.t.Fatalf("write request: %v", err)
	}
}

func (h *rpcHarness) readFrame() map[string]any {
	h.t.Helper()
	ch := make(chan string, 1)
	go func() {
		if h.outR.Scan() {
			ch <- h.outR.Text()
		} else {
			close(ch)
		}
	}()
	select {
	case line, ok := <-ch:
		if !ok {
			h.t.Fatalf("unexpected EOF reading frame (err=%v, stderr=%s)", h.outR.Err(), h.stderr.String())
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			h.t.Fatalf("invalid json frame %q: %v", line, err)
		}
		return m
	case <-time.After(5 * time.Second):
		h.t.Fatalf("timed out waiting for frame (stderr=%s)", h.stderr.String())
		return nil
	}
}

func TestACPInitializePromptStreamAndConfig(t *testing.T) {
	backend := newFakeBackend(func(ctx context.Context, s *fakeSession, msg agent.Message) error {
		s.messages = append(s.messages, msg)
		s.emit(agent.Event{Type: agent.EventMessageStart})
		s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "thinking", Text: "plan..."}})
		s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "Hello "}})
		s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "world"}})
		s.emit(agent.Event{
			Type: agent.EventMessageEnd,
			Message: &agent.Message{
				Role: "assistant",
				Content: []agent.Block{
					{Type: "thinking", Text: "plan..."},
					{Type: "text", Text: "Hello world"},
					{Type: "tool_call", ID: "tc1", Name: "read", Arguments: json.RawMessage(`{"path":"README.md"}`)},
				},
			},
		})
		s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: "tc1", ToolName: "read"})
		s.emit(agent.Event{Type: agent.EventToolExecutionDelta, ToolCallID: "tc1", ToolName: "read", Output: "line1\n"})
		s.emit(agent.ToolEndEvent("e1", "read", agent.Message{
			Role: "tool", ToolCallID: "tc1", Content: []agent.Block{{Type: "text", Text: "line1\nline2"}},
		}))
		s.emit(agent.Event{
			Type:       agent.EventTurnEnd,
			StopReason: "end_turn",
			Usage:      &agent.Usage{Input: 100, Output: 40, CacheRead: 20},
		})
		s.messages = append(s.messages, agent.Message{
			Role: "assistant", Content: []agent.Block{{Type: "text", Text: "Hello world"}},
		})
		return nil
	})
	h := startHarness(t, backend)

	// 1. Negotiating initialize (client sends v2 shape, server responds v1).
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{
			"protocolVersion":    2,
			"info":               map[string]any{"name": "t3-code", "version": "1.0"},
			"clientCapabilities": map[string]any{},
		},
	})
	initResp := h.readFrame()
	res := initResp["result"].(map[string]any)
	if int(res["protocolVersion"].(float64)) != 1 {
		t.Fatalf("expected protocolVersion 1, got %v", res["protocolVersion"])
	}
	if _, hasV2Info := res["info"]; hasV2Info {
		t.Fatalf("v1 initialize response must not include v2 'info' field")
	}
	agentInfo := res["agentInfo"].(map[string]any)
	if agentInfo["name"] != "dura" {
		t.Fatalf("unexpected agentInfo: %v", agentInfo)
	}

	// 2. session/new
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/new",
		"params": map[string]any{"cwd": "/tmp/work", "mcpServers": []any{}},
	})
	newResp := h.readFrame()
	newRes := newResp["result"].(map[string]any)
	sessionID := newRes["sessionId"].(string)
	if sessionID != "sess-1" {
		t.Fatalf("expected sess-1, got %s", sessionID)
	}
	if _, ok := newRes["models"].(map[string]any); !ok {
		t.Fatalf("expected models state in session/new")
	}
	if cfgOpts, ok := newRes["configOptions"].([]any); !ok || len(cfgOpts) < 3 {
		t.Fatalf("expected 3 configOptions, got %v", newRes["configOptions"])
	}

	// 3. session/set_config_option (thought_level & mode)
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/set_config_option",
		"params": map[string]any{"sessionId": sessionID, "configId": "thought_level", "value": "high"},
	})
	cfgResp := h.readFrame()
	if cfgResp["error"] != nil {
		t.Fatalf("set_config_option failed: %v", cfgResp["error"])
	}

	// 4. session/prompt and verify streamed notifications without text duplication.
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "session/prompt",
		"params": map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "Hi"}},
		},
	})
	var updates []string
	var textBuf strings.Builder
	var promptResp map[string]any
	for {
		frame := h.readFrame()
		if frame["id"] != nil {
			promptResp = frame
			break
		}
		if frame["method"] == "session/update" {
			params := frame["params"].(map[string]any)
			upd := params["update"].(map[string]any)
			kind := upd["sessionUpdate"].(string)
			updates = append(updates, kind)
			if kind == "agent_message_chunk" {
				c := upd["content"].(map[string]any)
				textBuf.WriteString(c["text"].(string))
			}
		}
	}
	if textBuf.String() != "Hello world" {
		t.Fatalf("expected streamed text 'Hello world' without duplication, got %q", textBuf.String())
	}
	pRes := promptResp["result"].(map[string]any)
	if pRes["stopReason"] != "end_turn" {
		t.Fatalf("expected end_turn, got %v", pRes["stopReason"])
	}
	usage := pRes["usage"].(map[string]any)
	if int(usage["inputTokens"].(float64)) != 100 || int(usage["outputTokens"].(float64)) != 40 || int(usage["totalTokens"].(float64)) != 160 {
		t.Fatalf("unexpected usage: %v", usage)
	}
	wantKinds := []string{"agent_thought_chunk", "agent_message_chunk", "tool_call", "tool_call_update", "usage_update"}
	for _, want := range wantKinds {
		found := false
		for _, got := range updates {
			if got == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing sessionUpdate %q in %v", want, updates)
		}
	}

	// 5. session/close then session/load replays history with _meta.isReplay=true.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 5, "method": "session/close", "params": map[string]any{"sessionId": sessionID}})
	_ = h.readFrame()

	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 6, "method": "session/load",
		"params": map[string]any{"sessionId": sessionID, "cwd": "/tmp/work", "mcpServers": []any{}},
	})
	replayCount := 0
	for {
		frame := h.readFrame()
		if frame["id"] != nil {
			if frame["error"] != nil {
				t.Fatalf("session/load failed: %v", frame["error"])
			}
			break
		}
		params := frame["params"].(map[string]any)
		meta := params["_meta"].(map[string]any)
		if meta["isReplay"] != true {
			t.Fatalf("expected isReplay=true on load replay, got %v", meta)
		}
		replayCount++
	}
	if replayCount != 2 {
		t.Fatalf("expected 2 replayed chunks (user+assistant), got %d", replayCount)
	}

	// 6. session/delete
	h.send(map[string]any{"jsonrpc": "2.0", "id": 7, "method": "session/delete", "params": map[string]any{"sessionId": sessionID}})
	delResp := h.readFrame()
	if delResp["error"] != nil {
		t.Fatalf("session/delete failed: %v", delResp["error"])
	}
}

func TestACPSessionCancelReturnsCancelledStopReason(t *testing.T) {
	started := make(chan struct{})
	backend := newFakeBackend(func(ctx context.Context, s *fakeSession, _ agent.Message) error {
		close(started)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.abortChan:
			return context.Canceled
		}
	})
	h := startHarness(t, backend)

	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)

	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "block"}}},
	})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("prompt did not start")
	}

	// Send notification (no id) while prompt is running.
	h.send(map[string]any{
		"jsonrpc": "2.0", "method": "session/cancel",
		"params": map[string]any{"sessionId": sessionID},
	})

	resp := h.readFrame()
	if resp["error"] != nil {
		t.Fatalf("cancelled prompt must return stopReason=cancelled, not RPC error: %v", resp["error"])
	}
	if resp["result"].(map[string]any)["stopReason"] != "cancelled" {
		t.Fatalf("expected stopReason=cancelled, got %v", resp["result"])
	}
}

type slashFakeSession struct {
	*fakeSession
	cmds      []acp.AvailableCommand
	onCommand func(ctx context.Context, cmdLine string) (acp.SlashCommandResult, bool, error)
}

func (s *slashFakeSession) AvailableCommands() []acp.AvailableCommand {
	return s.cmds
}

func (s *slashFakeSession) ExecuteSlashCommand(ctx context.Context, cmdLine string) (acp.SlashCommandResult, bool, error) {
	if s.onCommand != nil {
		return s.onCommand(ctx, cmdLine)
	}
	return acp.SlashCommandResult{}, false, nil
}

type slashFakeBackend struct {
	*fakeBackend
	cmds      []acp.AvailableCommand
	onCommand func(ctx context.Context, s *slashFakeSession, cmdLine string) (acp.SlashCommandResult, bool, error)
}

func (b *slashFakeBackend) wrap(fs *fakeSession) *slashFakeSession {
	ss := &slashFakeSession{fakeSession: fs, cmds: b.cmds}
	ss.onCommand = func(ctx context.Context, cmdLine string) (acp.SlashCommandResult, bool, error) {
		return b.onCommand(ctx, ss, cmdLine)
	}
	return ss
}

func (b *slashFakeBackend) CreateSession(ctx context.Context, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	h, err := b.fakeBackend.CreateSession(ctx, req)
	if err != nil {
		return nil, err
	}
	return b.wrap(h.(*fakeSession)), nil
}

func (b *slashFakeBackend) OpenSession(ctx context.Context, req acp.OpenSessionRequest) (acp.SessionHandle, error) {
	h, err := b.fakeBackend.OpenSession(ctx, req)
	if err != nil {
		return nil, err
	}
	return b.wrap(h.(*fakeSession)), nil
}

func TestACPSlashCommandsAdvertiseInterceptAndFallthrough(t *testing.T) {
	var (
		mu          sync.Mutex
		promptCalls []string
	)
	cmds := []acp.AvailableCommand{
		{Name: "mode", Description: "Switch policy", Input: &acp.AvailableCommandInput{Hint: "[read-only]"}},
		{Name: "context", Description: "Show context"},
	}
	base := newFakeBackend(func(_ context.Context, s *fakeSession, msg agent.Message) error {
		mu.Lock()
		promptCalls = append(promptCalls, msg.Content[0].Text)
		mu.Unlock()
		s.emit(agent.Event{Type: agent.EventMessageStart})
		s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &agent.Block{Type: "text", Text: "model:" + msg.Content[0].Text}})
		s.emit(agent.Event{Type: agent.EventMessageEnd, Message: &agent.Message{
			Role:    "assistant",
			Content: []agent.Block{{Type: "text", Text: "model:" + msg.Content[0].Text}},
		}, StopReason: "stop"})
		return nil
	})
	backend := &slashFakeBackend{
		fakeBackend: base,
		cmds:        cmds,
		onCommand: func(_ context.Context, s *slashFakeSession, cmdLine string) (acp.SlashCommandResult, bool, error) {
			switch cmdLine {
			case "/mode read-only":
				s.mode = "read-only"
				snap := s.Snapshot()
				return acp.SlashCommandResult{Text: "mode switched", Snapshot: &snap}, true, nil
			case "/context":
				return acp.SlashCommandResult{Text: "ctx ok"}, true, nil
			default:
				return acp.SlashCommandResult{}, false, nil
			}
		},
	}

	h := startHarness(t, backend)

	assertCommandsUpdate := func(wantSessionID string) {
		t.Helper()
		notif := h.readFrame()
		if notif["method"] != "session/update" {
			t.Fatalf("expected session/update notification after response, got %v", notif)
		}
		params := notif["params"].(map[string]any)
		if params["sessionId"] != wantSessionID {
			t.Fatalf("available_commands_update sessionId = %v, want %q", params["sessionId"], wantSessionID)
		}
		upd := params["update"].(map[string]any)
		if upd["sessionUpdate"] != "available_commands_update" {
			t.Fatalf("expected available_commands_update, got %v", upd["sessionUpdate"])
		}
		gotCmds := upd["availableCommands"].([]any)
		if len(gotCmds) != 2 {
			t.Fatalf("expected 2 advertised commands, got %v", gotCmds)
		}
	}

	// 1. session/new -> RPC response FIRST, then available_commands_update!
	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	newResp := h.readFrame()
	if newResp["id"] == nil || newResp["error"] != nil {
		t.Fatalf("session/new response must arrive first without error, got %v", newResp)
	}
	sessionID := newResp["result"].(map[string]any)["sessionId"].(string)
	assertCommandsUpdate(sessionID)

	// 2. Intercept /mode read-only -> streams agent_message_chunk, current_mode_update, config_option_update, stopReason=end_turn, NO Prompt call.
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "  /mode read-only  "}},
		},
	})
	var sawChunk, sawModeUpd, sawCfgUpd bool
	var cmdResp map[string]any
	for {
		f := h.readFrame()
		if f["id"] != nil {
			cmdResp = f
			break
		}
		upd := f["params"].(map[string]any)["update"].(map[string]any)
		switch upd["sessionUpdate"] {
		case "agent_message_chunk":
			if upd["content"].(map[string]any)["text"] == "mode switched" {
				sawChunk = true
			}
		case "current_mode_update":
			if upd["currentModeId"] == "read-only" {
				sawModeUpd = true
			}
		case "config_option_update":
			sawCfgUpd = true
		}
	}
	if cmdResp["error"] != nil || cmdResp["result"].(map[string]any)["stopReason"] != "end_turn" {
		t.Fatalf("unexpected /mode response: %v", cmdResp)
	}
	if !sawChunk || !sawModeUpd || !sawCfgUpd {
		t.Fatalf("missing updates: chunk=%v mode=%v cfg=%v", sawChunk, sawModeUpd, sawCfgUpd)
	}
	mu.Lock()
	if len(promptCalls) != 0 {
		t.Fatalf("intercepted slash command must not invoke Prompt, got %v", promptCalls)
	}
	mu.Unlock()

	// 3. Unrecognized leading '/' path falls through to Prompt!
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
		"params": map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "/Users/demo/main.go"}},
		},
	})
	for {
		f := h.readFrame()
		if f["id"] != nil {
			if f["error"] != nil {
				t.Fatalf("fallthrough prompt error: %v", f["error"])
			}
			break
		}
	}
	mu.Lock()
	if len(promptCalls) != 1 || promptCalls[0] != "/Users/demo/main.go" {
		t.Fatalf("expected fallthrough Prompt call for /Users/demo/main.go, got %v", promptCalls)
	}
	mu.Unlock()

	// 4. Close and verify session/load & session/resume both emit available_commands_update AFTER their responses.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "session/close", "params": map[string]any{"sessionId": sessionID}})
	_ = h.readFrame()

	h.send(map[string]any{"jsonrpc": "2.0", "id": 5, "method": "session/load", "params": map[string]any{"sessionId": sessionID, "cwd": "/tmp", "mcpServers": []any{}}})
	loadResp := h.readFrame()
	if loadResp["id"] == nil || loadResp["error"] != nil {
		t.Fatalf("session/load response failed: %v", loadResp)
	}
	assertCommandsUpdate(sessionID)

	h.send(map[string]any{"jsonrpc": "2.0", "id": 6, "method": "session/close", "params": map[string]any{"sessionId": sessionID}})
	_ = h.readFrame()

	h.send(map[string]any{"jsonrpc": "2.0", "id": 7, "method": "session/resume", "params": map[string]any{"sessionId": sessionID, "cwd": "/tmp"}})
	resResp := h.readFrame()
	if resResp["id"] == nil || resResp["error"] != nil {
		t.Fatalf("session/resume response failed: %v", resResp)
	}
	assertCommandsUpdate(sessionID)
}

func TestACPSlashCommandCancelReturnsCancelledStopReason(t *testing.T) {
	started := make(chan struct{})
	base := newFakeBackend(nil)
	backend := &slashFakeBackend{
		fakeBackend: base,
		cmds:        []acp.AvailableCommand{{Name: "recall", Description: "Recall memory"}},
		onCommand: func(ctx context.Context, _ *slashFakeSession, _ string) (acp.SlashCommandResult, bool, error) {
			close(started)
			<-ctx.Done()
			return acp.SlashCommandResult{}, true, ctx.Err()
		},
	}
	h := startHarness(t, backend)

	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
	_ = h.readFrame() // available_commands_update

	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{
			"sessionId": sessionID,
			"prompt":    []any{map[string]any{"type": "text", "text": "/recall slow query"}},
		},
	})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("slash command did not start")
	}

	h.send(map[string]any{
		"jsonrpc": "2.0", "method": "session/cancel",
		"params": map[string]any{"sessionId": sessionID},
	})
	resp := h.readFrame()
	if resp["error"] != nil {
		t.Fatalf("cancelled slash command must return stopReason=cancelled, got %v", resp)
	}
	if resp["result"].(map[string]any)["stopReason"] != "cancelled" {
		t.Fatalf("expected stopReason=cancelled, got %v", resp["result"])
	}
}
