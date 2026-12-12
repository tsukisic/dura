package acp_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
)

type fakeSession struct {
	id       string
	cwd      string
	model    string
	thinking string
	mode     string
	messages []agent.Message
	costUSD  *float64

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
		ContextWindow:  100000,
		SessionCostUSD: s.costUSD,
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

	// 1. Negotiating initialize (v1 client, server responds with the v1 shape).
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{
			"protocolVersion":    1,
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

// forkFakeBackend adds session/fork to the fake backend: a fork copies the
// source history into a brand new session handle.
type forkFakeBackend struct {
	*slashFakeBackend
	forkSeq int
}

func (b *forkFakeBackend) ForkSession(_ context.Context, req acp.ForkSessionRequest) (acp.SessionHandle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	source, ok := b.sessions[req.SessionID]
	if !ok || b.deleted[req.SessionID] {
		return nil, acp.ErrSessionNotFound
	}
	b.forkSeq++
	id := fmt.Sprintf("fork-%d", b.forkSeq)
	forked := newFakeSession(id, req.CWD)
	forked.model = source.model
	forked.messages = append([]agent.Message(nil), source.messages...)
	forked.onPrompt = b.onPrompt
	b.sessions[id] = forked
	return b.wrap(forked), nil
}

func TestACPSessionForkCapabilityForkAndPrompt(t *testing.T) {
	base := newFakeBackend(func(_ context.Context, s *fakeSession, msg agent.Message) error {
		s.messages = append(s.messages, msg)
		s.emit(agent.Event{Type: agent.EventMessageStart})
		s.emit(agent.Event{
			Type:    agent.EventMessageEnd,
			Message: &agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "echo:" + msg.Content[0].Text}}},
		})
		return nil
	})
	backend := &forkFakeBackend{
		slashFakeBackend: &slashFakeBackend{
			fakeBackend: base,
			cmds:        []acp.AvailableCommand{{Name: "mode", Description: "Switch policy"}},
		},
		forkSeq: 1,
	}
	h := startHarness(t, backend)

	// A backend without ForkSessionController must not advertise the capability.
	plain := startHarness(t, newFakeBackend(nil))
	plain.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	plainInit := plain.readFrame()["result"].(map[string]any)
	plainSessionCaps := plainInit["agentCapabilities"].(map[string]any)["sessionCapabilities"].(map[string]any)
	if _, ok := plainSessionCaps["fork"]; ok {
		t.Fatalf("backend without ForkSessionController must not advertise fork: %v", plainSessionCaps)
	}

	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1}})
	initResult := h.readFrame()["result"].(map[string]any)
	sessionCaps := initResult["agentCapabilities"].(map[string]any)["sessionCapabilities"].(map[string]any)
	if _, ok := sessionCaps["fork"]; !ok {
		t.Fatalf("expected sessionCapabilities.fork, got %v", sessionCaps)
	}

	sourceID := backend.fakeBackendCreateSession(t, h)

	h.send(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/fork", "params": map[string]any{"sessionId": sourceID, "cwd": "/tmp/work"}})
	forkResp := h.readFrame()
	if forkResp["error"] != nil {
		t.Fatalf("session/fork failed: %v", forkResp["error"])
	}
	forkedID := forkResp["result"].(map[string]any)["sessionId"].(string)
	if forkedID == sourceID || forkedID == "" {
		t.Fatalf("expected a new session id, got %q (source %q)", forkedID, sourceID)
	}
	if _, ok := forkResp["result"].(map[string]any)["models"].(map[string]any); !ok {
		t.Fatalf("expected models in session/fork result: %v", forkResp["result"])
	}

	// The forked session must advertise its own slash commands.
	notif := h.readFrame()
	params := notif["params"].(map[string]any)
	if params["sessionId"] != forkedID {
		t.Fatalf("available_commands_update sessionId = %v, want %q", params["sessionId"], forkedID)
	}
	if kind := params["update"].(map[string]any)["sessionUpdate"]; kind != "available_commands_update" {
		t.Fatalf("expected available_commands_update, got %v", kind)
	}

	// The forked session is immediately usable for session/prompt.
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "session/prompt",
		"params": map[string]any{"sessionId": forkedID, "prompt": []any{map[string]any{"type": "text", "text": "forked turn"}}},
	})
	var streamed strings.Builder
	for {
		frame := h.readFrame()
		if frame["id"] != nil {
			if frame["error"] != nil {
				t.Fatalf("prompt on forked session failed: %v", frame["error"])
			}
			if frame["result"].(map[string]any)["stopReason"] != "end_turn" {
				t.Fatalf("expected end_turn, got %v", frame["result"])
			}
			break
		}
		upd := frame["params"].(map[string]any)["update"].(map[string]any)
		if upd["sessionUpdate"] == "agent_message_chunk" {
			streamed.WriteString(upd["content"].(map[string]any)["text"].(string))
		}
	}
	if streamed.String() != "echo:forked turn" {
		t.Fatalf("forked session stream = %q", streamed.String())
	}

	// An unknown source session is a resource-not-found error.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 5, "method": "session/fork", "params": map[string]any{"sessionId": "missing"}})
	errResp := h.readFrame()
	errObj, ok := errResp["error"].(map[string]any)
	if !ok || int(errObj["code"].(float64)) != acp.ErrCodeResourceNotFound {
		t.Fatalf("expected resource-not-found for unknown source, got %v", errResp)
	}

	// A missing sessionId is an invalid-params error.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 6, "method": "session/fork", "params": map[string]any{}})
	errResp = h.readFrame()
	errObj, ok = errResp["error"].(map[string]any)
	if !ok || int(errObj["code"].(float64)) != acp.ErrCodeInvalidParams {
		t.Fatalf("expected invalid-params for empty sessionId, got %v", errResp)
	}
}

func (b *forkFakeBackend) fakeBackendCreateSession(t *testing.T, h *rpcHarness) string {
	t.Helper()
	h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp/work", "mcpServers": []any{}}})
	resp := h.readFrame()
	if resp["error"] != nil {
		t.Fatalf("session/new failed: %v", resp["error"])
	}
	sessionID := resp["result"].(map[string]any)["sessionId"].(string)
	if notif := h.readFrame(); notif["method"] != "session/update" {
		t.Fatalf("expected available_commands_update after session/new, got %v", notif)
	}
	return sessionID
}

func TestACPCompactionUpdateNotifications(t *testing.T) {
	backend := newFakeBackend(func(_ context.Context, s *fakeSession, msg agent.Message) error {
		text := msg.Content[0].Text
		switch text {
		case "complete":
			s.emit(agent.Event{Type: agent.EventCompactionStart, Reason: "manual"})
			s.emit(agent.Event{
				Type:   agent.EventCompactionEnd,
				Reason: "manual",
				Message: &agent.Message{Role: "user", Content: []agent.Block{
					{Type: "text", Text: "summary of earlier conversation"},
				}},
			})
		case "fail":
			s.emit(agent.Event{Type: agent.EventCompactionStart, Reason: "manual"})
			s.emit(agent.Event{Type: agent.EventCompactionEnd, Reason: "manual", Error: "summarizer exploded"})
		case "cancel":
			s.emit(agent.Event{Type: agent.EventCompactionStart, Reason: "manual", Background: true})
			s.emit(agent.Event{Type: agent.EventCompactionEnd, Reason: "manual", Background: true, Aborted: true, Error: "context canceled"})
		}
		return nil
	})
	h := startHarness(t, backend)

	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp/work", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)

	runPrompt := func(id int, text string) []map[string]any {
		t.Helper()
		h.send(map[string]any{
			"jsonrpc": "2.0", "id": id, "method": "session/prompt",
			"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": text}}},
		})
		var updates []map[string]any
		for {
			frame := h.readFrame()
			if frame["id"] != nil {
				if frame["error"] != nil {
					t.Fatalf("prompt %q failed: %v", text, frame["error"])
				}
				return updates
			}
			upd := frame["params"].(map[string]any)["update"].(map[string]any)
			if upd["sessionUpdate"] == "compaction_update" {
				updates = append(updates, upd)
			}
		}
	}

	// 1. Success: in_progress then completed carrying the summary.
	updates := runPrompt(2, "complete")
	if len(updates) != 2 {
		t.Fatalf("expected 2 compaction updates, got %v", updates)
	}
	start, done := updates[0], updates[1]
	if start["status"] != "in_progress" || done["status"] != "completed" {
		t.Fatalf("unexpected statuses: start=%v done=%v", start["status"], done["status"])
	}
	id, _ := start["compactionId"].(string)
	if id == "" || done["compactionId"] != id {
		t.Fatalf("compactionId must match across updates: start=%v done=%v", start["compactionId"], done["compactionId"])
	}
	summary, _ := done["summary"].([]any)
	if len(summary) != 1 || summary[0].(map[string]any)["text"] != "summary of earlier conversation" {
		t.Fatalf("unexpected summary: %v", done["summary"])
	}
	if _, hasError := done["error"]; hasError {
		t.Fatalf("completed compaction must not carry an error: %v", done)
	}

	// 2. Failure carries the error text.
	updates = runPrompt(3, "fail")
	if len(updates) != 2 || updates[1]["status"] != "failed" || updates[1]["error"] != "summarizer exploded" {
		t.Fatalf("unexpected failed updates: %v", updates)
	}

	// 3. Background cancellation is reported independently of the foreground id.
	updates = runPrompt(4, "cancel")
	if len(updates) != 2 || updates[1]["status"] != "cancelled" {
		t.Fatalf("unexpected cancelled updates: %v", updates)
	}
	if updates[0]["compactionId"] == "" || updates[0]["compactionId"] != updates[1]["compactionId"] {
		t.Fatalf("background compaction id mismatch: %v", updates)
	}
}

func TestACPUsageUpdateCarriesCumulativeCost(t *testing.T) {
	backend := newFakeBackend(func(_ context.Context, s *fakeSession, msg agent.Message) error {
		usage := &agent.Usage{Input: 100, Output: 40}
		switch msg.Content[0].Text {
		case "priced":
			cost := 0.25
			s.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "stop", Usage: usage, CostUSD: &cost})
		case "free":
			zero := 0.0
			s.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "stop", Usage: usage, CostUSD: &zero})
		default:
			s.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "stop", Usage: usage})
		}
		return nil
	})
	h := startHarness(t, backend)

	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp/work", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)

	usageUpdateFor := func(id int, text string) map[string]any {
		t.Helper()
		h.send(map[string]any{
			"jsonrpc": "2.0", "id": id, "method": "session/prompt",
			"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": text}}},
		})
		var found map[string]any
		for {
			frame := h.readFrame()
			if frame["id"] != nil {
				if frame["error"] != nil {
					t.Fatalf("prompt %q failed: %v", text, frame["error"])
				}
				if found == nil {
					t.Fatalf("prompt %q sent no usage_update", text)
				}
				return found
			}
			upd := frame["params"].(map[string]any)["update"].(map[string]any)
			if upd["sessionUpdate"] == "usage_update" {
				found = upd
			}
		}
	}

	// 1. A reported cost is exposed as {amount, currency: "USD"}.
	upd := usageUpdateFor(2, "priced")
	cost, ok := upd["cost"].(map[string]any)
	if !ok {
		t.Fatalf("expected cost in usage_update, got %v", upd)
	}
	if cost["amount"] != 0.25 || cost["currency"] != "USD" {
		t.Fatalf("unexpected cost: %v", cost)
	}
	if int(upd["used"].(float64)) != 100 || int(upd["size"].(float64)) != 100000 {
		t.Fatalf("unexpected usage: %v", upd)
	}

	// 2. Unknown cost must never be reported as a zero amount.
	upd = usageUpdateFor(3, "unknown")
	if _, hasCost := upd["cost"]; hasCost {
		t.Fatalf("unknown cost must omit cost, got %v", upd)
	}

	// 3. A known free request keeps reporting an explicit zero amount.
	upd = usageUpdateFor(4, "free")
	cost, ok = upd["cost"].(map[string]any)
	if !ok || cost["amount"] != 0.0 {
		t.Fatalf("expected explicit zero cost, got %v", upd)
	}

	// 4. A streamer starts from the session's saved cumulative cost.
	base := 1.5
	seeded := newFakeBackend(func(_ context.Context, s *fakeSession, _ agent.Message) error {
		s.emit(agent.Event{Type: agent.EventTurnEnd, StopReason: "stop", Usage: &agent.Usage{Input: 10}})
		return nil
	})
	h2 := startHarness(t, seeded)
	h2.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp/work", "mcpServers": []any{}}})
	sessionID2 := h2.readFrame()["result"].(map[string]any)["sessionId"].(string)
	seeded.mu.Lock()
	seeded.sessions[sessionID2].costUSD = &base
	seeded.mu.Unlock()
	h2.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID2, "prompt": []any{map[string]any{"type": "text", "text": "ping"}}},
	})
	var seededCost map[string]any
	for {
		frame := h2.readFrame()
		if frame["id"] != nil {
			break
		}
		upd := frame["params"].(map[string]any)["update"].(map[string]any)
		if upd["sessionUpdate"] == "usage_update" {
			seededCost, _ = upd["cost"].(map[string]any)
		}
	}
	if seededCost == nil || seededCost["amount"] != 1.5 {
		t.Fatalf("expected session cost 1.5 in usage_update, got %v", seededCost)
	}
}

func TestACPToolCallLocationsAndDiff(t *testing.T) {
	oldText, newText := "line1\nold line\nline3\n", "line1\nnew line\nline3\n"
	emptyText := ""
	backend := newFakeBackend(func(_ context.Context, s *fakeSession, _ agent.Message) error {
		s.emit(agent.Event{
			Type: agent.EventMessageEnd,
			Message: &agent.Message{Role: "assistant", Content: []agent.Block{
				{Type: "tool_call", ID: "tc-read", Name: "read", Arguments: json.RawMessage(`{"path":"README.md","offset":3}`)},
				{Type: "tool_call", ID: "tc-edit", Name: "edit", Arguments: json.RawMessage(`{"path":"src/main.go"}`)},
				{Type: "tool_call", ID: "tc-write", Name: "write", Arguments: json.RawMessage(`{"file_path":"notes.txt"}`)},
			}},
		})
		s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: "tc-read", ToolName: "read"})
		s.emit(agent.ToolEndEvent("e-read", "read", agent.Message{
			Role: "tool", ToolCallID: "tc-read", Content: []agent.Block{{Type: "text", Text: "l3"}},
		}))

		editPreview, err := json.Marshal(codingtools.ToolPreview{
			Name: "edit", Path: "src/main.go", StartLine: 2, Diff: "- 2 old line\n+ 2 new line",
			OldText: &oldText, NewText: &newText,
		})
		if err != nil {
			t.Errorf("marshal edit preview: %v", err)
			return nil
		}
		s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: "tc-edit", ToolName: "edit"})
		end := agent.ToolEndEvent("e-edit", "edit", agent.Message{
			Role: "tool", ToolCallID: "tc-edit", Content: []agent.Block{{Type: "text", Text: "Successfully replaced 1 block(s) in src/main.go."}},
		})
		end.ToolPreview = editPreview
		s.emit(end)

		writePreview, err := json.Marshal(codingtools.ToolPreview{
			Name: "write", Path: "notes.txt", StartLine: 1, NewText: &emptyText,
		})
		if err != nil {
			t.Errorf("marshal write preview: %v", err)
			return nil
		}
		s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: "tc-write", ToolName: "write"})
		writeEnd := agent.ToolEndEvent("e-write", "write", agent.Message{
			Role: "tool", ToolCallID: "tc-write", Content: []agent.Block{{Type: "text", Text: "Successfully wrote to notes.txt"}},
		})
		writeEnd.ToolPreview = writePreview
		s.emit(writeEnd)
		return nil
	})
	h := startHarness(t, backend)

	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp/work", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)

	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "edit files"}}},
	})
	calls := map[string]map[string]any{}
	updates := map[string]map[string]any{}
	for {
		frame := h.readFrame()
		if frame["id"] != nil {
			if frame["error"] != nil {
				t.Fatalf("prompt failed: %v", frame["error"])
			}
			break
		}
		upd := frame["params"].(map[string]any)["update"].(map[string]any)
		switch upd["sessionUpdate"] {
		case "tool_call":
			calls[upd["toolCallId"].(string)] = upd
		case "tool_call_update":
			updates[upd["toolCallId"].(string)] = upd
		}
	}

	readCall := calls["tc-read"]
	locations, _ := readCall["locations"].([]any)
	if len(locations) != 1 {
		t.Fatalf("expected one read location, got %v", readCall["locations"])
	}
	location := locations[0].(map[string]any)
	if location["path"] != "/tmp/work/README.md" || location["line"] != float64(3) {
		t.Fatalf("unexpected read location: %v", location)
	}

	editUpdate := updates["tc-edit"]
	editLocations, _ := editUpdate["locations"].([]any)
	if len(editLocations) != 1 {
		t.Fatalf("expected one edit location, got %v", editUpdate["locations"])
	}
	editLocation := editLocations[0].(map[string]any)
	if editLocation["path"] != "/tmp/work/src/main.go" || editLocation["line"] != float64(2) {
		t.Fatalf("unexpected edit location: %v", editLocation)
	}
	content, _ := editUpdate["content"].([]any)
	if len(content) != 2 {
		t.Fatalf("expected text and diff content, got %v", content)
	}
	diff := content[1].(map[string]any)
	if diff["type"] != "diff" || diff["path"] != "/tmp/work/src/main.go" {
		t.Fatalf("unexpected diff content: %v", diff)
	}
	if diff["oldText"] != oldText || diff["newText"] != newText {
		t.Fatalf("unexpected diff pre/post images: %v", diff)
	}

	writeUpdate := updates["tc-write"]
	writeContent, _ := writeUpdate["content"].([]any)
	if len(writeContent) != 2 {
		t.Fatalf("expected text and diff content for write, got %v", writeContent)
	}
	writeDiff := writeContent[1].(map[string]any)
	if writeDiff["type"] != "diff" || writeDiff["path"] != "/tmp/work/notes.txt" {
		t.Fatalf("unexpected write diff: %v", writeDiff)
	}
	if _, hasOld := writeDiff["oldText"]; hasOld {
		t.Fatalf("a newly created file must omit oldText, got %v", writeDiff)
	}
	if newValue, ok := writeDiff["newText"].(string); !ok || newValue != "" {
		t.Fatalf("expected empty newText for an empty file, got %v", writeDiff["newText"])
	}
}
