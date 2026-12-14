package acp_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
)

// interactiveSession exposes the bridge the server binds to its connection.
type interactiveSession struct {
	*fakeSession

	mu     sync.Mutex
	bridge acp.ClientBridge
}

func (s *interactiveSession) BindClientBridge(bridge acp.ClientBridge) {
	s.mu.Lock()
	s.bridge = bridge
	s.mu.Unlock()
}

func (s *interactiveSession) Bridge() acp.ClientBridge {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bridge
}

// bridgeBackend records the capabilities a session was created with and keeps
// the interactive session reachable from the test.
type bridgeBackend struct {
	*fakeBackend

	mu      sync.Mutex
	lastCap acp.ClientCapabilities
	sess    *interactiveSession
}

func newBridgeBackend() *bridgeBackend {
	return &bridgeBackend{fakeBackend: newFakeBackend(nil)}
}

func (b *bridgeBackend) wrap(handle acp.SessionHandle) acp.SessionHandle {
	session := &interactiveSession{fakeSession: handle.(*fakeSession)}
	b.mu.Lock()
	b.sess = session
	b.mu.Unlock()
	return session
}

func (b *bridgeBackend) CreateSession(ctx context.Context, req acp.CreateSessionRequest) (acp.SessionHandle, error) {
	b.mu.Lock()
	b.lastCap = req.ClientCapabilities
	b.mu.Unlock()
	handle, err := b.fakeBackend.CreateSession(ctx, req)
	if err != nil {
		return nil, err
	}
	return b.wrap(handle), nil
}

func (b *bridgeBackend) OpenSession(ctx context.Context, req acp.OpenSessionRequest) (acp.SessionHandle, error) {
	handle, err := b.fakeBackend.OpenSession(ctx, req)
	if err != nil {
		return nil, err
	}
	return b.wrap(handle), nil
}

func (b *bridgeBackend) session() *interactiveSession {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sess
}

func (h *rpcHarness) respond(id any, result any) {
	h.t.Helper()
	h.send(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
}

func (h *rpcHarness) respondError(id any, code int, message string) {
	h.t.Helper()
	h.send(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": message}})
}

// readUntilRequest reads frames until an agent-initiated request for method
// arrives, returning it plus every frame read before it.
func (h *rpcHarness) readUntilRequest(method string) (map[string]any, []map[string]any) {
	h.t.Helper()
	var seen []map[string]any
	for {
		frame := h.readFrame()
		if got, ok := frame["method"].(string); ok && got == method && frame["id"] != nil {
			return frame, seen
		}
		seen = append(seen, frame)
	}
}

// readUntilResponse reads frames until the response carrying id arrives.
func (h *rpcHarness) readUntilResponse(id int) (map[string]any, []map[string]any) {
	h.t.Helper()
	var seen []map[string]any
	for {
		frame := h.readFrame()
		if rawID, ok := frame["id"].(float64); ok && int(rawID) == id && frame["method"] == nil {
			return frame, seen
		}
		seen = append(seen, frame)
	}
}

func TestACPInitializeClientCapabilities(t *testing.T) {
	cases := []struct {
		name string
		init map[string]any
		want bool
	}{
		{
			name: "v2 capabilities form object",
			init: map[string]any{"protocolVersion": 2, "capabilities": map[string]any{"elicitation": map[string]any{"form": map[string]any{}}}},
			want: true,
		},
		{
			name: "v1 clientCapabilities form object",
			init: map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{"elicitation": map[string]any{"form": map[string]any{}}}},
			want: true,
		},
		{
			name: "elicitation without form",
			init: map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{"elicitation": map[string]any{}}},
			want: false,
		},
		{
			name: "elicitation with null form",
			init: map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{"elicitation": map[string]any{"form": nil}}},
			want: false,
		},
		{
			name: "no capabilities at all",
			init: map[string]any{"protocolVersion": 1},
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			backend := newBridgeBackend()
			h := startHarness(t, backend)
			h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": tc.init})
			if resp := h.readFrame(); resp["error"] != nil {
				t.Fatalf("initialize: %v", resp["error"])
			}
			h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
			if resp := h.readFrame(); resp["error"] != nil {
				t.Fatalf("session/new: %v", resp["error"])
			}
			backend.mu.Lock()
			got := backend.lastCap
			backend.mu.Unlock()
			if got.ElicitationForm != tc.want {
				t.Fatalf("ElicitationForm = %v, want %v", got.ElicitationForm, tc.want)
			}
			// The bound bridge must expose the same capability view.
			bridge := backend.session().Bridge()
			if bridge == nil {
				t.Fatal("session was not bound to a client bridge")
			}
			if bridge.ClientCapabilities().ElicitationForm != tc.want {
				t.Fatalf("bridge ElicitationForm = %v, want %v", bridge.ClientCapabilities().ElicitationForm, tc.want)
			}
		})
	}
}

func TestACPBidirectionalRequestsInterleave(t *testing.T) {
	backend := newBridgeBackend()
	promptDone := make(chan struct{})
	backend.onPrompt = func(ctx context.Context, s *fakeSession, _ agent.Message) error {
		defer close(promptDone)
		session := backend.session()
		s.emit(agent.Event{Type: agent.EventMessageEnd, Message: &agent.Message{
			Role:    "assistant",
			Content: []agent.Block{{Type: "tool_call", ID: "tc-1", Name: "write", Arguments: json.RawMessage(`{"path":"original.txt"}`)}},
		}})
		decision, err := session.Bridge().RequestPermission(ctx, acp.PermissionRequest{
			SessionID:  s.id,
			ToolCallID: "tc-1",
			ToolName:   "write",
			RawInput:   json.RawMessage(`{"path":"a.txt"}`),
		})
		if err != nil {
			return err
		}
		if decision != acp.PermissionAllowOnce {
			return errors.New("expected allow_once")
		}
		s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: "tc-1", ToolName: "write"})
		return nil
	}
	h := startHarness(t, backend)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)

	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
	})

	request, seen := h.readUntilRequest("session/request_permission")
	params := request["params"].(map[string]any)
	if params["sessionId"] != sessionID {
		t.Fatalf("permission sessionId = %v", params["sessionId"])
	}
	toolCall := params["toolCall"].(map[string]any)
	if toolCall["toolCallId"] != "tc-1" || toolCall["status"] != "pending" {
		t.Fatalf("unexpected toolCall: %v", toolCall)
	}
	assertEffectiveApprovalInput(t, toolCall)

	options, _ := params["options"].([]any)
	if len(options) != 4 {
		t.Fatalf("expected 4 permission options, got %v", options)
	}
	// The pending tool_call announcement must precede the request.
	var announced bool
	for _, frame := range seen {
		if update, ok := frameUpdate(frame); ok {
			if update["sessionUpdate"] == "tool_call" && update["status"] == "pending" && update["toolCallId"] == "tc-1" {
				assertEffectiveApprovalInput(t, update)
				announced = true
			}
		}
	}
	if !announced {
		t.Fatalf("expected a pending tool_call before the permission request, saw %v", seen)
	}

	// A client request sent while the agent request is still unanswered must be
	// served on the same connection.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "session/set_model", "params": map[string]any{"sessionId": sessionID, "modelId": "magpie/codex/gpt-6.2-sol"}})
	modelResp, _ := h.readUntilResponse(3)
	if modelResp["error"] != nil {
		t.Fatalf("interleaved set_model failed: %v", modelResp["error"])
	}
	select {
	case <-promptDone:
		t.Fatal("prompt finished before the permission answer")
	default:
	}

	h.respond(request["id"], map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow_once"}})
	promptResp, after := h.readUntilResponse(2)
	if promptResp["error"] != nil {
		t.Fatalf("prompt failed: %v", promptResp["error"])
	}
	// The tool call already existed, so the execution start is an update.
	var started bool
	for _, frame := range after {
		if update, ok := frameUpdate(frame); ok && update["sessionUpdate"] == "tool_call_update" && update["toolCallId"] == "tc-1" {
			started = true
		}
		if update, ok := frameUpdate(frame); ok && update["sessionUpdate"] == "tool_call" {
			t.Fatalf("tool_call must not be sent twice: %v", update)
		}
	}
	if !started {
		t.Fatalf("expected an in_progress tool_call_update after approval, saw %v", after)
	}
}

func TestACPPermissionContextCancelSendsCancelRequest(t *testing.T) {
	backend := newBridgeBackend()
	result := make(chan struct {
		decision acp.PermissionDecision
		err      error
	}, 1)
	backend.onPrompt = func(ctx context.Context, s *fakeSession, _ agent.Message) error {
		callCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		decision, err := backend.session().Bridge().RequestPermission(callCtx, acp.PermissionRequest{
			SessionID: s.id, ToolCallID: "tc-cancel", ToolName: "bash", RawInput: json.RawMessage(`{"command":"rm -rf /"}`),
		})
		result <- struct {
			decision acp.PermissionDecision
			err      error
		}{decision, err}
		return nil
	}
	h := startHarness(t, backend)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
	})
	request, _ := h.readUntilRequest("session/request_permission")
	var cancelFrame map[string]any
	promptResp, seen := h.readUntilResponse(2)
	for _, frame := range seen {
		if frame["method"] == "$/cancel_request" {
			cancelFrame = frame
		}
	}
	if cancelFrame == nil {
		t.Fatalf("expected a $/cancel_request notification, saw %v", seen)
	}
	params := cancelFrame["params"].(map[string]any)
	if params["requestId"] != request["id"] {
		t.Fatalf("cancel requestId = %v, want %v", params["requestId"], request["id"])
	}
	if promptResp["error"] != nil {
		t.Fatalf("prompt failed: %v", promptResp["error"])
	}
	got := <-result
	if got.decision != acp.PermissionCancelled {
		t.Fatalf("decision = %q, want cancelled", got.decision)
	}
	if !errors.Is(got.err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", got.err)
	}
}

func TestACPPermissionTransportEOFFailsClosed(t *testing.T) {
	backend := newBridgeBackend()
	result := make(chan error, 1)
	started := make(chan struct{})
	backend.onPrompt = func(ctx context.Context, s *fakeSession, _ agent.Message) error {
		close(started)
		_, err := backend.session().Bridge().RequestPermission(ctx, acp.PermissionRequest{
			SessionID: s.id, ToolCallID: "tc-eof", ToolName: "write",
		})
		result <- err
		return nil
	}
	h := startHarness(t, backend)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
	})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("prompt did not start")
	}
	_, _ = h.readUntilRequest("session/request_permission")
	// Dropping the client connection must wake the pending call immediately.
	_ = h.inW.Close()
	// Nobody reads the harness output any more; drain it so the final response
	// write cannot block the server goroutine.
	go func() {
		for h.outR.Scan() {
		}
	}()
	select {
	case err := <-result:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("err = %v, want io.EOF", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("RequestPermission did not return after transport EOF")
	}
}

func TestACPPermissionDecisionMatrix(t *testing.T) {
	cases := []struct {
		name   string
		answer any
		want   acp.PermissionDecision
	}{
		{name: "allow_once", answer: map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow_once"}}, want: acp.PermissionAllowOnce},
		{name: "allow_always", answer: map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow_always"}}, want: acp.PermissionAllowAlways},
		{name: "reject_once", answer: map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "reject_once"}}, want: acp.PermissionRejectOnce},
		{name: "reject_always", answer: map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "reject_always"}}, want: acp.PermissionRejectAlways},
		{name: "cancelled", answer: map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, want: acp.PermissionCancelled},
		{name: "unknown option", answer: map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "yolo"}}, want: acp.PermissionCancelled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			backend := newBridgeBackend()
			backend.onPrompt = func(ctx context.Context, s *fakeSession, _ agent.Message) error {
				decision, err := backend.session().Bridge().RequestPermission(ctx, acp.PermissionRequest{
					SessionID: s.id, ToolCallID: "tc-1", ToolName: "bash",
				})
				if err != nil {
					t.Errorf("RequestPermission: %v", err)
				}
				if decision != tc.want {
					t.Errorf("decision = %q, want %q", decision, tc.want)
				}
				return nil
			}
			h := startHarness(t, backend)
			h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
			sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
			h.send(map[string]any{
				"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
				"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
			})
			request, _ := h.readUntilRequest("session/request_permission")
			h.respond(request["id"], tc.answer)
			if resp, _ := h.readUntilResponse(2); resp["error"] != nil {
				t.Fatalf("prompt failed: %v", resp["error"])
			}
		})
	}
}

func TestACPPermissionClientErrorFailsClosed(t *testing.T) {
	backend := newBridgeBackend()
	backend.onPrompt = func(ctx context.Context, s *fakeSession, _ agent.Message) error {
		decision, err := backend.session().Bridge().RequestPermission(ctx, acp.PermissionRequest{
			SessionID: s.id, ToolCallID: "tc-1", ToolName: "bash",
		})
		if decision != acp.PermissionCancelled {
			t.Errorf("decision = %q, want cancelled", decision)
		}
		var rpcErr *acp.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != -32000 {
			t.Errorf("err = %v, want RPCError -32000", err)
		}
		return nil
	}
	h := startHarness(t, backend)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
	})
	request, _ := h.readUntilRequest("session/request_permission")
	h.respondError(request["id"], -32000, "client refused")
	if resp, _ := h.readUntilResponse(2); resp["error"] != nil {
		t.Fatalf("prompt failed: %v", resp["error"])
	}
}

func TestACPLatePermissionResponseIsIgnored(t *testing.T) {
	backend := newBridgeBackend()
	backend.onPrompt = func(ctx context.Context, s *fakeSession, _ agent.Message) error {
		callCtx, cancel := context.WithCancel(ctx)
		cancel()
		_, _ = backend.session().Bridge().RequestPermission(callCtx, acp.PermissionRequest{
			SessionID: s.id, ToolCallID: "tc-late", ToolName: "bash",
		})
		return nil
	}
	h := startHarness(t, backend)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
	})
	request, _ := h.readUntilRequest("session/request_permission")
	h.respond(request["id"], map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow_once"}})
	h.readUntilResponse(2)

	// A stale response must not produce an error frame and must not poison the
	// next request on the same connection.
	h.send(map[string]any{"jsonrpc": "2.0", "id": 9, "method": "session/list", "params": map[string]any{}})
	resp, seen := h.readUntilResponse(9)
	if resp["error"] != nil {
		t.Fatalf("session/list failed: %v", resp["error"])
	}
	if len(seen) != 0 {
		t.Fatalf("expected no frames before the session/list response, got %v", seen)
	}
}

func TestACPElicitationCapabilitySchemaAndActions(t *testing.T) {
	backend := newBridgeBackend()
	backend.onPrompt = func(ctx context.Context, s *fakeSession, _ agent.Message) error {
		session := backend.session()
		bridge := session.Bridge()
		if _, err := bridge.CreateElicitation(ctx, acp.ElicitationRequest{SessionID: s.id, Message: "hi"}); err == nil {
			t.Error("expected form elicitation to be rejected without a declared capability")
		}
		return nil
	}
	h := startHarness(t, backend)
	h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
	sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
	h.send(map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "session/prompt",
		"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
	})
	if resp, _ := h.readUntilResponse(2); resp["error"] != nil {
		t.Fatalf("prompt failed: %v", resp["error"])
	}

	// A capable client: accept flows through, unknown actions normalize to cancel.
	cases := []struct {
		name        string
		schema      map[string]any
		answer      any
		wantAction  string
		wantContent bool
	}{
		{
			name:        "accept",
			schema:      map[string]any{"type": "object", "properties": map[string]any{"colour": map[string]any{"type": "string"}}, "required": []any{"colour"}},
			answer:      map[string]any{"action": "accept", "content": map[string]any{"colour": "blue"}},
			wantAction:  "accept",
			wantContent: true,
		},
		{
			name:        "decline",
			schema:      map[string]any{"type": "object", "properties": map[string]any{"ok": map[string]any{"type": "boolean"}}},
			answer:      map[string]any{"action": "decline"},
			wantAction:  "decline",
			wantContent: false,
		},
		{
			name:        "unknown action",
			schema:      map[string]any{"type": "object", "properties": map[string]any{"tags": map[string]any{"type": "array", "items": map[string]any{"type": "string"}}}},
			answer:      map[string]any{"action": "maybe", "content": map[string]any{"tags": []any{"a"}}},
			wantAction:  "cancel",
			wantContent: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			backend := newBridgeBackend()
			backend.onPrompt = func(ctx context.Context, s *fakeSession, _ agent.Message) error {
				result, err := backend.session().Bridge().CreateElicitation(ctx, acp.ElicitationRequest{
					SessionID: s.id, ToolCallID: "tc-form", Message: "Pick one", RequestedSchema: tc.schema,
				})
				if err != nil {
					t.Errorf("CreateElicitation: %v", err)
					return nil
				}
				if result.Action != tc.wantAction {
					t.Errorf("action = %q, want %q", result.Action, tc.wantAction)
				}
				if tc.wantContent != (len(result.Content) > 0) {
					t.Errorf("content = %v, wantContent %v", result.Content, tc.wantContent)
				}
				return nil
			}
			h := startHarness(t, backend)
			h.send(map[string]any{
				"jsonrpc": "2.0", "id": 1, "method": "initialize",
				"params": map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{"elicitation": map[string]any{"form": map[string]any{}}}},
			})
			h.readFrame()
			h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
			sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
			h.send(map[string]any{
				"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
				"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
			})
			request, _ := h.readUntilRequest("elicitation/create")
			params := request["params"].(map[string]any)
			if params["mode"] != "form" || params["message"] != "Pick one" || params["toolCallId"] != "tc-form" {
				t.Fatalf("unexpected elicitation params: %v", params)
			}
			h.respond(request["id"], tc.answer)
			if resp, _ := h.readUntilResponse(3); resp["error"] != nil {
				t.Fatalf("prompt failed: %v", resp["error"])
			}
		})
	}
}

func TestACPElicitationSchemaValidation(t *testing.T) {
	cases := []struct {
		name    string
		schema  map[string]any
		wantErr string
	}{
		{
			name:    "pattern on string is rejected",
			schema:  map[string]any{"type": "object", "properties": map[string]any{"code": map[string]any{"type": "string", "pattern": "^[a-z]+$"}}},
			wantErr: "pattern",
		},
		{
			name:    "top level must be object",
			schema:  map[string]any{"type": "string", "properties": map[string]any{"a": map[string]any{"type": "string"}}},
			wantErr: "must be \"object\"",
		},
		{
			name:    "properties must be non-empty",
			schema:  map[string]any{"type": "object", "properties": map[string]any{}},
			wantErr: "non-empty",
		},
		{
			name:    "unsupported property type",
			schema:  map[string]any{"type": "object", "properties": map[string]any{"nested": map[string]any{"type": "object"}}},
			wantErr: "unsupported type",
		},
		{
			name:    "array items must be scalar",
			schema:  map[string]any{"type": "object", "properties": map[string]any{"rows": map[string]any{"type": "array", "items": map[string]any{"type": "object"}}}},
			wantErr: "scalar",
		},
		{
			name:    "required must name known properties",
			schema:  map[string]any{"type": "object", "properties": map[string]any{"a": map[string]any{"type": "string"}}, "required": []any{"b"}},
			wantErr: "unknown property",
		},
		{
			name:   "valid array of enums",
			schema: map[string]any{"type": "object", "properties": map[string]any{"tags": map[string]any{"type": "array", "items": map[string]any{"type": "string", "enum": []any{"a", "b"}}}}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := acp.ValidateElicitationSchema(tc.schema)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func planFrames(frames []map[string]any) []map[string]any {
	var out []map[string]any
	for _, frame := range frames {
		update, ok := frameUpdate(frame)
		if !ok {
			continue
		}
		switch update["sessionUpdate"] {
		case "plan", "plan_update", "plan_removed":
			out = append(out, update)
		}
	}
	return out
}

// readUntilPlanAndResponse reads frames until both the plan update and the
// prompt response arrived. v1 streams the plan before the blocking response,
// v2 answers first and streams the plan afterwards, so neither order is assumed.
// When wantIdle is set it also waits for the closing state_update(idle), so no
// frame is left unread when the harness shuts the connection down.
func (h *rpcHarness) readUntilPlanAndResponse(id int, wantIdle bool) []map[string]any {
	h.t.Helper()
	var (
		seen         []map[string]any
		planSeen     bool
		responseSeen bool
		idleSeen     bool
	)
	for !planSeen || !responseSeen || (wantIdle && !idleSeen) {
		frame := h.readFrame()
		seen = append(seen, frame)
		if len(planFrames([]map[string]any{frame})) > 0 {
			planSeen = true
		}
		if rawID, ok := frame["id"].(float64); ok && int(rawID) == id && frame["method"] == nil {
			responseSeen = true
		}
		if update, ok := frameUpdate(frame); ok && update["sessionUpdate"] == "state_update" && update["state"] == "idle" {
			idleSeen = true
		}
	}
	return seen
}

func frameUpdate(frame map[string]any) (map[string]any, bool) {
	params, ok := frame["params"].(map[string]any)
	if !ok {
		return nil, false
	}
	update, ok := params["update"].(map[string]any)
	if !ok {
		return nil, false
	}
	return update, true
}

func planToolPreview(t *testing.T, preview codingtools.PlanPreview) json.RawMessage {
	t.Helper()
	blocks := codingtools.NewPlanToolResult("plan", preview)
	if len(blocks) == 0 || len(blocks[0].ToolPreview) == 0 {
		t.Fatal("plan tool result carries no preview")
	}
	return blocks[0].ToolPreview
}

func TestACPUpdatePlanNotifications(t *testing.T) {
	cases := []struct {
		name      string
		protocol  int
		preview   codingtools.PlanPreview
		wantKind  string
		wantInUse string
		wantEmpty bool
	}{
		{
			name:     "v1 entries",
			protocol: 1,
			preview: codingtools.PlanPreview{Entries: []codingtools.PlanEntry{
				{Content: "read the spec", Priority: "high", Status: "completed"},
				{Content: "write the code", Priority: "medium", Status: "in_progress"},
			}},
			wantKind:  "plan",
			wantInUse: "write the code",
		},
		{
			name:      "v1 clear sends empty array",
			protocol:  1,
			preview:   codingtools.PlanPreview{Clear: true},
			wantKind:  "plan",
			wantEmpty: true,
		},
		{
			name:     "v2 client gets plan_update",
			protocol: 2,
			preview: codingtools.PlanPreview{Entries: []codingtools.PlanEntry{
				{Content: "ship it", Priority: "low", Status: "pending"},
			}},
			wantKind:  "plan_update",
			wantInUse: "ship it",
		},
		{
			name:     "v2 clear removes the plan",
			protocol: 2,
			preview:  codingtools.PlanPreview{Clear: true},
			wantKind: "plan_removed",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			preview := planToolPreview(t, tc.preview)
			backend := newBridgeBackend()
			backend.onPrompt = func(_ context.Context, s *fakeSession, _ agent.Message) error {
				s.emit(agent.Event{
					Type:        agent.EventToolExecutionEnd,
					ToolCallID:  "tc-plan",
					ToolName:    "update_plan",
					ToolPreview: preview,
					Message:     &agent.Message{Role: "tool", ToolCallID: "tc-plan", Content: []agent.Block{{Type: "text", Text: "ok"}}},
				})
				return nil
			}
			h := startHarness(t, backend)
			h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": tc.protocol}})
			h.readFrame()
			h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
			sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
			h.send(map[string]any{
				"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
				"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
			})
			seen := h.readUntilPlanAndResponse(3, tc.protocol >= 2)
			plans := planFrames(seen)
			if len(plans) != 1 {
				t.Fatalf("expected exactly one plan frame, got %v", plans)
			}
			update := plans[0]
			if update["sessionUpdate"] != tc.wantKind {
				t.Fatalf("sessionUpdate = %v, want %q", update["sessionUpdate"], tc.wantKind)
			}
			switch tc.wantKind {
			case "plan":
				entries, _ := update["entries"].([]any)
				if tc.wantEmpty {
					if entries == nil || len(entries) != 0 {
						t.Fatalf("cleared plan entries = %v, want []", update["entries"])
					}
					return
				}
				if len(entries) != len(tc.preview.Entries) {
					t.Fatalf("plan entries = %v", entries)
				}
				first := entries[0].(map[string]any)
				if first["content"] != tc.preview.Entries[0].Content || first["priority"] != tc.preview.Entries[0].Priority || first["status"] != tc.preview.Entries[0].Status {
					t.Fatalf("plan entry = %v", first)
				}
			case "plan_update":
				plan, _ := update["plan"].(map[string]any)
				if plan["type"] != "items" || plan["planId"] != "default" {
					t.Fatalf("plan = %v", plan)
				}
				entries, _ := plan["entries"].([]any)
				if len(entries) != 1 || entries[0].(map[string]any)["content"] != tc.wantInUse {
					t.Fatalf("plan entries = %v", entries)
				}
			case "plan_removed":
				if update["planId"] != "default" {
					t.Fatalf("planId = %v", update["planId"])
				}
			}
		})
	}
}

func assertEffectiveApprovalInput(t *testing.T, call map[string]any) {
	t.Helper()
	input, _ := call["rawInput"].(map[string]any)
	locations, _ := call["locations"].([]any)
	if input["path"] != "a.txt" || call["title"] != "write: a.txt" || len(locations) != 1 {
		t.Fatalf("approval metadata does not match effective arguments: %v", call)
	}
	location := locations[0].(map[string]any)
	if location["path"] != "/tmp/a.txt" {
		t.Fatalf("approval location = %v, want /tmp/a.txt", location)
	}
}

func TestRequestPermissionDisallowRememberOptions(t *testing.T) {
	cases := []struct {
		name             string
		protocol         int
		disallowRemember bool
		rememberLabel    string
		wantIDs          []string
		wantNames        []string
	}{
		{
			name:             "v1_disallow_remember_2_buttons",
			protocol:         1,
			disallowRemember: true,
			wantIDs:          []string{"allow_once", "reject_once"},
			wantNames:        []string{"Allow once", "Reject once"},
		},
		{
			name:             "v2_disallow_remember_2_buttons",
			protocol:         2,
			disallowRemember: true,
			wantIDs:          []string{"allow_once", "reject_once"},
			wantNames:        []string{"Allow once", "Reject once"},
		},
		{
			name:             "v1_default_4_buttons_with_label",
			protocol:         1,
			disallowRemember: false,
			rememberLabel:    "mcp:github__create_issue",
			wantIDs:          []string{"allow_once", "allow_always", "reject_once", "reject_always"},
			wantNames: []string{
				"Allow once",
				"Always allow (mcp:github__create_issue)",
				"Reject once",
				"Always reject (mcp:github__create_issue)",
			},
		},
		{
			name:             "v2_default_4_buttons_zero_value",
			protocol:         2,
			disallowRemember: false,
			wantIDs:          []string{"allow_once", "allow_always", "reject_once", "reject_always"},
			wantNames:        []string{"Allow once", "Always allow", "Reject once", "Always reject"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan struct{})
			backend := newBridgeBackend()
			backend.onPrompt = func(ctx context.Context, s *fakeSession, _ agent.Message) error {
				defer close(done)
				decision, err := backend.session().Bridge().RequestPermission(ctx, acp.PermissionRequest{
					SessionID:        s.id,
					ToolCallID:       "tc-opt",
					ToolName:         "bash",
					DisallowRemember: tc.disallowRemember,
					RememberLabel:    tc.rememberLabel,
				})
				if err != nil {
					t.Errorf("RequestPermission: %v", err)
				}
				if decision != acp.PermissionAllowOnce {
					t.Errorf("decision = %q, want allow_once", decision)
				}
				return nil
			}
			h := startHarness(t, backend)
			h.send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": tc.protocol}})
			h.readFrame()
			h.send(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": map[string]any{"cwd": "/tmp", "mcpServers": []any{}}})
			sessionID := h.readFrame()["result"].(map[string]any)["sessionId"].(string)
			h.send(map[string]any{
				"jsonrpc": "2.0", "id": 3, "method": "session/prompt",
				"params": map[string]any{"sessionId": sessionID, "prompt": []any{map[string]any{"type": "text", "text": "go"}}},
			})
			request, _ := h.readUntilRequest("session/request_permission")
			params := request["params"].(map[string]any)
			rawOpts := params["options"].([]any)
			var gotIDs, gotNames []string
			for _, raw := range rawOpts {
				m := raw.(map[string]any)
				gotIDs = append(gotIDs, m["optionId"].(string))
				gotNames = append(gotNames, m["name"].(string))
			}
			if !slices.Equal(gotIDs, tc.wantIDs) {
				t.Fatalf("optionIds = %v, want %v", gotIDs, tc.wantIDs)
			}
			if !slices.Equal(gotNames, tc.wantNames) {
				t.Fatalf("option names = %v, want %v", gotNames, tc.wantNames)
			}
			h.respond(request["id"], map[string]any{"outcome": map[string]any{"outcome": "selected", "optionId": "allow_once"}})
			if tc.protocol < 2 {
				if resp, _ := h.readUntilResponse(3); resp["error"] != nil {
					t.Fatalf("prompt failed: %v", resp["error"])
				}
			} else {
				for {
					frame := h.readFrame()
					kind, update := h.update(frame)
					if kind == "state_update" && update["state"] == "idle" {
						break
					}
				}
			}
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for prompt handler completion")
			}
		})
	}
}
