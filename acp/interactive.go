package acp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// defaultPlanID names the single plan a session maintains.
const defaultPlanID = "default"

// planToolName is the built-in tool whose preview becomes a plan update.
const planToolName = "update_plan"

var _ ClientBridge = (*Server)(nil)

// incomingRPCResponse is a client response frame waiting for its caller.
type incomingRPCResponse struct {
	Result json.RawMessage
	Err    *RPCError
}

// normalizeRPCID maps a JSON-RPC id frame to its lookup key so a client that
// echoes a string id verbatim still matches an id the agent wrote as a string.
func normalizeRPCID(raw json.RawMessage) string {
	trimmed := strings.TrimSpace(string(raw))
	if len(trimmed) >= 2 && trimmed[0] == '"' {
		var decoded string
		if err := json.Unmarshal([]byte(trimmed), &decoded); err == nil {
			return decoded
		}
	}
	return trimmed
}

// recordClientHandshake stores the capabilities and negotiated protocol version
// for this connection. Both the v2 "capabilities" and the v1
// "clientCapabilities" field are accepted, preferring the non-empty one.
//
// The negotiated version is min(max(declared, 1), ProtocolVersionV2): a missing,
// zero or v1 declaration negotiates v1, and a declaration of 2 or newer
// negotiates v2. Repeated initialize calls simply overwrite the negotiated
// state, so a client may renegotiate before opening sessions.
func (s *Server) recordClientHandshake(p InitializeParams) {
	raw := p.Capabilities
	if !hasJSONValue(raw) {
		raw = p.ClientCapabilities
	}
	proto := p.ProtocolVersion
	if proto < 1 {
		proto = 1
	}
	if proto > ProtocolVersionV2 {
		proto = ProtocolVersionV2
	}
	s.capsMu.Lock()
	caps := ClientCapabilities{ElicitationForm: declaresElicitationForm(raw)}
	if proto == ProtocolVersionV2 {
		var requested ClientCapabilities
		if json.Unmarshal(raw, &requested) == nil {
			_, supported := s.backend.(detachingBackend)
			caps.DuraLocal = supported && requested.DuraLocal
			caps.DetachOnDisconnect = supported && requested.DetachOnDisconnect
		}
	}
	s.clientCaps = caps
	s.clientProto = proto
	s.capsMu.Unlock()
}

func hasJSONValue(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

// declaresElicitationForm reports whether the client advertised a form mode
// elicitation capability. Only a non-null JSON object enables it: a missing
// key, `{"elicitation": {}}` and `{"elicitation": {"form": null}}` all mean the
// client cannot render a form.
func declaresElicitationForm(raw json.RawMessage) bool {
	if !hasJSONValue(raw) {
		return false
	}
	var caps struct {
		Elicitation *struct {
			Form json.RawMessage `json:"form"`
		} `json:"elicitation"`
	}
	if err := json.Unmarshal(raw, &caps); err != nil || caps.Elicitation == nil {
		return false
	}
	form := bytes.TrimSpace(caps.Elicitation.Form)
	return len(form) >= 2 && form[0] == '{' && form[len(form)-1] == '}'
}

// ClientCapabilities returns the capability set the client declared.
func (s *Server) ClientCapabilities() ClientCapabilities {
	s.capsMu.Lock()
	defer s.capsMu.Unlock()
	return s.clientCaps
}

// protocolV2 reports whether the negotiated client protocol wants the ACP v2
// result and session update shapes.
func (s *Server) protocolV2() bool {
	s.capsMu.Lock()
	defer s.capsMu.Unlock()
	return s.clientProto >= 2
}

// CallClient sends one agent-initiated JSON-RPC request and waits for the
// client's response. It never blocks past ctx cancellation or connection end.
func (s *Server) CallClient(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := json.RawMessage(strconv.Quote(fmt.Sprintf("dura-req-%d", s.reqSeq.Add(1))))
	key := normalizeRPCID(id)
	waiter := make(chan incomingRPCResponse, 1)

	s.pendingMu.Lock()
	if s.pending == nil {
		s.pending = make(map[string]chan incomingRPCResponse)
	}
	s.pending[key] = waiter
	s.pendingMu.Unlock()

	dropWaiter := func() {
		s.pendingMu.Lock()
		if current, ok := s.pending[key]; ok && current == waiter {
			delete(s.pending, key)
		}
		s.pendingMu.Unlock()
	}

	select {
	case <-s.serveDone:
		dropWaiter()
		return nil, io.EOF
	default:
	}

	if err := s.transport.SendRequest(id, method, params); err != nil {
		dropWaiter()
		return nil, err
	}

	select {
	case resp := <-waiter:
		if resp.Err != nil {
			return nil, resp.Err
		}
		return resp.Result, nil
	case <-ctx.Done():
		dropWaiter()
		select {
		case <-s.serveDone:
			return nil, io.EOF
		default:
		}
		// Best effort: tell the client to stop working on the abandoned request.
		_ = s.transport.SendNotification("$/cancel_request", map[string]any{"requestId": id})
		return nil, ctx.Err()
	case <-s.serveDone:
		dropWaiter()
		return nil, io.EOF
	}
}

// deliverRPCResponse hands a client response to its waiter. Responses whose
// waiter already gave up (timeout, cancellation, disconnect) are dropped: the
// client must not be answered with an error for an unknown id.
func (s *Server) deliverRPCResponse(id json.RawMessage, resp incomingRPCResponse) {
	key := normalizeRPCID(id)
	s.pendingMu.Lock()
	waiter := s.pending[key]
	delete(s.pending, key)
	s.pendingMu.Unlock()
	if waiter == nil {
		return
	}
	select {
	case waiter <- resp:
	default:
	}
}

// permissionOptions lists the approval answers for a permission request.
// When disallowRemember is true (e.g. bash), only single-use options are offered.
func permissionOptions(disallowRemember bool, rememberLabel string) []PermissionOption {
	if disallowRemember {
		return []PermissionOption{
			{OptionID: PermissionKindAllowOnce, Name: "Allow once", Kind: PermissionKindAllowOnce},
			{OptionID: PermissionKindRejectOnce, Name: "Reject once", Kind: PermissionKindRejectOnce},
		}
	}
	allowAlwaysName := "Always allow"
	rejectAlwaysName := "Always reject"
	if label := strings.TrimSpace(rememberLabel); label != "" {
		allowAlwaysName = "Always allow (" + label + ")"
		rejectAlwaysName = "Always reject (" + label + ")"
	}
	return []PermissionOption{
		{OptionID: PermissionKindAllowOnce, Name: "Allow once", Kind: PermissionKindAllowOnce},
		{OptionID: PermissionKindAllowAlways, Name: allowAlwaysName, Kind: PermissionKindAllowAlways},
		{OptionID: PermissionKindRejectOnce, Name: "Reject once", Kind: PermissionKindRejectOnce},
		{OptionID: PermissionKindRejectAlways, Name: rejectAlwaysName, Kind: PermissionKindRejectAlways},
	}
}

// RequestPermission asks the client to approve one tool call. Any answer that
// is not an explicit, recognized approval is reported as a rejection.
func (s *Server) RequestPermission(ctx context.Context, req PermissionRequest) (PermissionDecision, error) {
	title := req.ToolName
	kind := classifyToolKind(req.ToolName)
	var (
		locations []ToolCallLocation
		rawInput  any = json.RawMessage(bytes.TrimSpace(req.RawInput))
	)
	if len(bytes.TrimSpace(req.RawInput)) == 0 {
		rawInput = nil
	}
	if ms := s.getSession(req.SessionID); ms != nil {
		if streamer := ms.activeStreamer(); streamer != nil {
			title, kind, locations, rawInput = streamer.announceToolCallPending(req.ToolCallID, req.ToolName, req.RawInput)
		}
	}
	toolCall := PermissionToolCall{
		ToolCallID: req.ToolCallID,
		Title:      title,
		Kind:       kind,
		Status:     "pending",
		Locations:  locations,
		RawInput:   rawInput,
	}
	options := permissionOptions(req.DisallowRemember, req.RememberLabel)
	params := any(RequestPermissionParams{
		SessionID: req.SessionID,
		ToolCall:  toolCall,
		Options:   options,
	})
	if s.protocolV2() {
		params = RequestPermissionParamsV2{
			SessionID: req.SessionID,
			Title:     title,
			Subject:   PermissionSubjectV2{Type: "tool_call", ToolCall: toolCall},
			Options:   options,
		}
	}
	// ACP v2 reports the waiting-for-user window as a foreground state change so
	// clients can render the approval prompt instead of a hung turn.
	restore := s.markForegroundRequiresAction(req.SessionID)
	defer restore()
	raw, err := s.CallClient(ctx, "session/request_permission", params)
	if err != nil {
		return PermissionCancelled, err
	}
	return permissionDecision(raw), nil
}

// markForegroundRequiresAction switches a session's ACP v2 foreground state to
// "requires_action" while the agent waits for the client, returning the restore
// callback. It is a no-op for v1 connections and for sessions without a running
// foreground turn.
func (s *Server) markForegroundRequiresAction(sessionID string) func() {
	if !s.protocolV2() {
		return func() {}
	}
	ms := s.getSession(sessionID)
	if ms == nil {
		return func() {}
	}
	return ms.beginRequiresAction(s)
}

// permissionDecision interprets a request_permission result, failing closed on
// anything that is not a selected, known option.
func permissionDecision(raw json.RawMessage) PermissionDecision {
	if len(bytes.TrimSpace(raw)) == 0 {
		return PermissionCancelled
	}
	var result RequestPermissionResult
	if err := json.Unmarshal(raw, &result); err != nil {
		return PermissionCancelled
	}
	if strings.TrimSpace(result.Outcome.Outcome) != "selected" {
		return PermissionCancelled
	}
	switch result.Outcome.OptionID {
	case PermissionKindAllowOnce:
		return PermissionAllowOnce
	case PermissionKindAllowAlways:
		return PermissionAllowAlways
	case PermissionKindRejectOnce:
		return PermissionRejectOnce
	case PermissionKindRejectAlways:
		return PermissionRejectAlways
	default:
		return PermissionCancelled
	}
}

// CreateElicitation asks the client to render a form and waits for its answer.
func (s *Server) CreateElicitation(ctx context.Context, req ElicitationRequest) (ElicitationResult, error) {
	if !s.ClientCapabilities().ElicitationForm {
		return ElicitationResult{}, errors.New("acp: client did not advertise form elicitation")
	}
	message := strings.TrimSpace(req.Message)
	if message == "" {
		return ElicitationResult{}, errors.New("acp: elicitation message is required")
	}
	if err := ValidateElicitationSchema(req.RequestedSchema); err != nil {
		return ElicitationResult{}, err
	}
	restore := s.markForegroundRequiresAction(req.SessionID)
	defer restore()
	raw, err := s.CallClient(ctx, "elicitation/create", ElicitationCreateParams{
		SessionID:       req.SessionID,
		ToolCallID:      req.ToolCallID,
		Mode:            "form",
		Message:         message,
		RequestedSchema: req.RequestedSchema,
	})
	if err != nil {
		return ElicitationResult{}, err
	}
	return normalizeElicitationResult(raw), nil
}

// normalizeElicitationResult keeps the answer inside the three legal actions;
// anything else becomes "cancel" with no content.
func normalizeElicitationResult(raw json.RawMessage) ElicitationResult {
	var decoded ElicitationCreateResult
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &decoded); err != nil {
			return ElicitationResult{Action: "cancel"}
		}
	}
	switch decoded.Action {
	case "accept", "decline", "cancel":
		return ElicitationResult(decoded)
	default:
		return ElicitationResult{Action: "cancel"}
	}
}
