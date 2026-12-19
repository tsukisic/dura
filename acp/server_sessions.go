package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/tsukisic/dura/agent"
)

func (s *Server) maybeAdvertiseCommands(method string, params json.RawMessage, result any) {
	if s.protocolV2() {
		// ACP v2 inlines availableCommands in the session result, so a pushed
		// available_commands_update would advertise the same list twice.
		if method == "session/load" || method == "session/resume" {
			s.publishBackgroundSnapshot(params)
		}
		return
	}
	var sessionID string
	switch method {
	case "session/new":
		if r, ok := result.(NewSessionResult); ok {
			sessionID = r.SessionID
		}
	case "session/fork":
		if r, ok := result.(ForkSessionResult); ok {
			sessionID = r.SessionID
		}
	case "session/load", "session/resume":
		var p SessionIDParams
		if err := json.Unmarshal(params, &p); err == nil {
			sessionID = p.SessionID
		}
	default:
		return
	}
	if strings.TrimSpace(sessionID) == "" {
		return
	}
	ms := s.getSession(sessionID)
	if ms == nil {
		return
	}
	handler, ok := ms.handle.(SlashCommandHandler)
	if !ok {
		return
	}
	cmds := handler.AvailableCommands()
	if len(cmds) == 0 {
		return
	}
	_ = s.sendUpdate(sessionID, AvailableCommandsUpdateNotification{
		SessionUpdate:     "available_commands_update",
		AvailableCommands: cmds,
	}, nil)
}

func (s *Server) publishBackgroundSnapshot(params json.RawMessage) {
	var p SessionIDParams
	if err := json.Unmarshal(params, &p); err != nil {
		return
	}
	if ms := s.getSession(p.SessionID); ms != nil {
		ms.stateMu.Lock()
		defer ms.stateMu.Unlock()
		if len(ms.backgroundLocked()) != 0 {
			ms.sendStateUpdateLocked(s)
		}
	}
}

func (s *Server) handleNewSession(ctx context.Context, params json.RawMessage) (any, *RPCError) {
	var p NewSessionParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid session/new params: " + err.Error()}
	}
	if strings.TrimSpace(p.CWD) == "" {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "cwd is required"}
	}
	if p.Local != nil && !s.ClientCapabilities().DuraLocal {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "local terminal capability required"}
	}
	handle, err := s.backend.CreateSession(ctx, CreateSessionRequest{
		Local:                 p.Local,
		CWD:                   p.CWD,
		AdditionalDirectories: p.AdditionalDirectories,
		MCPServers:            p.MCPServers,
		ClientCapabilities:    s.ClientCapabilities(),
	})
	if err != nil {
		return nil, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	s.putSession(handle)
	snap := handle.Snapshot()
	if s.protocolV2() {
		return NewSessionResultV2{
			SessionID:         handle.ID(),
			ConfigOptions:     toConfigOptionsV2(snap.ConfigOptions),
			AvailableCommands: availableCommands(handle),
		}, nil
	}
	return NewSessionResult{
		SessionID:     handle.ID(),
		Modes:         snap.Modes,
		Models:        snap.Models,
		ConfigOptions: snap.ConfigOptions,
	}, nil
}

func (s *Server) handleForkSession(ctx context.Context, params json.RawMessage) (any, *RPCError) {
	var p ForkSessionParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid session/fork params: " + err.Error()}
	}
	if strings.TrimSpace(p.SessionID) == "" {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId is required"}
	}
	controller, ok := s.backend.(ForkSessionController)
	if !ok {
		return nil, &RPCError{Code: ErrCodeMethodNotFound, Message: "session/fork is not supported by this agent"}
	}
	handle, err := controller.ForkSession(ctx, ForkSessionRequest{
		SessionID: p.SessionID, EntryID: p.EntryID, BeforeEntry: p.BeforeEntry,
		CWD:                   p.CWD,
		AdditionalDirectories: p.AdditionalDirectories,
		MCPServers:            p.MCPServers,
		ClientCapabilities:    s.ClientCapabilities(),
	})
	if err != nil {
		if errors.Is(err, ErrSessionNotFound) {
			return nil, &RPCError{Code: ErrCodeResourceNotFound, Message: err.Error()}
		}
		return nil, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	s.putSession(handle)
	snap := handle.Snapshot()
	if s.protocolV2() {
		return ForkSessionResultV2{
			SessionID:         handle.ID(),
			ConfigOptions:     toConfigOptionsV2(snap.ConfigOptions),
			AvailableCommands: availableCommands(handle),
		}, nil
	}
	return ForkSessionResult{
		SessionID:     handle.ID(),
		Modes:         snap.Modes,
		Models:        snap.Models,
		ConfigOptions: snap.ConfigOptions,
	}, nil
}

func (s *Server) handleLoadSession(ctx context.Context, params json.RawMessage) (LoadSessionResult, *RPCError) {
	var p LoadSessionParams
	if err := json.Unmarshal(params, &p); err != nil {
		return LoadSessionResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid session/load params: " + err.Error()}
	}
	handle, rpcErr := s.openOrReuseSession(ctx, OpenSessionRequest{
		SessionID:             p.SessionID,
		CWD:                   p.CWD,
		AdditionalDirectories: p.AdditionalDirectories,
		MCPServers:            p.MCPServers,
		ClientCapabilities:    s.ClientCapabilities(),
	})
	if rpcErr != nil {
		return LoadSessionResult{}, rpcErr
	}
	s.replayHistory(handle.ID(), handle.Messages())
	snap := handle.Snapshot()
	return LoadSessionResult{
		Modes:         snap.Modes,
		Models:        snap.Models,
		ConfigOptions: snap.ConfigOptions,
	}, nil
}

func (s *Server) handleResumeSession(ctx context.Context, params json.RawMessage) (any, *RPCError) {
	var p ResumeSessionParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid session/resume params: " + err.Error()}
	}
	handle, rpcErr := s.openOrReuseSession(ctx, OpenSessionRequest{
		SessionID:             p.SessionID,
		CWD:                   p.CWD,
		AdditionalDirectories: p.AdditionalDirectories,
		MCPServers:            p.MCPServers,
		ClientCapabilities:    s.ClientCapabilities(),
	})
	if rpcErr != nil {
		return nil, rpcErr
	}
	snap := handle.Snapshot()
	if s.protocolV2() {
		if p.ReplayFrom != nil && strings.EqualFold(strings.TrimSpace(p.ReplayFrom.Type), "start") {
			s.replayHistory(handle.ID(), handle.Messages())
			_ = s.sendUpdate(handle.ID(), ReplayCompleteNotification{SessionUpdate: "replay_complete"}, nil)
		}
		return ResumeSessionResultV2{
			SessionID:         handle.ID(),
			ConfigOptions:     toConfigOptionsV2(snap.ConfigOptions),
			AvailableCommands: availableCommands(handle),
		}, nil
	}
	return ResumeSessionResult{
		Modes:         snap.Modes,
		Models:        snap.Models,
		ConfigOptions: snap.ConfigOptions,
	}, nil
}

// availableCommands inlines the session's slash commands in an ACP v2 session
// result. A session that cannot handle slash commands advertises none.
func availableCommands(handle SessionHandle) []AvailableCommand {
	handler, ok := handle.(SlashCommandHandler)
	if !ok {
		return []AvailableCommand{}
	}
	cmds := handler.AvailableCommands()
	if cmds == nil {
		return []AvailableCommand{}
	}
	return cmds
}

func (s *Server) openOrReuseSession(ctx context.Context, req OpenSessionRequest) (SessionHandle, *RPCError) {
	if strings.TrimSpace(req.SessionID) == "" {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId is required"}
	}
	if existing := s.getSession(req.SessionID); existing != nil {
		return existing.handle, nil
	}
	handle, err := s.backend.OpenSession(ctx, req)
	if err != nil {
		if errors.Is(err, ErrSessionNotFound) {
			return nil, &RPCError{Code: ErrCodeResourceNotFound, Message: err.Error()}
		}
		return nil, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	s.putSession(handle)
	return handle, nil
}

func (s *Server) replayHistory(sessionID string, messages []agent.Message) {
	meta := map[string]any{"isReplay": true}
	for _, msg := range messages {
		switch msg.Role {
		case "user":
			for _, block := range msg.Content {
				if cb, ok := agentBlockToContentBlock(block); ok {
					_ = s.sendUpdate(sessionID, MessageChunkUpdate{
						SessionUpdate: "user_message_chunk",
						Content:       cb,
					}, meta)
				}
			}
		case "assistant":
			for _, block := range msg.Content {
				switch block.Type {
				case "text":
					if block.Text != "" {
						_ = s.sendUpdate(sessionID, MessageChunkUpdate{
							SessionUpdate: "agent_message_chunk",
							Content:       ContentBlock{Type: "text", Text: block.Text},
						}, meta)
					}
				case "thinking":
					if block.Text != "" {
						_ = s.sendUpdate(sessionID, MessageChunkUpdate{
							SessionUpdate: "agent_thought_chunk",
							Content:       ContentBlock{Type: "text", Text: block.Text},
						}, meta)
					}
				}
			}
		}
	}
}

func (s *Server) handleListSessions(ctx context.Context, params json.RawMessage) (ListSessionsResult, *RPCError) {
	var p ListSessionsParams
	if len(params) > 0 {
		if err := json.Unmarshal(params, &p); err != nil {
			return ListSessionsResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid session/list params: " + err.Error()}
		}
	}
	items, err := s.backend.ListSessions(ctx, p.CWD)
	if err != nil {
		return ListSessionsResult{}, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	if items == nil {
		items = []SessionInfo{}
	}
	return ListSessionsResult{Sessions: items}, nil
}

func (s *Server) handleCancelSession(ctx context.Context, params json.RawMessage) (map[string]any, *RPCError) {
	var p SessionIDParams
	if err := json.Unmarshal(params, &p); err != nil || strings.TrimSpace(p.SessionID) == "" {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId is required"}
	}
	if canceler, ok := s.backend.(CancelSessionController); ok {
		if err := canceler.CancelSessionForConn(ctx, p.SessionID); err != nil {
			return nil, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
		}
	}
	if ms := s.getSession(p.SessionID); ms != nil {
		ms.cancelActiveTurn()
	}
	return map[string]any{}, nil
}

func (s *Server) handleCloseSession(ctx context.Context, params json.RawMessage) (map[string]any, *RPCError) {
	var p SessionIDParams
	if err := json.Unmarshal(params, &p); err != nil || strings.TrimSpace(p.SessionID) == "" {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId is required"}
	}
	if ctrl, ok := s.backend.(PreMutationSessionController); ok {
		if err := ctrl.CloseSessionForConn(ctx, p.SessionID); err != nil {
			return nil, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
		}
		if ms := s.takeSession(p.SessionID); ms != nil {
			if done := ms.cancelActiveTurn(); done != nil {
				<-done
			}
		}
		return map[string]any{}, nil
	}
	ms := s.takeSession(p.SessionID)
	if ms == nil {
		return map[string]any{}, nil
	}
	if done := ms.cancelActiveTurn(); done != nil {
		<-done
	}
	if err := ms.handle.Close(); err != nil {
		return nil, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	return map[string]any{}, nil
}

func (s *Server) handleDeleteSession(ctx context.Context, params json.RawMessage) (map[string]any, *RPCError) {
	var p SessionIDParams
	if err := json.Unmarshal(params, &p); err != nil || strings.TrimSpace(p.SessionID) == "" {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId is required"}
	}
	if ctrl, ok := s.backend.(PreMutationSessionController); ok {
		// Pre-mutation consultation: reject BEFORE touching local connection map
		// or canceling/closing handles so peer connections remain completely untouched.
		if err := ctrl.DeleteSessionForConn(ctx, p.SessionID); err != nil {
			if errors.Is(err, ErrSessionNotFound) {
				s.takeSession(p.SessionID)
				return map[string]any{}, nil
			}
			return nil, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
		}
		if ms := s.takeSession(p.SessionID); ms != nil {
			if done := ms.cancelActiveTurn(); done != nil {
				<-done
			}
		}
		return map[string]any{}, nil
	}
	if ms := s.takeSession(p.SessionID); ms != nil {
		if done := ms.cancelActiveTurn(); done != nil {
			<-done
		}
		_ = ms.handle.Close()
	}
	if err := s.backend.DeleteSession(ctx, p.SessionID); err != nil && !errors.Is(err, ErrSessionNotFound) {
		return nil, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	return map[string]any{}, nil
}

func (s *Server) handleSetModel(ctx context.Context, params json.RawMessage) (map[string]any, *RPCError) {
	var p SetModelParams
	if err := json.Unmarshal(params, &p); err != nil || p.SessionID == "" || p.ModelID == "" {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId and modelId are required"}
	}
	ms := s.getSession(p.SessionID)
	if ms == nil {
		return nil, &RPCError{Code: ErrCodeResourceNotFound, Message: "session not found"}
	}
	snap, err := ms.handle.SetModel(ctx, p.ModelID)
	if err != nil {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: err.Error()}
	}
	if len(snap.ConfigOptions) > 0 {
		if s.protocolV2() {
			s.sendConfigOptionsV2(p.SessionID, snap.ConfigOptions)
		} else {
			_ = s.sendUpdate(p.SessionID, ConfigOptionUpdateNotification{
				SessionUpdate: "config_option_update",
				ConfigOptions: snap.ConfigOptions,
			}, nil)
		}
	}
	return map[string]any{}, nil
}

func (s *Server) handleSetMode(ctx context.Context, params json.RawMessage) (map[string]any, *RPCError) {
	var p SetModeParams
	if err := json.Unmarshal(params, &p); err != nil || p.SessionID == "" || p.ModeID == "" {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId and modeId are required"}
	}
	ms := s.getSession(p.SessionID)
	if ms == nil {
		return nil, &RPCError{Code: ErrCodeResourceNotFound, Message: "session not found"}
	}
	snap, err := ms.handle.SetMode(ctx, p.ModeID)
	if err != nil {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: err.Error()}
	}
	_ = s.sendUpdate(p.SessionID, CurrentModeUpdateNotification{
		SessionUpdate: "current_mode_update",
		CurrentModeID: p.ModeID,
	}, nil)
	if len(snap.ConfigOptions) > 0 {
		if s.protocolV2() {
			s.sendConfigOptionsV2(p.SessionID, snap.ConfigOptions)
		} else {
			_ = s.sendUpdate(p.SessionID, ConfigOptionUpdateNotification{
				SessionUpdate: "config_option_update",
				ConfigOptions: snap.ConfigOptions,
			}, nil)
		}
	}
	return map[string]any{}, nil
}

func (s *Server) handleSetConfigOption(ctx context.Context, params json.RawMessage) (any, *RPCError) {
	var p SetConfigOptionParams
	if err := json.Unmarshal(params, &p); err != nil || p.SessionID == "" || p.ConfigID == "" {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId and configId are required"}
	}
	ms := s.getSession(p.SessionID)
	if ms == nil {
		return nil, &RPCError{Code: ErrCodeResourceNotFound, Message: "session not found"}
	}
	strVal, err := decodeConfigOptionValue(p.Type, p.Value)
	if err != nil {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: err.Error()}
	}
	var (
		snap SessionSnapshot
	)
	switch p.ConfigID {
	case "model":
		snap, err = ms.handle.SetModel(ctx, strVal)
	case "thought_level":
		snap, err = ms.handle.SetThinking(ctx, strVal)
	case "mode":
		snap, err = ms.handle.SetMode(ctx, strVal)
		if err == nil {
			if s.protocolV2() {
				// ACP v2 dropped modes; the refreshed config options carry the
				// active mode instead.
				s.sendConfigOptionsV2(p.SessionID, snap.ConfigOptions)
			} else {
				_ = s.sendUpdate(p.SessionID, CurrentModeUpdateNotification{
					SessionUpdate: "current_mode_update",
					CurrentModeID: strVal,
				}, nil)
			}
		}
	case "approval":
		setter, ok := ms.handle.(ApprovalModeSetter)
		if !ok {
			return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "session does not support an approval mode"}
		}
		snap, err = setter.SetApprovalMode(ctx, strVal)
	default:
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: fmt.Sprintf("unknown config option %q", p.ConfigID)}
	}
	if err != nil {
		return nil, &RPCError{Code: ErrCodeInvalidParams, Message: err.Error()}
	}
	if s.protocolV2() {
		return SetConfigOptionResultV2{ConfigOptions: toConfigOptionsV2(snap.ConfigOptions)}, nil
	}
	return SetConfigOptionResult{ConfigOptions: snap.ConfigOptions}, nil
}

// decodeConfigOptionValue accepts the string values ACP v1 clients send plus the
// boolean literal an ACP v2 client may send for a "boolean" option.
func decodeConfigOptionValue(optionType string, value json.RawMessage) (string, error) {
	switch strings.TrimSpace(optionType) {
	case "", "id", "select", "boolean":
	default:
		return "", fmt.Errorf("unsupported config option type %q", optionType)
	}
	var str string
	if err := json.Unmarshal(value, &str); err == nil {
		return str, nil
	}
	var flag bool
	if err := json.Unmarshal(value, &flag); err == nil {
		return strconv.FormatBool(flag), nil
	}
	return "", errors.New("string config option value required")
}

// sendConfigOptionsV2 pushes refreshed config options in the ACP v2 shape.
func (s *Server) sendConfigOptionsV2(sessionID string, options []SessionConfigOption) {
	if len(options) == 0 {
		return
	}
	_ = s.sendUpdate(sessionID, ConfigOptionUpdateNotificationV2{
		SessionUpdate: "config_option_update",
		ConfigOptions: toConfigOptionsV2(options),
	}, nil)
}
