package acp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

// ErrSessionNotFound indicates an unknown session ID.
var ErrSessionNotFound = errors.New("acp: session not found")

// CreateSessionRequest carries inputs from ACP session/new.
type CreateSessionRequest struct {
	CWD                   string
	AdditionalDirectories []string
	MCPServers            []MCPServerConfig
	// ClientCapabilities is the interactive feature set the connection declared
	// during initialize; sessions use it to decide what they may ask the client.
	ClientCapabilities ClientCapabilities
}

// OpenSessionRequest carries inputs from ACP session/load or session/resume.
type OpenSessionRequest struct {
	SessionID             string
	CWD                   string
	AdditionalDirectories []string
	MCPServers            []MCPServerConfig
	ClientCapabilities    ClientCapabilities
}

// ForkSessionRequest carries inputs from ACP session/fork: the source session
// to branch from plus the host configuration of the new session.
type ForkSessionRequest struct {
	SessionID             string
	CWD                   string
	AdditionalDirectories []string
	MCPServers            []MCPServerConfig
	ClientCapabilities    ClientCapabilities
}

// SessionSnapshot captures the session's current model, mode, and config metadata.
type SessionSnapshot struct {
	Modes         *SessionModeState
	Models        *SessionModelState
	ConfigOptions []SessionConfigOption
	ContextWindow int64
	// SessionCostUSD is the cumulative known cost; nil means unknown.
	SessionCostUSD *float64
}

// SessionHandle represents one open agent session managed by the ACP server.
type SessionHandle interface {
	ID() string
	CWD() string
	Snapshot() SessionSnapshot
	Messages() []agent.Message
	SetModel(ctx context.Context, modelID string) (SessionSnapshot, error)
	SetThinking(ctx context.Context, level string) (SessionSnapshot, error)
	SetMode(ctx context.Context, modeID string) (SessionSnapshot, error)
	Prompt(ctx context.Context, msg agent.Message) error
	Abort()
	Subscribe(func(agent.Event)) func()
	Close() error
}

// SlashCommandResult carries the output of an intercepted ACP slash command.
type SlashCommandResult struct {
	Text     string
	Snapshot *SessionSnapshot
}

// TaskResumer is optionally implemented by a SessionHandle that exposes its
// durable tasks and can resume a parked turn.
type TaskResumer interface {
	Tasks(ctx context.Context) (SessionTasksResult, error)
	SignalTask(ctx context.Context, taskID int64, key string, value json.RawMessage) (string, error)
	ResumeTurn(ctx context.Context) error
}

// SlashCommandHandler is optionally implemented by a SessionHandle to advertise
// and execute ACP slash commands without invoking SessionHandle.Prompt.
type SlashCommandHandler interface {
	AvailableCommands() []AvailableCommand
	ExecuteSlashCommand(ctx context.Context, cmdLine string) (SlashCommandResult, bool, error)
}

// Backend bridges ACP lifecycle RPCs to the concrete agent runtime.
type Backend interface {
	AgentInfo() Implementation
	CreateSession(ctx context.Context, req CreateSessionRequest) (SessionHandle, error)
	OpenSession(ctx context.Context, req OpenSessionRequest) (SessionHandle, error)
	ListSessions(ctx context.Context, cwd string) ([]SessionInfo, error)
	DeleteSession(ctx context.Context, sessionID string) error
}

// PreMutationSessionController is optionally implemented by multi-connection
// backends (such as durad's SessionRegistry) to arbitrate session/close and
// session/delete BEFORE Server mutates its local connection session map.
type PreMutationSessionController interface {
	CloseSessionForConn(ctx context.Context, sessionID string) error
	DeleteSessionForConn(ctx context.Context, sessionID string) error
}

// CancelSessionController is optionally implemented by multi-connection
// backends to enforce single-driver session/cancel arbitration.
type CancelSessionController interface {
	CancelSessionForConn(ctx context.Context, sessionID string) error
}

// ForkSessionController is optionally implemented by backends that can branch
// a saved or open session into a brand new session.
type ForkSessionController interface {
	ForkSession(ctx context.Context, req ForkSessionRequest) (SessionHandle, error)
}

type managedSession struct {
	handle SessionHandle

	turnMu     sync.Mutex
	turnActive bool
	turnCancel context.CancelFunc
	turnDone   chan struct{}
	// streamer is the turn currently streaming updates for this session; it is
	// the only place that knows which tool calls the client already saw.
	streamer *turnStreamer
}

func (m *managedSession) setStreamer(ts *turnStreamer) {
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	m.streamer = ts
}

func (m *managedSession) activeStreamer() *turnStreamer {
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	return m.streamer
}

func (m *managedSession) cancelActiveTurn() <-chan struct{} {
	m.turnMu.Lock()
	defer m.turnMu.Unlock()
	if !m.turnActive {
		return nil
	}
	if m.turnCancel != nil {
		m.turnCancel()
	}
	m.handle.Abort()
	return m.turnDone
}

// Server serves ACP v1 requests over an NDJSON-RPC Transport.
type Server struct {
	backend   Backend
	transport *Transport
	stderr    io.Writer

	mu       sync.Mutex
	sessions map[string]*managedSession
	wg       sync.WaitGroup

	// Outbound (agent -> client) JSON-RPC requests: reqSeq numbers them and
	// pending matches the client's response frame back to its waiter.
	reqSeq    atomic.Uint64
	pendingMu sync.Mutex
	pending   map[string]chan incomingRPCResponse

	// serveDone is closed when Serve returns so no outbound call can wait for a
	// response that can never arrive.
	serveDone     chan struct{}
	serveDoneOnce sync.Once

	// capsMu guards the capabilities and protocol version declared by initialize.
	capsMu      sync.Mutex
	clientCaps  ClientCapabilities
	clientProto int
}

// NewServer constructs an ACP v1 server writing frames to out and diagnostics to stderr.
func NewServer(backend Backend, in io.Reader, out io.Writer, stderr io.Writer) *Server {
	if stderr == nil {
		stderr = io.Discard
	}
	return &Server{
		backend:   backend,
		transport: NewTransport(in, out),
		stderr:    stderr,
		sessions:  make(map[string]*managedSession),
		pending:   make(map[string]chan incomingRPCResponse),
		serveDone: make(chan struct{}),
	}
}

// Serve processes incoming JSON-RPC frames until EOF or ctx cancellation.
func (s *Server) Serve(ctx context.Context) error {
	serveCtx, cancelServe := context.WithCancel(ctx)
	defer func() {
		// Wake every outbound call first: a prompt blocked on the client would
		// otherwise hold wg.Wait forever once the connection is gone.
		s.serveDoneOnce.Do(func() { close(s.serveDone) })
		cancelServe()
		s.shutdownAll()
		s.wg.Wait()
	}()

	type readResult struct {
		line []byte
		err  error
	}
	lines := make(chan readResult)
	go func() {
		defer close(lines)
		for {
			line, err := s.transport.ReadLine()
			select {
			case lines <- readResult{line: line, err: err}:
			case <-serveCtx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	for {
		select {
		case <-serveCtx.Done():
			return nil
		case res, ok := <-lines:
			if !ok {
				return nil
			}
			if res.err != nil {
				if errors.Is(res.err, io.EOF) {
					return nil
				}
				_, _ = fmt.Fprintf(s.stderr, "acp read error: %v\n", res.err)
				return res.err
			}
			s.handleFrame(serveCtx, res.line)
		}
	}
}

func (s *Server) shutdownAll() {
	s.mu.Lock()
	list := make([]*managedSession, 0, len(s.sessions))
	for id, ms := range s.sessions {
		list = append(list, ms)
		delete(s.sessions, id)
	}
	s.mu.Unlock()

	ctrl, hasPreMutation := s.backend.(PreMutationSessionController)
	for _, ms := range list {
		if setter, ok := ms.handle.(ClientBridgeSetter); ok {
			setter.BindClientBridge(nil)
		}
		if done := ms.cancelActiveTurn(); done != nil {
			<-done
		}
		if hasPreMutation {
			if err := ctrl.CloseSessionForConn(context.Background(), ms.handle.ID()); err != nil {
				_, _ = fmt.Fprintf(s.stderr, "acp close session %s: %v\n", ms.handle.ID(), err)
			}
			continue
		}
		if err := ms.handle.Close(); err != nil {
			_, _ = fmt.Fprintf(s.stderr, "acp close session %s: %v\n", ms.handle.ID(), err)
		}
	}
}

// inboundFrame is any JSON-RPC frame a client may send: a request, a
// notification, or the response to an agent-initiated request.
type inboundFrame struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

func (s *Server) handleFrame(ctx context.Context, line []byte) {
	var req inboundFrame
	if err := json.Unmarshal(line, &req); err != nil {
		_ = s.transport.SendError(nil, ErrCodeParseError, "parse error: "+err.Error(), nil)
		return
	}
	if req.Method == "" {
		if len(req.ID) == 0 {
			return
		}
		if req.Result != nil || req.Error != nil {
			// The client answered an agent-initiated request. A response that
			// arrives after its waiter gave up is dropped silently: sending an
			// error for it would be a protocol violation.
			s.deliverRPCResponse(req.ID, incomingRPCResponse{Result: req.Result, Err: req.Error})
			return
		}
		_ = s.transport.SendError(req.ID, ErrCodeInvalidRequest, "missing method", nil)
		return
	}

	// Notifications have no id and expect no response.
	isNotification := len(req.ID) == 0 || string(req.ID) == "null"
	if isNotification {
		s.handleNotification(req.Method, req.Params)
		return
	}

	// Run session/prompt asynchronously so session/cancel and other RPCs stay responsive.
	if req.Method == "session/prompt" || req.Method == "session/resume_turn" {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			var (
				result any
				rpcErr *RPCError
			)
			if req.Method == "session/prompt" {
				result, rpcErr = s.handlePrompt(ctx, req.Params)
			} else {
				result, rpcErr = s.handleResumeTurn(ctx, req.Params)
			}
			if rpcErr != nil {
				_ = s.transport.SendError(req.ID, rpcErr.Code, rpcErr.Message, rpcErr.Data)
				return
			}
			_ = s.transport.SendResponse(req.ID, result)
		}()
		return
	}

	result, rpcErr := s.dispatchRequest(ctx, req.Method, req.Params)
	if rpcErr != nil {
		_ = s.transport.SendError(req.ID, rpcErr.Code, rpcErr.Message, rpcErr.Data)
		return
	}
	_ = s.transport.SendResponse(req.ID, result)
	s.maybeAdvertiseCommands(req.Method, req.Params, result)
}

func (s *Server) maybeAdvertiseCommands(method string, params json.RawMessage, result any) {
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

func (s *Server) handleNotification(method string, params json.RawMessage) {
	switch method {
	case "session/cancel":
		var p SessionIDParams
		if err := json.Unmarshal(params, &p); err != nil || strings.TrimSpace(p.SessionID) == "" {
			return
		}
		if canceler, ok := s.backend.(CancelSessionController); ok {
			if err := canceler.CancelSessionForConn(context.Background(), p.SessionID); err != nil {
				return
			}
		}
		if ms := s.getSession(p.SessionID); ms != nil {
			ms.cancelActiveTurn()
		}
	case "notifications/initialized", "initialized":
		// No-op lifecycle notification.
	}
}

func (s *Server) dispatchRequest(ctx context.Context, method string, params json.RawMessage) (any, *RPCError) {
	switch method {
	case "initialize":
		return s.handleInitialize(params)
	case "authenticate":
		return map[string]any{}, nil
	case "session/new":
		return s.handleNewSession(ctx, params)
	case "session/fork":
		return s.handleForkSession(ctx, params)
	case "session/load":
		return s.handleLoadSession(ctx, params)
	case "session/resume":
		return s.handleResumeSession(ctx, params)
	case "session/list":
		return s.handleListSessions(ctx, params)
	case "session/close":
		return s.handleCloseSession(ctx, params)
	case "session/delete":
		return s.handleDeleteSession(ctx, params)
	case "session/cancel":
		return s.handleCancelSession(ctx, params)
	case "session/set_model":
		return s.handleSetModel(ctx, params)
	case "session/set_mode":
		return s.handleSetMode(ctx, params)
	case "session/set_config_option":
		return s.handleSetConfigOption(ctx, params)
	case "session/tasks":
		return s.handleSessionTasks(ctx, params)
	case "session/signal_task":
		return s.handleSessionSignalTask(ctx, params)
	default:
		return nil, &RPCError{Code: ErrCodeMethodNotFound, Message: fmt.Sprintf("method not found: %s", method)}
	}
}

func (s *Server) handleInitialize(params json.RawMessage) (InitializeResult, *RPCError) {
	var p InitializeParams
	if len(params) > 0 {
		if err := json.Unmarshal(params, &p); err != nil {
			return InitializeResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid initialize params: " + err.Error()}
		}
	}
	s.recordClientHandshake(p)
	info := s.backend.AgentInfo()
	if info.Name == "" {
		info.Name = "dura"
	}
	if info.Title == "" {
		info.Title = "Dura"
	}
	if info.Version == "" {
		info.Version = "devel"
	}
	var forkCapability *struct{}
	if _, ok := s.backend.(ForkSessionController); ok {
		forkCapability = &struct{}{}
	}
	return InitializeResult{
		ProtocolVersion: ProtocolVersion,
		AgentInfo:       &info,
		AgentCapabilities: AgentCapabilities{
			LoadSession: true,
			PromptCapabilities: PromptCapabilities{
				Image:           true,
				Audio:           false,
				EmbeddedContext: true,
			},
			MCPCapabilities: MCPCapabilities{
				HTTP: true,
				SSE:  false,
				ACP:  false,
			},
			SessionCapabilities: SessionCapabilities{
				List:   &struct{}{},
				Resume: &struct{}{},
				Close:  &struct{}{},
				Delete: &struct{}{},
				Fork:   forkCapability,
			},
		},
		AuthMethods: []AuthMethod{},
	}, nil
}

func (s *Server) handleNewSession(ctx context.Context, params json.RawMessage) (NewSessionResult, *RPCError) {
	var p NewSessionParams
	if err := json.Unmarshal(params, &p); err != nil {
		return NewSessionResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid session/new params: " + err.Error()}
	}
	if strings.TrimSpace(p.CWD) == "" {
		return NewSessionResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "cwd is required"}
	}
	handle, err := s.backend.CreateSession(ctx, CreateSessionRequest{
		CWD:                   p.CWD,
		AdditionalDirectories: p.AdditionalDirectories,
		MCPServers:            p.MCPServers,
		ClientCapabilities:    s.ClientCapabilities(),
	})
	if err != nil {
		return NewSessionResult{}, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	s.putSession(handle)
	snap := handle.Snapshot()
	return NewSessionResult{
		SessionID:     handle.ID(),
		Modes:         snap.Modes,
		Models:        snap.Models,
		ConfigOptions: snap.ConfigOptions,
	}, nil
}

func (s *Server) handleForkSession(ctx context.Context, params json.RawMessage) (ForkSessionResult, *RPCError) {
	var p ForkSessionParams
	if err := json.Unmarshal(params, &p); err != nil {
		return ForkSessionResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid session/fork params: " + err.Error()}
	}
	if strings.TrimSpace(p.SessionID) == "" {
		return ForkSessionResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId is required"}
	}
	controller, ok := s.backend.(ForkSessionController)
	if !ok {
		return ForkSessionResult{}, &RPCError{Code: ErrCodeMethodNotFound, Message: "session/fork is not supported by this agent"}
	}
	handle, err := controller.ForkSession(ctx, ForkSessionRequest{
		SessionID:             p.SessionID,
		CWD:                   p.CWD,
		AdditionalDirectories: p.AdditionalDirectories,
		MCPServers:            p.MCPServers,
		ClientCapabilities:    s.ClientCapabilities(),
	})
	if err != nil {
		if errors.Is(err, ErrSessionNotFound) {
			return ForkSessionResult{}, &RPCError{Code: ErrCodeResourceNotFound, Message: err.Error()}
		}
		return ForkSessionResult{}, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	s.putSession(handle)
	snap := handle.Snapshot()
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

func (s *Server) handleResumeSession(ctx context.Context, params json.RawMessage) (ResumeSessionResult, *RPCError) {
	var p ResumeSessionParams
	if err := json.Unmarshal(params, &p); err != nil {
		return ResumeSessionResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid session/resume params: " + err.Error()}
	}
	handle, rpcErr := s.openOrReuseSession(ctx, OpenSessionRequest{
		SessionID:             p.SessionID,
		CWD:                   p.CWD,
		AdditionalDirectories: p.AdditionalDirectories,
		MCPServers:            p.MCPServers,
		ClientCapabilities:    s.ClientCapabilities(),
	})
	if rpcErr != nil {
		return ResumeSessionResult{}, rpcErr
	}
	snap := handle.Snapshot()
	return ResumeSessionResult{
		Modes:         snap.Modes,
		Models:        snap.Models,
		ConfigOptions: snap.ConfigOptions,
	}, nil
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
		_ = s.sendUpdate(p.SessionID, ConfigOptionUpdateNotification{
			SessionUpdate: "config_option_update",
			ConfigOptions: snap.ConfigOptions,
		}, nil)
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
		_ = s.sendUpdate(p.SessionID, ConfigOptionUpdateNotification{
			SessionUpdate: "config_option_update",
			ConfigOptions: snap.ConfigOptions,
		}, nil)
	}
	return map[string]any{}, nil
}

func (s *Server) handleSetConfigOption(ctx context.Context, params json.RawMessage) (SetConfigOptionResult, *RPCError) {
	var p SetConfigOptionParams
	if err := json.Unmarshal(params, &p); err != nil || p.SessionID == "" || p.ConfigID == "" {
		return SetConfigOptionResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId and configId are required"}
	}
	ms := s.getSession(p.SessionID)
	if ms == nil {
		return SetConfigOptionResult{}, &RPCError{Code: ErrCodeResourceNotFound, Message: "session not found"}
	}
	var strVal string
	if err := json.Unmarshal(p.Value, &strVal); err != nil {
		return SetConfigOptionResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "string config option value required"}
	}
	var (
		snap SessionSnapshot
		err  error
	)
	switch p.ConfigID {
	case "model":
		snap, err = ms.handle.SetModel(ctx, strVal)
	case "thought_level":
		snap, err = ms.handle.SetThinking(ctx, strVal)
	case "mode":
		snap, err = ms.handle.SetMode(ctx, strVal)
		if err == nil {
			_ = s.sendUpdate(p.SessionID, CurrentModeUpdateNotification{
				SessionUpdate: "current_mode_update",
				CurrentModeID: strVal,
			}, nil)
		}
	case "approval":
		setter, ok := ms.handle.(ApprovalModeSetter)
		if !ok {
			return SetConfigOptionResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "session does not support an approval mode"}
		}
		snap, err = setter.SetApprovalMode(ctx, strVal)
	default:
		return SetConfigOptionResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: fmt.Sprintf("unknown config option %q", p.ConfigID)}
	}
	if err != nil {
		return SetConfigOptionResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: err.Error()}
	}
	return SetConfigOptionResult{ConfigOptions: snap.ConfigOptions}, nil
}

func (s *Server) handlePrompt(ctx context.Context, params json.RawMessage) (PromptResult, *RPCError) {
	var p PromptParams
	if err := json.Unmarshal(params, &p); err != nil {
		return PromptResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid session/prompt params: " + err.Error()}
	}
	ms := s.getSession(p.SessionID)
	if ms == nil {
		return PromptResult{}, &RPCError{Code: ErrCodeResourceNotFound, Message: "session not found"}
	}
	msg, err := contentBlocksToAgentMessage(p.Prompt)
	if err != nil {
		return PromptResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: err.Error()}
	}

	turnCtx, finishTurn, rpcErr := ms.beginTurn(ctx)
	if rpcErr != nil {
		return PromptResult{}, rpcErr
	}
	defer finishTurn()

	// Subscribe before any work so slash commands that drive durable work (such
	// as /compact) can stream their progress updates to the client.
	snapshot := ms.handle.Snapshot()
	streamer := newTurnStreamer(s, p.SessionID, snapshot.ContextWindow, ms.handle.CWD(), snapshot.SessionCostUSD)
	ms.setStreamer(streamer)
	defer ms.setStreamer(nil)
	unsubscribe := ms.handle.Subscribe(streamer.onEvent)
	defer unsubscribe()

	if slashHandler, ok := ms.handle.(SlashCommandHandler); ok && len(p.Prompt) == 1 && p.Prompt[0].Type == "text" {
		if trimmed := strings.TrimSpace(p.Prompt[0].Text); strings.HasPrefix(trimmed, "/") {
			res, handled, cmdErr := slashHandler.ExecuteSlashCommand(turnCtx, trimmed)
			if handled {
				if turnCtx.Err() != nil || errors.Is(cmdErr, context.Canceled) {
					return PromptResult{StopReason: "cancelled"}, nil
				}
				if cmdErr != nil {
					return PromptResult{}, &RPCError{Code: ErrCodeInternalError, Message: cmdErr.Error()}
				}
				if res.Text != "" {
					_ = s.sendUpdate(p.SessionID, MessageChunkUpdate{
						SessionUpdate: "agent_message_chunk",
						MessageID:     newShortID(),
						Content:       ContentBlock{Type: "text", Text: res.Text},
					}, nil)
				}
				if res.Snapshot != nil {
					if res.Snapshot.Modes != nil && res.Snapshot.Modes.CurrentModeID != "" {
						_ = s.sendUpdate(p.SessionID, CurrentModeUpdateNotification{
							SessionUpdate: "current_mode_update",
							CurrentModeID: res.Snapshot.Modes.CurrentModeID,
						}, nil)
					}
					if len(res.Snapshot.ConfigOptions) > 0 {
						_ = s.sendUpdate(p.SessionID, ConfigOptionUpdateNotification{
							SessionUpdate: "config_option_update",
							ConfigOptions: res.Snapshot.ConfigOptions,
						}, nil)
					}
				}
				return PromptResult{StopReason: "end_turn"}, nil
			}
		}
	}

	promptErr := ms.handle.Prompt(turnCtx, msg)

	cancelled := turnCtx.Err() != nil || errors.Is(promptErr, context.Canceled) || streamer.wasAborted()
	if cancelled {
		return PromptResult{
			StopReason: "cancelled",
			Usage:      streamer.usage(),
		}, nil
	}
	if errors.Is(promptErr, sdk.ErrSessionParked) {
		// The turn parked on a durable checkpoint; it resumes explicitly.
		return PromptResult{StopReason: "parked", Usage: streamer.usage()}, nil
	}
	if promptErr != nil {
		return PromptResult{}, &RPCError{Code: ErrCodeInternalError, Message: promptErr.Error()}
	}
	return PromptResult{
		StopReason: streamer.stopReason(),
		Usage:      streamer.usage(),
	}, nil
}

func (s *Server) sessionResumer(sessionID string) (*managedSession, TaskResumer, *RPCError) {
	ms := s.getSession(sessionID)
	if ms == nil {
		return nil, nil, &RPCError{Code: ErrCodeResourceNotFound, Message: "session not found"}
	}
	resumer, ok := ms.handle.(TaskResumer)
	if !ok {
		return nil, nil, &RPCError{Code: ErrCodeInvalidRequest, Message: "session does not support durable task controls"}
	}
	return ms, resumer, nil
}

func (s *Server) handleSessionTasks(ctx context.Context, params json.RawMessage) (SessionTasksResult, *RPCError) {
	var p SessionTasksParams
	if err := json.Unmarshal(params, &p); err != nil || strings.TrimSpace(p.SessionID) == "" {
		return SessionTasksResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId is required"}
	}
	_, resumer, rpcErr := s.sessionResumer(p.SessionID)
	if rpcErr != nil {
		return SessionTasksResult{}, rpcErr
	}
	result, err := resumer.Tasks(ctx)
	if err != nil {
		return SessionTasksResult{}, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	if result.Tasks == nil {
		result.Tasks = []SessionTaskInfo{}
	}
	return result, nil
}

func (s *Server) handleSessionSignalTask(ctx context.Context, params json.RawMessage) (SessionSignalTaskResult, *RPCError) {
	var p SessionSignalTaskParams
	if err := json.Unmarshal(params, &p); err != nil || strings.TrimSpace(p.SessionID) == "" || p.TaskID <= 0 || p.Key == "" {
		return SessionSignalTaskResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId, taskId and key are required"}
	}
	_, resumer, rpcErr := s.sessionResumer(p.SessionID)
	if rpcErr != nil {
		return SessionSignalTaskResult{}, rpcErr
	}
	result, err := resumer.SignalTask(ctx, p.TaskID, p.Key, p.Value)
	if err != nil {
		return SessionSignalTaskResult{}, &RPCError{Code: ErrCodeInternalError, Message: err.Error()}
	}
	return SessionSignalTaskResult{Result: result}, nil
}

func (s *Server) handleResumeTurn(ctx context.Context, params json.RawMessage) (PromptResult, *RPCError) {
	var p SessionResumeTurnParams
	if err := json.Unmarshal(params, &p); err != nil || strings.TrimSpace(p.SessionID) == "" {
		return PromptResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId is required"}
	}
	ms, resumer, rpcErr := s.sessionResumer(p.SessionID)
	if rpcErr != nil {
		return PromptResult{}, rpcErr
	}
	turnCtx, finishTurn, rpcErr := ms.beginTurn(ctx)
	if rpcErr != nil {
		return PromptResult{}, rpcErr
	}
	defer finishTurn()

	snapshot := ms.handle.Snapshot()
	streamer := newTurnStreamer(s, p.SessionID, snapshot.ContextWindow, ms.handle.CWD(), snapshot.SessionCostUSD)
	ms.setStreamer(streamer)
	defer ms.setStreamer(nil)
	unsubscribe := ms.handle.Subscribe(streamer.onEvent)
	resumeErr := resumer.ResumeTurn(turnCtx)
	unsubscribe()

	switch {
	case turnCtx.Err() != nil || errors.Is(resumeErr, context.Canceled) || streamer.wasAborted():
		return PromptResult{StopReason: "cancelled", Usage: streamer.usage()}, nil
	case errors.Is(resumeErr, sdk.ErrSessionParked):
		return PromptResult{StopReason: "parked", Usage: streamer.usage()}, nil
	case resumeErr != nil:
		return PromptResult{}, &RPCError{Code: ErrCodeInternalError, Message: resumeErr.Error()}
	default:
		return PromptResult{StopReason: streamer.stopReason(), Usage: streamer.usage()}, nil
	}
}

func (ms *managedSession) beginTurn(ctx context.Context) (context.Context, func(), *RPCError) {
	turnCtx, cancelTurn := context.WithCancel(ctx)
	turnDone := make(chan struct{})
	ms.turnMu.Lock()
	if ms.turnActive {
		ms.turnMu.Unlock()
		cancelTurn()
		return nil, nil, &RPCError{Code: ErrCodeInternalError, Message: "session already has an active prompt"}
	}
	ms.turnActive = true
	ms.turnCancel = cancelTurn
	ms.turnDone = turnDone
	ms.turnMu.Unlock()

	finish := func() {
		cancelTurn()
		ms.turnMu.Lock()
		ms.turnActive = false
		ms.turnCancel = nil
		ms.turnDone = nil
		ms.turnMu.Unlock()
		close(turnDone)
	}
	return turnCtx, finish, nil
}

func (s *Server) sendUpdate(sessionID string, update any, meta map[string]any) error {
	return s.transport.SendNotification("session/update", SessionNotification{
		SessionID: sessionID,
		Update:    update,
		Meta:      meta,
	})
}

func (s *Server) putSession(handle SessionHandle) {
	s.mu.Lock()
	s.sessions[handle.ID()] = &managedSession{handle: handle}
	s.mu.Unlock()
	if setter, ok := handle.(ClientBridgeSetter); ok {
		setter.BindClientBridge(s)
	}
}

func (s *Server) getSession(id string) *managedSession {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions[id]
}

func (s *Server) takeSession(id string) *managedSession {
	s.mu.Lock()
	ms := s.sessions[id]
	delete(s.sessions, id)
	s.mu.Unlock()
	if ms != nil {
		if setter, ok := ms.handle.(ClientBridgeSetter); ok {
			setter.BindClientBridge(nil)
		}
	}
	return ms
}

// turnStreamer translates agent.Event streams into ACP v1 session/update notifications.
type turnStreamer struct {
	server        *Server
	sessionID     string
	contextWindow int64
	cwd           string

	mu              sync.Mutex
	currentMsgID    string
	streamedText    bool
	streamedThought bool
	aborted         bool
	lastStopReason  string
	hasUsage        bool
	totalUsage      agent.Usage
	hasCost         bool
	cumulativeCost  float64
	// Compaction IDs are tracked per foreground/background scope so a background
	// summary cannot overwrite the ID of a foreground /compact.
	foregroundCompactionID string
	backgroundCompactionID string

	toolInfo      map[string]toolCallMeta
	toolOutput    map[string]string
	toolOpened    map[string]bool
	toolLocations map[string][]ToolCallLocation
}

type toolCallMeta struct {
	name     string
	title    string
	kind     string
	rawInput any
}

func newTurnStreamer(server *Server, sessionID string, contextWindow int64, cwd string, sessionCostUSD *float64) *turnStreamer {
	s := &turnStreamer{
		server:        server,
		sessionID:     sessionID,
		contextWindow: contextWindow,
		cwd:           cwd,
		toolInfo:      make(map[string]toolCallMeta),
		toolOutput:    make(map[string]string),
		toolOpened:    make(map[string]bool),
		toolLocations: make(map[string][]ToolCallLocation),
	}
	// A nil session cost means unknown; never report it as zero.
	if sessionCostUSD != nil {
		s.hasCost = true
		s.cumulativeCost = *sessionCostUSD
	}
	return s
}

func (ts *turnStreamer) onEvent(ev agent.Event) {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	if ev.Aborted {
		ts.aborted = true
	}

	switch ev.Type {
	case agent.EventMessageStart:
		ts.currentMsgID = newShortID()
		ts.streamedText = false
		ts.streamedThought = false

	case agent.EventMessageDelta:
		if ev.Block == nil {
			return
		}
		if ts.currentMsgID == "" {
			ts.currentMsgID = newShortID()
		}
		switch ev.Block.Type {
		case "text":
			if ev.Block.Text != "" {
				ts.streamedText = true
				_ = ts.server.sendUpdate(ts.sessionID, MessageChunkUpdate{
					SessionUpdate: "agent_message_chunk",
					MessageID:     ts.currentMsgID,
					Content:       ContentBlock{Type: "text", Text: ev.Block.Text},
				}, nil)
			}
		case "thinking":
			if ev.Block.Text != "" {
				ts.streamedThought = true
				_ = ts.server.sendUpdate(ts.sessionID, MessageChunkUpdate{
					SessionUpdate: "agent_thought_chunk",
					MessageID:     ts.currentMsgID,
					Content:       ContentBlock{Type: "text", Text: ev.Block.Text},
				}, nil)
			}
		}

	case agent.EventMessageEnd:
		if ev.Message == nil || ev.Message.Role != "assistant" {
			return
		}
		if ts.currentMsgID == "" {
			ts.currentMsgID = newShortID()
		}
		for _, block := range ev.Message.Content {
			switch block.Type {
			case "text":
				if !ts.streamedText && block.Text != "" {
					_ = ts.server.sendUpdate(ts.sessionID, MessageChunkUpdate{
						SessionUpdate: "agent_message_chunk",
						MessageID:     ts.currentMsgID,
						Content:       ContentBlock{Type: "text", Text: block.Text},
					}, nil)
				}
			case "thinking":
				if !ts.streamedThought && block.Text != "" {
					_ = ts.server.sendUpdate(ts.sessionID, MessageChunkUpdate{
						SessionUpdate: "agent_thought_chunk",
						MessageID:     ts.currentMsgID,
						Content:       ContentBlock{Type: "text", Text: block.Text},
					}, nil)
				}
			case "tool_call":
				meta := buildToolCallMeta(block.Name, block.Arguments)
				ts.toolInfo[block.ID] = meta
			}
		}

	case agent.EventCompactionStart:
		id := newCompactionID()
		ts.setCompactionID(ev.Background, id)
		_ = ts.server.sendUpdate(ts.sessionID, CompactionUpdateNotification{
			SessionUpdate: "compaction_update",
			CompactionID:  id,
			Status:        "in_progress",
		}, nil)

	case agent.EventCompactionEnd:
		id := ts.takeCompactionID(ev.Background)
		if id == "" {
			id = newCompactionID()
		}
		notification := CompactionUpdateNotification{
			SessionUpdate: "compaction_update",
			CompactionID:  id,
			Status:        "completed",
			Error:         ev.Error,
		}
		switch {
		case ev.Aborted:
			notification.Status = "cancelled"
		case ev.Error != "" && strings.Contains(ev.Error, transcript.ErrNothingToCompact.Error()):
			// A no-op compaction is not a failure; nothing was compacted.
			notification.Status = "cancelled"
		case ev.Error != "":
			notification.Status = "failed"
		}
		if ev.Message != nil {
			for _, block := range ev.Message.Content {
				if block.Type == "text" && block.Text != "" {
					notification.Summary = append(notification.Summary, ContentBlock{Type: "text", Text: block.Text})
				}
			}
		}
		_ = ts.server.sendUpdate(ts.sessionID, notification, nil)

	case agent.EventToolExecutionStart:
		id := ev.ToolCallID
		if id == "" {
			return
		}
		meta, ok := ts.toolInfo[id]
		if !ok {
			meta = buildToolCallMeta(ev.ToolName, nil)
			ts.toolInfo[id] = meta
		}
		if meta.name == "" {
			meta.name = ev.ToolName
		}
		if meta.title == "" {
			meta.title = ev.ToolName
		}
		if ts.toolOpened[id] {
			// The call was already announced (for example as a pending approval),
			// so this is a state change and never a second tool_call.
			_ = ts.server.sendUpdate(ts.sessionID, ToolCallUpdateNotification{
				SessionUpdate: "tool_call_update",
				ToolCallID:    id,
				Status:        "in_progress",
			}, nil)
			return
		}
		ts.toolOpened[id] = true
		locations := toolCallLocations(ts.cwd, meta.rawInput)
		if len(locations) > 0 {
			ts.toolLocations[id] = locations
		}
		_ = ts.server.sendUpdate(ts.sessionID, ToolCallUpdateNotification{
			SessionUpdate: "tool_call",
			ToolCallID:    id,
			Title:         meta.title,
			Name:          meta.name,
			Kind:          meta.kind,
			Status:        "in_progress",
			Locations:     locations,
			RawInput:      meta.rawInput,
		}, nil)

	case agent.EventToolExecutionDelta:
		id := ev.ToolCallID
		if id == "" || ev.Output == "" {
			return
		}
		const maxStreamedToolChars = 64 * 1024
		acc := ts.toolOutput[id] + ev.Output
		if len(acc) > maxStreamedToolChars {
			acc = acc[len(acc)-maxStreamedToolChars:]
		}
		ts.toolOutput[id] = acc
		if !ts.toolOpened[id] {
			meta := ts.toolInfo[id]
			if meta.name == "" {
				meta = buildToolCallMeta(ev.ToolName, nil)
			}
			ts.toolOpened[id] = true
			_ = ts.server.sendUpdate(ts.sessionID, ToolCallUpdateNotification{
				SessionUpdate: "tool_call",
				ToolCallID:    id,
				Title:         meta.title,
				Name:          meta.name,
				Kind:          meta.kind,
				Status:        "in_progress",
				RawInput:      meta.rawInput,
			}, nil)
		}
		_ = ts.server.sendUpdate(ts.sessionID, ToolCallUpdateNotification{
			SessionUpdate: "tool_call_update",
			ToolCallID:    id,
			Status:        "in_progress",
			Content: []ToolCallContent{{
				Type:    "content",
				Content: &ContentBlock{Type: "text", Text: acc},
			}},
		}, nil)

	case agent.EventToolExecutionEnd:
		id := ev.ToolCallID
		if id == "" {
			return
		}
		if !ts.toolOpened[id] {
			meta := ts.toolInfo[id]
			if meta.name == "" {
				meta = buildToolCallMeta(ev.ToolName, nil)
			}
			ts.toolOpened[id] = true
			_ = ts.server.sendUpdate(ts.sessionID, ToolCallUpdateNotification{
				SessionUpdate: "tool_call",
				ToolCallID:    id,
				Title:         meta.title,
				Name:          meta.name,
				Kind:          meta.kind,
				Status:        "in_progress",
				RawInput:      meta.rawInput,
			}, nil)
		}
		status := "completed"
		if ev.Error != "" || (ev.Message != nil && ev.Message.IsError) {
			status = "failed"
		}
		outputText := extractToolResultText(ev)
		var content []ToolCallContent
		if outputText != "" {
			content = []ToolCallContent{{
				Type:    "content",
				Content: &ContentBlock{Type: "text", Text: outputText},
			}}
		}
		locations := ts.toolLocations[id]
		var previewPath string
		preview, hasPreview := decodeToolPreview(ev)
		if hasPreview {
			if resolved := resolveToolLocation(ts.cwd, preview.Path, preview.StartLine); len(resolved) > 0 {
				locations = resolved
				previewPath = resolved[0].Path
			} else if absPath := resolveToolPath(ts.cwd, preview.Path); absPath != "" {
				// Keep the diff anchored even when the preview has no line number.
				previewPath = absPath
			}
			mutating := preview.Name == "edit" || preview.Name == "write"
			if status == "completed" && mutating && previewPath != "" && preview.NewText != nil {
				content = append(content, ToolCallContent{
					Type:    "diff",
					Path:    previewPath,
					OldText: preview.OldText,
					NewText: preview.NewText,
				})
			}
		}
		var rawOutput any
		if outputText != "" {
			rawOutput = map[string]any{"output": outputText, "isError": status == "failed"}
		}
		_ = ts.server.sendUpdate(ts.sessionID, ToolCallUpdateNotification{
			SessionUpdate: "tool_call_update",
			ToolCallID:    id,
			Status:        status,
			Content:       content,
			Locations:     locations,
			RawOutput:     rawOutput,
		}, nil)
		if status == "completed" && hasPreview && preview.Name == planToolName && preview.Plan != nil {
			ts.sendPlan(*preview.Plan)
		}

	case agent.EventTurnEnd:
		if ev.StopReason != "" {
			ts.lastStopReason = ev.StopReason
		}
		if ev.CostUSD != nil {
			ts.hasCost = true
			ts.cumulativeCost += *ev.CostUSD
		}
		if ev.Usage != nil {
			ts.hasUsage = true
			ts.totalUsage.Input += maxInt64(0, ev.Usage.Input)
			ts.totalUsage.Output += maxInt64(0, ev.Usage.Output)
			ts.totalUsage.CacheRead += maxInt64(0, ev.Usage.CacheRead)
			ts.totalUsage.CacheWrite += maxInt64(0, ev.Usage.CacheWrite)
		}
		// A usage_update with zeroed used/size would mislead clients into showing
		// an empty context window, so it is only emitted when both the window and
		// turn usage are known.
		if ts.contextWindow > 0 && ev.Usage != nil {
			used := maxInt64(0, ev.Usage.Input+ev.Usage.CacheRead+ev.Usage.CacheWrite)
			notification := UsageUpdateNotification{
				SessionUpdate: "usage_update",
				Used:          used,
				Size:          ts.contextWindow,
			}
			if ts.hasCost {
				notification.Cost = &UsageCost{Amount: ts.cumulativeCost, Currency: "USD"}
			}
			_ = ts.server.sendUpdate(ts.sessionID, notification, nil)
		}
	}
}

// announceToolCallPending makes sure the client already knows the tool call a
// permission request is about to reference. The returned metadata is what the
// permission payload advertises. Callers must not hold ts.mu.
func (ts *turnStreamer) announceToolCallPending(toolCallID, toolName string, rawInput json.RawMessage) (title, kind string, locations []ToolCallLocation, parsed any) {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	meta, ok := ts.toolInfo[toolCallID]
	if !ok {
		meta = buildToolCallMeta(toolName, rawInput)
		if meta.name == "" {
			meta.name = toolName
		}
		if meta.title == "" {
			meta.title = toolName
		}
		ts.toolInfo[toolCallID] = meta
	}
	locations = ts.toolLocations[toolCallID]
	if toolCallID != "" && !ts.toolOpened[toolCallID] {
		locations = toolCallLocations(ts.cwd, meta.rawInput)
		if len(locations) > 0 {
			ts.toolLocations[toolCallID] = locations
		}
		ts.toolOpened[toolCallID] = true
		update := ToolCallUpdateNotification{
			SessionUpdate: "tool_call",
			ToolCallID:    toolCallID,
			Title:         meta.title,
			Name:          meta.name,
			Kind:          meta.kind,
			Status:        "pending",
			Locations:     locations,
			RawInput:      meta.rawInput,
		}
		if ts.server.protocolV2() {
			// ACP v2 announces tool calls as per-call updates; 2A keeps the v1
			// tool_call shape for the initial announcement.
			update.SessionUpdate = "tool_call_update"
		}
		_ = ts.server.sendUpdate(ts.sessionID, update, nil)
	}
	return meta.title, meta.kind, locations, meta.rawInput
}

// sendPlan reports a plan preview. Callers must hold ts.mu (it is emitted from
// onEvent) so plan updates stay ordered with tool_call updates.
func (ts *turnStreamer) sendPlan(plan codingtools.PlanPreview) {
	entries := make([]PlanEntry, 0, len(plan.Entries))
	for _, entry := range plan.Entries {
		entries = append(entries, PlanEntry{Content: entry.Content, Priority: entry.Priority, Status: entry.Status})
	}
	if ts.server.protocolV2() {
		if plan.Clear || len(entries) == 0 {
			_ = ts.server.sendUpdate(ts.sessionID, PlanRemovedNotification{
				SessionUpdate: "plan_removed",
				PlanID:        defaultPlanID,
			}, nil)
			return
		}
		_ = ts.server.sendUpdate(ts.sessionID, PlanUpdateNotification{
			SessionUpdate: "plan_update",
			Plan: PlanItems{
				Type:    "items",
				PlanID:  defaultPlanID,
				Entries: entries,
			},
		}, nil)
		return
	}
	_ = ts.server.sendUpdate(ts.sessionID, PlanNotification{
		SessionUpdate: "plan",
		Entries:       entries,
	}, nil)
}

func (ts *turnStreamer) setCompactionID(background bool, id string) {
	if background {
		ts.backgroundCompactionID = id
		return
	}
	ts.foregroundCompactionID = id
}

func (ts *turnStreamer) takeCompactionID(background bool) string {
	if background {
		id := ts.backgroundCompactionID
		ts.backgroundCompactionID = ""
		return id
	}
	id := ts.foregroundCompactionID
	ts.foregroundCompactionID = ""
	return id
}

func (ts *turnStreamer) wasAborted() bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.aborted
}

func (ts *turnStreamer) stopReason() string {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	switch strings.ToLower(strings.TrimSpace(ts.lastStopReason)) {
	case "max_tokens", "length":
		return "max_tokens"
	case "refusal", "content_filter":
		return "refusal"
	default:
		return "end_turn"
	}
}

func (ts *turnStreamer) usage() *Usage {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if !ts.hasUsage {
		return nil
	}
	u := &Usage{
		InputTokens:  ts.totalUsage.Input,
		OutputTokens: ts.totalUsage.Output,
		TotalTokens:  ts.totalUsage.Input + ts.totalUsage.Output + ts.totalUsage.CacheRead + ts.totalUsage.CacheWrite,
	}
	if ts.totalUsage.CacheRead > 0 {
		v := ts.totalUsage.CacheRead
		u.CachedReadTokens = &v
	}
	if ts.totalUsage.CacheWrite > 0 {
		v := ts.totalUsage.CacheWrite
		u.CachedWriteTokens = &v
	}
	return u
}

// decodeToolPreview reads the presentation preview attached to a tool end event.
func decodeToolPreview(ev agent.Event) (codingtools.ToolPreview, bool) {
	if len(ev.ToolPreview) == 0 {
		return codingtools.ToolPreview{}, false
	}
	if preview, ok := codingtools.DecodeToolPreview(ev.ToolPreview, ev.ToolName); ok {
		return preview, true
	}
	return codingtools.ToolPreview{}, false
}

// toolCallLocations extracts a file path and 1-based line from raw tool input.
func toolCallLocations(cwd string, rawInput any) []ToolCallLocation {
	args, ok := rawInput.(map[string]any)
	if !ok {
		return nil
	}
	rawPath := firstStringArg(args, "path", "file_path")
	if rawPath == "" {
		return nil
	}
	return resolveToolLocation(cwd, rawPath, firstLineArg(args, "offset", "startLine", "start_line", "line"))
}

func firstStringArg(args map[string]any, keys ...string) string {
	for _, key := range keys {
		if value, ok := args[key].(string); ok && strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func firstLineArg(args map[string]any, keys ...string) int {
	for _, key := range keys {
		switch value := args[key].(type) {
		case float64:
			if line := int(value); line > 0 {
				return line
			}
		case json.Number:
			if line, err := value.Int64(); err == nil && line > 0 {
				return int(line)
			}
		}
	}
	return 0
}

// resolveToolLocation turns a tool path into one ACP location relative to cwd.
func resolveToolLocation(cwd, rawPath string, line int) []ToolCallLocation {
	path := resolveToolPath(cwd, rawPath)
	if path == "" {
		return nil
	}
	location := ToolCallLocation{Path: path}
	if line > 0 {
		value := line
		location.Line = &value
	}
	return []ToolCallLocation{location}
}

func resolveToolPath(cwd, rawPath string) string {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return ""
	}
	path := filepath.Clean(trimmed)
	if !filepath.IsAbs(path) && strings.TrimSpace(cwd) != "" {
		path = filepath.Join(cwd, path)
	}
	return path
}

func newCompactionID() string {
	return "cmp_" + strings.TrimPrefix(newShortID(), "msg_")
}

func buildToolCallMeta(name string, rawArgs json.RawMessage) toolCallMeta {
	meta := toolCallMeta{
		name:  name,
		title: name,
		kind:  classifyToolKind(name),
	}
	if len(rawArgs) == 0 {
		return meta
	}
	var parsed any
	if err := json.Unmarshal(rawArgs, &parsed); err == nil {
		meta.rawInput = parsed
		if obj, ok := parsed.(map[string]any); ok {
			if title := summarizeToolTitle(name, obj); title != "" {
				meta.title = title
			}
		}
	} else {
		meta.rawInput = string(rawArgs)
	}
	return meta
}

func classifyToolKind(name string) string {
	lower := strings.ToLower(strings.TrimSpace(name))
	switch lower {
	case "read", "read_file":
		return "read"
	case "write", "edit", "write_file", "edit_file":
		return "edit"
	case "bash", "shell", "exec", "run_command":
		return "execute"
	case "grep", "glob", "find", "ls", "search":
		return "search"
	default:
		if strings.Contains(lower, "read") {
			return "read"
		}
		if strings.Contains(lower, "search") || strings.Contains(lower, "grep") || strings.Contains(lower, "find") {
			return "search"
		}
		return "other"
	}
}

func summarizeToolTitle(name string, args map[string]any) string {
	for _, key := range []string{"command", "path", "file_path", "pattern", "query", "url"} {
		if v, ok := args[key].(string); ok && strings.TrimSpace(v) != "" {
			s := strings.TrimSpace(v)
			if len(s) > 120 {
				s = s[:120] + "..."
			}
			return name + ": " + s
		}
	}
	return name
}

func extractToolResultText(ev agent.Event) string {
	if ev.Message != nil {
		var parts []string
		for _, block := range ev.Message.Content {
			if block.Type == "text" && block.Text != "" {
				parts = append(parts, block.Text)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	if ev.Output != "" {
		return ev.Output
	}
	return ev.Error
}

func contentBlocksToAgentMessage(blocks []ContentBlock) (agent.Message, error) {
	if len(blocks) == 0 {
		return agent.Message{}, errors.New("prompt must contain at least one content block")
	}
	var out []agent.Block
	for _, b := range blocks {
		switch b.Type {
		case "text":
			out = append(out, agent.Block{Type: "text", Text: b.Text})
		case "image":
			if b.Data != "" && b.MIMEType != "" {
				out = append(out, agent.Block{Type: "image", Data: b.Data, MIMEType: b.MIMEType})
			}
		case "resource":
			if b.Resource != nil {
				if b.Resource.Text != "" {
					header := b.Resource.URI
					if header != "" {
						out = append(out, agent.Block{Type: "text", Text: fmt.Sprintf("<resource uri=%q>\n%s\n</resource>", header, b.Resource.Text)})
					} else {
						out = append(out, agent.Block{Type: "text", Text: b.Resource.Text})
					}
				} else if b.Resource.Blob != "" && strings.HasPrefix(b.Resource.MIMEType, "image/") {
					out = append(out, agent.Block{Type: "image", Data: b.Resource.Blob, MIMEType: b.Resource.MIMEType})
				}
			}
		case "resource_link":
			label := b.Title
			if label == "" {
				label = b.Name
			}
			if label == "" {
				label = b.URI
			}
			if b.URI != "" {
				out = append(out, agent.Block{Type: "text", Text: fmt.Sprintf("[resource: %s (%s)]", label, b.URI)})
			}
		}
	}
	if len(out) == 0 {
		return agent.Message{}, errors.New("prompt contained no supported content blocks")
	}
	return agent.Message{Role: "user", Content: out}, nil
}

func agentBlockToContentBlock(block agent.Block) (ContentBlock, bool) {
	switch block.Type {
	case "text":
		if block.Text == "" {
			return ContentBlock{}, false
		}
		return ContentBlock{Type: "text", Text: block.Text}, true
	case "image":
		if block.Data == "" || block.MIMEType == "" {
			return ContentBlock{}, false
		}
		return ContentBlock{Type: "image", Data: block.Data, MIMEType: block.MIMEType}, true
	default:
		return ContentBlock{}, false
	}
}

func newShortID() string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "msg"
	}
	return "msg_" + hex.EncodeToString(raw[:])
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
