package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/tsukisic/dura/agent"
)

// ErrSessionNotFound indicates an unknown session ID.
var ErrSessionNotFound = errors.New("acp: session not found")

// CreateSessionRequest carries inputs from ACP session/new.
type CreateSessionRequest struct {
	Local                 *LocalSessionOptions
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
	EntryID               string
	BeforeEntry           bool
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

// FollowUpQueuer is optionally implemented by a SessionHandle that accepts more
// user input while a foreground turn is still running. The queued message is
// answered by a separate generation, so a running prompt is never rejected as
// busy and never has to be restarted.
type FollowUpQueuer interface {
	FollowUp(ctx context.Context, msg agent.Message) error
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

// Server serves ACP v1 and v2 requests over an NDJSON-RPC Transport.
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
	lifetime      context.Context

	// capsMu guards the capabilities and protocol version declared by initialize.
	capsMu      sync.Mutex
	clientCaps  ClientCapabilities
	clientProto int
}

// NewServer constructs an ACP server writing frames to out and diagnostics to stderr.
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
	s.lifetime = ctx
	serveCtx, cancelServe := context.WithCancel(ctx)
	defer func() {
		// Wake every outbound call first: a prompt blocked on the client would
		// otherwise hold wg.Wait forever once the connection is gone.
		s.serveDoneOnce.Do(func() { close(s.serveDone) })
		cancelServe()
		s.shutdownAll(context.WithoutCancel(ctx))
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

func (s *Server) shutdownAll(ctx context.Context) {
	s.mu.Lock()
	list := make([]*managedSession, 0, len(s.sessions))
	for id, ms := range s.sessions {
		list = append(list, ms)
		delete(s.sessions, id)
	}
	s.mu.Unlock()

	detacher, canDetach := s.backend.(interface {
		DetachSessionForConn(context.Context, string) error
	})
	ctrl, hasPreMutation := s.backend.(PreMutationSessionController)
	runDetacher, hasRunDetacher := s.backend.(detachingBackend)
	for _, ms := range list {
		if hasRunDetacher && s.ClientCapabilities().DetachOnDisconnect {
			ms.waitForAdmission()
		}
		if setter, ok := ms.handle.(ClientBridgeSetter); ok {
			setter.BindClientBridge(nil)
		}
		ms.releaseSubagentWatch()
		if hasRunDetacher && s.ClientCapabilities().DetachOnDisconnect {
			if err := runDetacher.DetachRunningSession(ctx, ms.handle.ID(), ms.runningDone()); err != nil {
				_, _ = fmt.Fprintf(s.stderr, "acp detach running session %s: %v\n", ms.handle.ID(), err)
			}
			continue
		}
		if done := ms.cancelActiveTurn(); done != nil {
			<-done
		}
		if canDetach {
			if err := detacher.DetachSessionForConn(ctx, ms.handle.ID()); err != nil {
				_, _ = fmt.Fprintf(s.stderr, "acp detach session %s: %v\n", ms.handle.ID(), err)
			}
			continue
		}
		if hasPreMutation {
			if err := ctrl.CloseSessionForConn(ctx, ms.handle.ID()); err != nil {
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

	// ACP v2 prompts are accepted synchronously: the acknowledgement is written
	// before anything else so a state_update(idle) can never race ahead of it.
	if req.Method == "session/prompt" && s.protocolV2() {
		s.acceptPromptV2(ctx, req)
		return
	}

	// Run session/prompt asynchronously so session/cancel and other RPCs stay responsive.
	if req.Method == "session/prompt" || req.Method == "session/resume_turn" || (s.ClientCapabilities().DuraLocal && (req.Method == "dura/compact" || req.Method == "dura/command")) {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			var (
				result any
				rpcErr *RPCError
			)
			switch req.Method {
			case "session/prompt":
				result, rpcErr = s.handlePrompt(ctx, req.Params)
			case "session/resume_turn":
				var finish func()
				result, rpcErr, finish = s.handleResumeTurn(s.turnContext(ctx), req.Params)
				if finish != nil {
					defer finish()
				}
			default:
				result, rpcErr = s.handleLocal(s.turnContext(ctx), req.Method, req.Params)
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
	case "dura/snapshot", "dura/detach":
		return s.handleLocal(ctx, method, params)
	case "initialize":
		return s.handleInitialize(params)
	case "authenticate":
		return map[string]any{}, nil
	case "session/new":
		return s.handleNewSession(ctx, params)
	case "session/fork":
		return s.handleForkSession(ctx, params)
	case "session/load":
		if s.protocolV2() {
			// ACP v2 replaced load with resume (optionally replaying history).
			return nil, &RPCError{Code: ErrCodeMethodNotFound, Message: "session/load is not available in ACP v2; use session/resume"}
		}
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
		if s.protocolV2() {
			// ACP v2 folded modes into session config options.
			return nil, &RPCError{Code: ErrCodeMethodNotFound, Message: "session/set_mode is not available in ACP v2; use session/set_config_option"}
		}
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

func (s *Server) handleInitialize(params json.RawMessage) (any, *RPCError) {
	var p InitializeParams
	if len(params) > 0 {
		if err := json.Unmarshal(params, &p); err != nil {
			return nil, &RPCError{Code: ErrCodeInvalidParams, Message: "invalid initialize params: " + err.Error()}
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
	_, hasDetacher := s.backend.(detachingBackend)
	if s.protocolV2() {
		return InitializeResultV2{
			DuraLocal:       s.ClientCapabilities().DuraLocal && hasDetacher,
			ProtocolVersion: ProtocolVersionV2,
			Info:            &info,
			Capabilities: CapabilitiesV2{Session: SessionCapabilitiesV2{
				Prompt: SessionPromptCapabilitiesV2{
					Image:           &struct{}{},
					EmbeddedContext: &struct{}{},
				},
				MCP: SessionMCPCapabilitiesV2{
					Stdio: &struct{}{},
					HTTP:  &struct{}{},
				},
				Delete:                &struct{}{},
				Fork:                  forkCapability,
				AdditionalDirectories: &struct{}{},
			}},
			AuthMethods: []AuthMethod{},
		}, nil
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

func (s *Server) sendUpdate(sessionID string, update any, meta map[string]any) error {
	select {
	case <-s.serveDone:
		return io.ErrClosedPipe
	default:
	}
	return s.transport.SendNotification("session/update", SessionNotification{
		SessionID: sessionID,
		Update:    update,
		Meta:      meta,
	})
}

func (s *Server) putSession(handle SessionHandle) {
	ms := &managedSession{handle: handle}
	s.mu.Lock()
	prev := s.sessions[handle.ID()]
	s.sessions[handle.ID()] = ms
	s.mu.Unlock()
	if prev != nil && prev != ms {
		prev.releaseSubagentWatch()
	}
	if setter, ok := handle.(ClientBridgeSetter); ok {
		setter.BindClientBridge(s)
	}
	if s.protocolV2() {
		// ACP v2 reports subagent lifecycles for the session's whole lifetime.
		ms.watchSubagents(s)
	}
	if s.ClientCapabilities().DuraLocal {
		ms.localOff = handle.Subscribe(func(ev agent.Event) {
			if err := s.sendUpdate(handle.ID(), LocalEvent{SessionUpdate: "dura_event", Event: ev, ToolPreview: ev.ToolPreview}, nil); err != nil && !errors.Is(err, io.ErrClosedPipe) {
				_, _ = fmt.Fprintf(s.stderr, "acp event stream: %v\n", err)
			}
		})
		if turn, ok := handle.(interface{ TurnDone() <-chan struct{} }); ok {
			if done := turn.TurnDone(); done != nil {
				go s.watchAttachedTurn(handle.ID(), done)
			}
		}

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
		ms.releaseSubagentWatch()
	}
	return ms
}
