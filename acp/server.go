package acp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strconv"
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

type managedSession struct {
	handle SessionHandle

	turnMu           sync.Mutex
	turnActive       bool
	turnCancel       context.CancelFunc
	turnDone         chan struct{}
	admitted         <-chan struct{}
	turnFinishLocked func()
	deferredPrompts  []queuedPromptV2
	// streamer is the turn currently streaming updates for this session; it is
	// the only place that knows which tool calls the client already saw.
	streamer *turnStreamer

	// stateMu serialises the ACP v2 foreground state machine, the live subagent
	// set, and the state_update / subagent_update frames both produce. Holding it
	// across the frame writes keeps one ordering guarantee: a subagent is
	// announced by subagent_update before any state_update.background names it.
	stateMu             sync.Mutex
	foreground          string
	stopReason          string
	usage               *Usage
	stateErr            *RPCError
	requiresActionCount int
	subagents           map[string]subagentBackground
	subagentOff         func()
	processOff          func()
	localOff            func()
}

// queuedPromptV2 is a prompt accepted while the turn slot was active outside a
// durable generation window (e.g. pipelined prompts or slash commands).
type queuedPromptV2 struct {
	params    PromptParams
	msg       agent.Message
	messageID string
}

// subagentBackground is one subagent still running behind the foreground.
type subagentBackground struct {
	title string
	cwd   string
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

func (s *Server) handleResumeTurn(ctx context.Context, params json.RawMessage) (PromptResult, *RPCError, func()) {
	var p SessionResumeTurnParams
	if err := json.Unmarshal(params, &p); err != nil || strings.TrimSpace(p.SessionID) == "" {
		return PromptResult{}, &RPCError{Code: ErrCodeInvalidParams, Message: "sessionId is required"}, nil
	}
	ms, resumer, rpcErr := s.sessionResumer(p.SessionID)
	if rpcErr != nil {
		return PromptResult{}, rpcErr, nil
	}
	turnCtx, finishTurn, rpcErr := ms.beginTurn(ctx)
	if rpcErr != nil {
		return PromptResult{}, rpcErr, nil
	}

	v2 := s.protocolV2()
	if v2 {
		ms.setForeground(s, "running", "", nil, nil)
	}

	snapshot := ms.handle.Snapshot()
	streamer := newTurnStreamer(s, p.SessionID, snapshot.ContextWindow, ms.handle.CWD(), snapshot.SessionCostUSD)
	ms.setStreamer(streamer)
	unsubscribe := ms.handle.Subscribe(streamer.onEvent)
	resumeErr := resumer.ResumeTurn(turnCtx)
	unsubscribe()
	ms.setStreamer(nil)

	var (
		res    PromptResult
		resErr *RPCError
	)
	switch {
	case turnCtx.Err() != nil || errors.Is(resumeErr, context.Canceled) || streamer.wasAborted():
		res = PromptResult{StopReason: "cancelled", Usage: streamer.usage()}
	case errors.Is(resumeErr, sdk.ErrSessionParked):
		res = PromptResult{StopReason: "parked", Usage: streamer.usage()}
	case resumeErr != nil:
		resErr = &RPCError{Code: ErrCodeInternalError, Message: resumeErr.Error()}
	default:
		res = PromptResult{StopReason: streamer.stopReason(), Usage: streamer.usage()}
	}
	if v2 {
		if resErr != nil {
			ms.setForeground(s, "idle", "error", streamer.usage(), resErr)
		} else {
			ms.setForeground(s, "idle", res.StopReason, res.Usage, nil)
		}
	}
	if v2 {
		if next, ok := ms.popDeferredOrFinish(turnCtx); ok {
			return res, resErr, func() { s.runPromptV2(turnCtx, ms, next, false, finishTurn) }
		}
	}
	finishTurn()
	return res, resErr, nil
}

// acceptPromptV2 acknowledges an ACP v2 session/prompt and drives the turn in
// the background. The acknowledgement is written before any session update, so
// the client always learns the message id of a turn before it can observe the
// turn finish.
func (s *Server) acceptPromptV2(ctx context.Context, req inboundFrame) {
	var p PromptParams
	if err := json.Unmarshal(req.Params, &p); err != nil {
		_ = s.transport.SendError(req.ID, ErrCodeInvalidParams, "invalid session/prompt params: "+err.Error(), nil)
		return
	}
	ms := s.getSession(p.SessionID)
	if ms == nil {
		_ = s.transport.SendError(req.ID, ErrCodeResourceNotFound, "session not found", nil)
		return
	}
	msg, err := contentBlocksToAgentMessage(p.Prompt)
	if err != nil {
		_ = s.transport.SendError(req.ID, ErrCodeInvalidParams, err.Error(), nil)
		return
	}
	if p.Delivery != "" && p.Delivery != "follow_up" && p.Delivery != "steer" {
		if err := s.transport.SendError(req.ID, ErrCodeInvalidParams, "invalid prompt delivery", nil); err != nil {
			_, _ = fmt.Fprintln(s.stderr, err)
		}
		return
	}
	ctx = s.turnContext(ctx)
	messageID := newShortID()
	if p.Delivery == "steer" {
		s.steerV2(ctx, req, ms, p, msg, messageID)
		return
	}
	if active, ok := ms.handle.(interface{ Running() bool }); ok && active.Running() {
		s.queueFollowUpV2(ctx, req, ms, p, msg, messageID)
		return
	}

	turnCtx, finishTurn, rpcErr := ms.beginTurn(ctx)
	if rpcErr != nil {
		// A foreground turn already owns the session: queue this input as a
		// follow-up generation instead of rejecting the prompt as busy.
		s.queueFollowUpV2(ctx, req, ms, p, msg, messageID)
		return
	}
	if s.ClientCapabilities().DetachOnDisconnect {
		turnCtx = ms.trackPromptAdmission(turnCtx)
	}
	if err := s.transport.SendResponse(req.ID, PromptResultV2{MessageID: messageID}); err != nil {
		_, _ = fmt.Fprintf(s.stderr, "acp prompt acknowledgement: %v\n", err)
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer MarkPromptAdmitted(turnCtx)
		s.runPromptV2(turnCtx, ms, queuedPromptV2{params: p, msg: msg, messageID: messageID}, true, finishTurn)
	}()
}

// queueFollowUpV2 hands a mid-run prompt to the session's follow-up queue. The
// queued input is answered by a separate generation, so it never rewinds the
// running one.
func (s *Server) queueFollowUpV2(ctx context.Context, req inboundFrame, ms *managedSession, p PromptParams, msg agent.Message, messageID string) {
	queuer, ok := ms.handle.(FollowUpQueuer)
	if !ok {
		_ = s.transport.SendError(req.ID, ErrCodeInternalError, "session already has an active prompt and does not accept follow-up input", nil)
		return
	}
	if err := queuer.FollowUp(ctx, msg); err != nil {
		if errors.Is(err, sdk.ErrIdle) {
			// The foreground turn either has not entered its durable generation
			// yet (pipelined prompts, slash command) or just exited it. Defer on
			// the turn slot or take ownership of a fresh turn atomically.
			next := queuedPromptV2{params: p, msg: msg, messageID: messageID}
			queued, turnCtx, finishTurn := ms.deferOrBeginTurn(ctx, next, func(queued bool) {
				_ = s.transport.SendResponse(req.ID, PromptResultV2{MessageID: messageID})
				if queued {
					s.echoUserPromptV2(p.SessionID, messageID, p.Prompt)
				}
			})
			if !queued {
				s.wg.Add(1)
				go func() {
					defer s.wg.Done()
					s.runPromptV2(turnCtx, ms, next, true, finishTurn)
				}()
			}
			return
		}
		_ = s.transport.SendError(req.ID, ErrCodeInternalError, err.Error(), nil)
		return
	}
	_ = s.transport.SendResponse(req.ID, PromptResultV2{MessageID: messageID})
	s.echoUserPromptV2(p.SessionID, messageID, p.Prompt)
}

// runPromptV2 executes one accepted ACP v2 turn and closes its foreground state.
func (s *Server) runPromptV2(turnCtx context.Context, ms *managedSession, current queuedPromptV2, echoCurrent bool, finishTurn func()) {
	defer finishTurn()
	local := s.ClientCapabilities().DuraLocal

	for turnCtx.Err() == nil {
		p := current.params
		if echoCurrent {
			s.echoUserPromptV2(p.SessionID, current.messageID, p.Prompt)
		}
		ms.setForeground(s, "running", "", nil, nil)

		snapshot := ms.handle.Snapshot()
		streamer := newTurnStreamer(s, p.SessionID, snapshot.ContextWindow, ms.handle.CWD(), snapshot.SessionCostUSD)
		ms.setStreamer(streamer)
		unsubscribe := ms.handle.Subscribe(streamer.onEvent)

		outcome := s.drivePromptV2(turnCtx, ms, p, current.msg, streamer)
		for outcome.err == nil && outcome.stopReason != "cancelled" && outcome.stopReason != "parked" && turnCtx.Err() == nil {
			next, ok := ms.popDeferredPrompt()
			if !ok {
				break
			}
			outcome = s.drivePromptV2(turnCtx, ms, next.params, next.msg, streamer)
		}

		// Detach the turn streamer before reporting idle so no trailing chunk
		// or usage update can race after the terminal state_update.
		unsubscribe()
		ms.setStreamer(nil)
		ms.setForeground(s, "idle", outcome.stopReason, outcome.usage, outcome.err)
		next, ok := ms.popDeferredOrFinish(turnCtx)
		if local {
			update := LocalTurnFinished{SessionUpdate: "dura_turn_finished", MessageID: current.messageID, StopReason: outcome.stopReason, Error: outcome.err}
			if err := s.sendUpdate(p.SessionID, update, nil); err != nil && !errors.Is(err, io.ErrClosedPipe) {
				_, _ = fmt.Fprintf(s.stderr, "acp terminal event: %v\n", err)
			}
		}
		if !ok {
			return
		}
		current, echoCurrent = next, false
	}
}

// promptOutcome is the terminal state an ACP v2 turn reports in its closing
// state_update.
type promptOutcome struct {
	stopReason string
	usage      *Usage
	err        *RPCError
}

// drivePromptV2 runs the turn (slash command or model prompt) and maps its
// outcome onto the ACP v2 terminal state.
func (s *Server) drivePromptV2(turnCtx context.Context, ms *managedSession, p PromptParams, msg agent.Message, streamer *turnStreamer) promptOutcome {
	if slashHandler, ok := ms.handle.(SlashCommandHandler); ok && len(p.Prompt) == 1 && p.Prompt[0].Type == "text" {
		if trimmed := strings.TrimSpace(p.Prompt[0].Text); strings.HasPrefix(trimmed, "/") {
			res, handled, cmdErr := slashHandler.ExecuteSlashCommand(turnCtx, trimmed)
			if handled {
				switch {
				case turnCtx.Err() != nil || errors.Is(cmdErr, context.Canceled):
					return promptOutcome{stopReason: "cancelled", usage: streamer.usage()}
				case cmdErr != nil:
					return promptOutcome{stopReason: "error", usage: streamer.usage(), err: &RPCError{Code: ErrCodeInternalError, Message: cmdErr.Error()}}
				}
				if res.Text != "" {
					_ = s.sendUpdate(p.SessionID, MessageChunkUpdate{
						SessionUpdate: "agent_message_chunk",
						MessageID:     newShortID(),
						Content:       ContentBlock{Type: "text", Text: res.Text},
					}, nil)
				}
				if res.Snapshot != nil {
					s.sendConfigOptionsV2(p.SessionID, res.Snapshot.ConfigOptions)
				}
				return promptOutcome{stopReason: "end_turn", usage: streamer.usage()}
			}
		}
	}

	promptErr := ms.handle.Prompt(turnCtx, msg)
	switch {
	case turnCtx.Err() != nil || errors.Is(promptErr, context.Canceled) || streamer.wasAborted():
		return promptOutcome{stopReason: "cancelled", usage: streamer.usage()}
	case errors.Is(promptErr, sdk.ErrSessionParked):
		return promptOutcome{stopReason: "parked", usage: streamer.usage()}
	case promptErr != nil:
		return promptOutcome{stopReason: "error", usage: streamer.usage(), err: &RPCError{Code: ErrCodeInternalError, Message: promptErr.Error()}}
	default:
		return promptOutcome{stopReason: streamer.stopReason(), usage: streamer.usage()}
	}
}

// echoUserPromptV2 replays the accepted input back to the client, tagged with
// the message id the acknowledgement returned.
func (s *Server) echoUserPromptV2(sessionID, messageID string, blocks []ContentBlock) {
	for _, block := range blocks {
		echo, ok := echoableContentBlock(block)
		if !ok {
			continue
		}
		_ = s.sendUpdate(sessionID, MessageChunkUpdate{
			SessionUpdate: "user_message_chunk",
			MessageID:     messageID,
			Content:       echo,
		}, nil)
	}
}

// echoableContentBlock reports whether an incoming prompt block can be echoed
// back verbatim as a user message chunk.
func echoableContentBlock(block ContentBlock) (ContentBlock, bool) {
	switch block.Type {
	case "text":
		if strings.TrimSpace(block.Text) == "" {
			return ContentBlock{}, false
		}
		return ContentBlock{Type: "text", Text: block.Text}, true
	case "image":
		if block.Data == "" || block.MIMEType == "" {
			return ContentBlock{}, false
		}
		return ContentBlock{Type: "image", Data: block.Data, MIMEType: block.MIMEType}, true
	case "resource":
		if block.Resource == nil {
			return ContentBlock{}, false
		}
		return block, true
	case "resource_link":
		if block.URI == "" {
			return ContentBlock{}, false
		}
		return block, true
	default:
		return ContentBlock{}, false
	}
}

func (ms *managedSession) beginTurn(ctx context.Context) (context.Context, func(), *RPCError) {
	ms.turnMu.Lock()
	if ms.turnActive {
		ms.turnMu.Unlock()
		return nil, nil, &RPCError{Code: ErrCodeInternalError, Message: "session already has an active prompt"}
	}
	turnCtx, finish := ms.beginTurnLocked(ctx)
	ms.turnMu.Unlock()
	return turnCtx, finish, nil
}

func (ms *managedSession) beginTurnLocked(ctx context.Context) (context.Context, func()) {
	turnCtx, cancelTurn := context.WithCancel(ctx)
	turnDone := make(chan struct{})
	ms.turnActive = true
	ms.turnCancel = cancelTurn
	ms.turnDone = turnDone
	var finishOnce sync.Once
	finish := func() {
		finishOnce.Do(func() {
			ms.turnMu.Lock()
			ms.clearTurnLocked(cancelTurn, turnDone)
			ms.turnMu.Unlock()
		})
	}
	ms.turnFinishLocked = func() {
		finishOnce.Do(func() {
			ms.clearTurnLocked(cancelTurn, turnDone)
		})
	}
	return turnCtx, finish
}

func (ms *managedSession) clearTurnLocked(cancelTurn context.CancelFunc, turnDone chan struct{}) {
	cancelTurn()
	ms.turnActive = false
	ms.turnCancel = nil
	ms.turnDone = nil
	ms.turnFinishLocked = nil
	ms.deferredPrompts = nil
	close(turnDone)
}

func (ms *managedSession) deferOrBeginTurn(ctx context.Context, next queuedPromptV2, acknowledge func(bool)) (queued bool, turnCtx context.Context, finish func()) {
	ms.turnMu.Lock()
	defer ms.turnMu.Unlock()
	if ms.turnActive {
		ms.deferredPrompts = append(ms.deferredPrompts, next)
		acknowledge(true)
		return true, nil, nil
	}
	turnCtx, finish = ms.beginTurnLocked(ctx)
	acknowledge(false)
	return false, turnCtx, finish
}

func (ms *managedSession) popDeferredPrompt() (queuedPromptV2, bool) {
	ms.turnMu.Lock()
	defer ms.turnMu.Unlock()
	if len(ms.deferredPrompts) == 0 {
		return queuedPromptV2{}, false
	}
	next := ms.deferredPrompts[0]
	ms.deferredPrompts = ms.deferredPrompts[1:]
	return next, true
}

func (ms *managedSession) popDeferredOrFinish(ctx context.Context) (queuedPromptV2, bool) {
	ms.turnMu.Lock()
	defer ms.turnMu.Unlock()
	if ctx.Err() == nil && len(ms.deferredPrompts) > 0 {
		next := ms.deferredPrompts[0]
		ms.deferredPrompts = ms.deferredPrompts[1:]
		return next, true
	}
	if ms.turnFinishLocked != nil {
		ms.turnFinishLocked()
	}
	return queuedPromptV2{}, false
}

// activeTurn reports whether a foreground turn currently owns the session.
func (ms *managedSession) activeTurn() bool {
	ms.turnMu.Lock()
	defer ms.turnMu.Unlock()
	return ms.turnActive
}

// setForeground records the ACP v2 foreground state and pushes a state_update.
func (ms *managedSession) setForeground(s *Server, state, stopReason string, usage *Usage, rpcErr *RPCError) {
	ms.stateMu.Lock()
	defer ms.stateMu.Unlock()
	ms.foreground = state
	ms.stopReason = stopReason
	ms.usage = usage
	ms.stateErr = rpcErr
	if state == "idle" {
		ms.requiresActionCount = 0
	}
	ms.sendStateUpdateLocked(s)
}

// beginRequiresAction moves the foreground to "requires_action" while the agent
// waits for the client (tool approval, elicitation). Concurrent waiters are
// ref-counted so the foreground only returns to "running" once every pending
// request finishes; a late restore after the turn ended is a no-op.
func (ms *managedSession) beginRequiresAction(s *Server) func() {
	ms.stateMu.Lock()
	defer ms.stateMu.Unlock()
	if !ms.activeTurn() {
		return func() {}
	}
	ms.requiresActionCount++
	if ms.requiresActionCount == 1 {
		ms.foreground = "requires_action"
		ms.stopReason = ""
		ms.usage = nil
		ms.stateErr = nil
		ms.sendStateUpdateLocked(s)
	}
	var restoreOnce sync.Once
	return func() {
		restoreOnce.Do(func() {
			ms.stateMu.Lock()
			defer ms.stateMu.Unlock()
			if ms.requiresActionCount > 0 {
				ms.requiresActionCount--
			}
			if ms.requiresActionCount != 0 || ms.foreground != "requires_action" || !ms.activeTurn() {
				return
			}
			ms.foreground = "running"
			ms.sendStateUpdateLocked(s)
		})
	}
}

// sendStateUpdateLocked writes one state_update frame. Callers must hold
// stateMu so the frame order matches the state transitions.
func (ms *managedSession) sendStateUpdateLocked(s *Server) {
	state := ms.foreground
	if state == "" {
		state = "idle"
	}
	_ = s.sendUpdate(ms.handle.ID(), StateUpdateNotification{
		SessionUpdate: "state_update",
		State:         state,
		StopReason:    ms.stopReason,
		Usage:         ms.usage,
		Error:         ms.stateErr,
		Background:    ms.backgroundLocked(),
	}, nil)
}

// backgroundLocked projects the live subagent set into a deterministically
// ordered background list. Callers must hold stateMu.
func (ms *managedSession) backgroundLocked() []BackgroundItem {

	ids := make([]string, 0, len(ms.subagents))
	for id := range ms.subagents {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	items := make([]BackgroundItem, 0, len(ids))
	for _, id := range ids {
		items = append(items, BackgroundItem{Type: "subagent", SessionID: id})
	}
	if processes, ok := ms.handle.(interface{ BackgroundProcesses() []BackgroundItem }); ok {
		items = append(items, processes.BackgroundProcesses()...)
	}
	return items
}

// watchSubagents subscribes the session to its own lifecycle events for the
// whole connection lifetime, so a subagent that finishes after its foreground
// turn went idle still reaches the client.
func (ms *managedSession) watchSubagents(s *Server) {
	unsubscribe := ms.handle.Subscribe(func(ev agent.Event) {
		if ev.Type != agent.EventSubagentStart && ev.Type != agent.EventSubagentEnd {
			return
		}
		ms.handleSubagentEvent(s, ev)
	})
	var processOff func()
	if processes, ok := ms.handle.(interface{ WatchBackgroundProcesses(func()) func() }); ok {
		change := make(chan struct{}, 1)
		done := make(chan struct{})
		stop := processes.WatchBackgroundProcesses(func() {
			select {
			case change <- struct{}{}:
			default:
			}
		})
		processOff = func() {
			stop()
			close(done)
		}
		go func() {
			for {
				select {
				case <-done:
					return
				case <-change:
					ms.stateMu.Lock()
					select {
					case <-done:
					default:
						ms.sendStateUpdateLocked(s)
					}
					ms.stateMu.Unlock()
				}
			}
		}()
	}
	ms.stateMu.Lock()
	ms.processOff = processOff
	ms.subagentOff = unsubscribe
	ms.stateMu.Unlock()
}

// releaseSubagentWatch detaches the lifecycle subscription.
func (ms *managedSession) releaseSubagentWatch() {
	ms.stateMu.Lock()
	unsubscribe := ms.subagentOff
	processOff := ms.processOff
	localOff := ms.localOff
	ms.localOff = nil
	ms.subagentOff = nil
	ms.processOff = nil
	ms.stateMu.Unlock()
	if unsubscribe != nil {
		unsubscribe()
	}
	if processOff != nil {
		processOff()
	}
	if localOff != nil {
		localOff()
	}
}

// handleSubagentEvent keeps the background set and the two frames it appears in
// consistent: subagent_update first, then a state_update whose background names
// the subagent.
func (ms *managedSession) handleSubagentEvent(s *Server, ev agent.Event) {
	subagentID := strings.TrimSpace(ev.SubagentID)
	if subagentID == "" {
		return
	}
	sessionID := ms.handle.ID()
	ms.stateMu.Lock()
	defer ms.stateMu.Unlock()

	switch ev.Type {
	case agent.EventSubagentStart:
		title := ev.Title
		if title == "" {
			title = subagentID
		}
		_ = s.sendUpdate(sessionID, SubagentUpdateNotification{
			SessionUpdate: "subagent_update",
			SessionID:     subagentID,
			Title:         title,
			CWD:           ev.CWD,
			State:         SubagentState{State: "running"},
		}, nil)
		if ms.subagents == nil {
			ms.subagents = make(map[string]subagentBackground)
		}
		ms.subagents[subagentID] = subagentBackground{title: title, cwd: ev.CWD}
		ms.sendStateUpdateLocked(s)
	case agent.EventSubagentEnd:
		tracked, known := ms.subagents[subagentID]
		delete(ms.subagents, subagentID)
		title, cwd := ev.Title, ev.CWD
		if known {
			if title == "" {
				title = tracked.title
			}
			if cwd == "" {
				cwd = tracked.cwd
			}
		}
		if title == "" {
			title = subagentID
		}
		state := SubagentState{State: "idle", StopReason: subagentStopReason(ev)}
		if ev.Error != "" {
			state.Error = &RPCError{Code: ErrCodeInternalError, Message: ev.Error}
		}
		_ = s.sendUpdate(sessionID, SubagentUpdateNotification{
			SessionUpdate: "subagent_update",
			SessionID:     subagentID,
			Title:         title,
			CWD:           cwd,
			State:         state,
		}, nil)
		ms.sendStateUpdateLocked(s)
	}
}

// subagentStopReason maps a subagent end event onto an ACP stop reason.
func subagentStopReason(ev agent.Event) string {
	switch strings.TrimSpace(ev.StopReason) {
	case "end_turn", "max_tokens", "refusal", "cancelled", "error":
		return strings.TrimSpace(ev.StopReason)
	case "completed":
		return "end_turn"
	case "canceled", "cancelled_by_user":
		return "cancelled"
	}
	if ev.Error != "" {
		return "error"
	}
	return "end_turn"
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
		_ = ts.server.sendUpdate(ts.sessionID, ts.toolCallOpenUpdate(id, meta, locations, "in_progress"), nil)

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
			_ = ts.server.sendUpdate(ts.sessionID, ts.toolCallOpenUpdate(id, meta, nil, "in_progress"), nil)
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
			_ = ts.server.sendUpdate(ts.sessionID, ts.toolCallOpenUpdate(id, meta, nil, "in_progress"), nil)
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
			mutating := preview.Name == "edit"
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

// toolCallOpenUpdate builds the first notification a client receives about a
// tool call. ACP v2 never opens a call with "tool_call": every tool frame is an
// update keyed by toolCallId, so a client cannot double-insert the same call.
// Callers must hold ts.mu.
func (ts *turnStreamer) toolCallOpenUpdate(toolCallID string, meta toolCallMeta, locations []ToolCallLocation, status string) ToolCallUpdateNotification {
	update := ToolCallUpdateNotification{
		SessionUpdate: "tool_call",
		ToolCallID:    toolCallID,
		Title:         meta.title,
		Name:          meta.name,
		Kind:          meta.kind,
		Status:        status,
		Locations:     locations,
		RawInput:      meta.rawInput,
	}
	if ts.server.protocolV2() {
		update.SessionUpdate = "tool_call_update"
	}
	return update
}

// announceToolCallPending makes sure the client already knows the tool call a
// permission request is about to reference. The returned metadata is what the
// permission payload advertises. Callers must not hold ts.mu.
func (ts *turnStreamer) announceToolCallPending(toolCallID, toolName string, rawInput json.RawMessage) (title, kind string, locations []ToolCallLocation, parsed any) {
	ts.mu.Lock()
	defer ts.mu.Unlock()

	meta := buildToolCallMeta(toolName, rawInput)
	ts.toolInfo[toolCallID] = meta
	locations = toolCallLocations(ts.cwd, meta.rawInput)
	if toolCallID != "" {
		ts.toolLocations[toolCallID] = locations
		update := ts.toolCallOpenUpdate(toolCallID, meta, locations, "pending")
		if ts.toolOpened[toolCallID] {
			update.SessionUpdate = "tool_call_update"
		}
		ts.toolOpened[toolCallID] = true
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
	decoder := json.NewDecoder(bytes.NewReader(rawArgs))
	decoder.UseNumber()
	if json.Valid(rawArgs) && decoder.Decode(&parsed) == nil {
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
	case "edit", "write_file", "edit_file":
		return "edit"
	case "bash", "shell", "exec", "run_command":
		return "execute"
	case "glob", "search":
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
