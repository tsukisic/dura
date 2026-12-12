// Package acp implements an Agent Client Protocol (ACP v1) server over NDJSON-RPC 2.0 stdio.
package acp

import (
	"context"
	"encoding/json"
)

// ProtocolVersion is the ACP v1 protocol version negotiated with clients.
const ProtocolVersion = 1

// Standard JSON-RPC 2.0 and ACP error codes.
const (
	ErrCodeParseError       = -32700
	ErrCodeInvalidRequest   = -32600
	ErrCodeMethodNotFound   = -32601
	ErrCodeInvalidParams    = -32602
	ErrCodeInternalError    = -32603
	ErrCodeResourceNotFound = -32002
)

// RPCError represents a JSON-RPC 2.0 error object.
type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

// rpcResponse is an outgoing JSON-RPC 2.0 response.
type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// rpcOutboundRequest is an outgoing (agent -> client) JSON-RPC 2.0 request.
type rpcOutboundRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  any             `json:"params,omitempty"`
}

// rpcNotification is an outgoing JSON-RPC 2.0 notification.
type rpcNotification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

// Implementation describes an ACP client or agent implementation.
type Implementation struct {
	Name    string `json:"name"`
	Title   string `json:"title,omitempty"`
	Version string `json:"version"`
}

// InitializeParams is the request payload for "initialize".
type InitializeParams struct {
	ProtocolVersion    int             `json:"protocolVersion"`
	ClientInfo         *Implementation `json:"clientInfo,omitempty"`
	Info               *Implementation `json:"info,omitempty"`
	ClientCapabilities json.RawMessage `json:"clientCapabilities,omitempty"`
	Capabilities       json.RawMessage `json:"capabilities,omitempty"`
}

// PromptCapabilities advertises supported prompt content block kinds.
type PromptCapabilities struct {
	Image           bool `json:"image"`
	Audio           bool `json:"audio"`
	EmbeddedContext bool `json:"embeddedContext"`
}

// MCPCapabilities advertises supported MCP server transports.
type MCPCapabilities struct {
	HTTP bool `json:"http"`
	SSE  bool `json:"sse"`
	ACP  bool `json:"acp"`
}

// SessionCapabilities advertises optional session lifecycle methods.
type SessionCapabilities struct {
	List   *struct{} `json:"list,omitempty"`
	Resume *struct{} `json:"resume,omitempty"`
	Close  *struct{} `json:"close,omitempty"`
	Delete *struct{} `json:"delete,omitempty"`
	Fork   *struct{} `json:"fork,omitempty"`
}

// AgentCapabilities describes features supported by the ACP agent.
type AgentCapabilities struct {
	LoadSession         bool                `json:"loadSession"`
	PromptCapabilities  PromptCapabilities  `json:"promptCapabilities"`
	MCPCapabilities     MCPCapabilities     `json:"mcpCapabilities"`
	SessionCapabilities SessionCapabilities `json:"sessionCapabilities"`
}

// AuthMethod describes an authentication option (empty for Dura).
type AuthMethod struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// InitializeResult is the response payload for "initialize" (ACP v1).
type InitializeResult struct {
	ProtocolVersion   int               `json:"protocolVersion"`
	AgentInfo         *Implementation   `json:"agentInfo,omitempty"`
	AgentCapabilities AgentCapabilities `json:"agentCapabilities"`
	AuthMethods       []AuthMethod      `json:"authMethods"`
}

// HTTPHeader is a name/value pair for HTTP MCP transports.
type HTTPHeader struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// EnvVariable is a name/value pair for stdio MCP transports.
type EnvVariable struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// MCPServerConfig decodes ACP v1 MCP server descriptors (stdio, http, sse).
// In ACP v1, stdio servers omit "type" and populate command/args/env.
type MCPServerConfig struct {
	Type    string        `json:"type,omitempty"`
	Name    string        `json:"name"`
	URL     string        `json:"url,omitempty"`
	Headers []HTTPHeader  `json:"headers,omitempty"`
	Command string        `json:"command,omitempty"`
	Args    []string      `json:"args,omitempty"`
	Env     []EnvVariable `json:"env,omitempty"`
}

// SessionMode describes one operating mode.
type SessionMode struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// SessionModeState describes the active and available modes.
type SessionModeState struct {
	CurrentModeID  string        `json:"currentModeId"`
	AvailableModes []SessionMode `json:"availableModes"`
}

// ModelInfo describes one selectable model in ACP v1 SessionModelState.
type ModelInfo struct {
	ModelID     string         `json:"modelId"`
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Meta        map[string]any `json:"_meta,omitempty"`
}

// SessionModelState describes the active and available models.
type SessionModelState struct {
	CurrentModelID  string      `json:"currentModelId"`
	AvailableModels []ModelInfo `json:"availableModels"`
}

// SessionConfigSelectOption is one choice in a select config option.
type SessionConfigSelectOption struct {
	Value       string         `json:"value"`
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Meta        map[string]any `json:"_meta,omitempty"`
}

// SessionConfigOption is an ACP v1 session configuration option.
type SessionConfigOption struct {
	ID           string                      `json:"id"`
	Name         string                      `json:"name"`
	Description  string                      `json:"description,omitempty"`
	Category     string                      `json:"category,omitempty"`
	Type         string                      `json:"type"`
	CurrentValue string                      `json:"currentValue"`
	Options      []SessionConfigSelectOption `json:"options,omitempty"`
}

// NewSessionParams is the request payload for "session/new".
type NewSessionParams struct {
	CWD                   string            `json:"cwd"`
	AdditionalDirectories []string          `json:"additionalDirectories,omitempty"`
	MCPServers            []MCPServerConfig `json:"mcpServers"`
}

// NewSessionResult is the response payload for "session/new".
type NewSessionResult struct {
	SessionID     string                `json:"sessionId"`
	Modes         *SessionModeState     `json:"modes,omitempty"`
	Models        *SessionModelState    `json:"models,omitempty"`
	ConfigOptions []SessionConfigOption `json:"configOptions,omitempty"`
}

// ForkSessionParams is the request payload for "session/fork".
type ForkSessionParams struct {
	SessionID             string            `json:"sessionId"`
	CWD                   string            `json:"cwd,omitempty"`
	AdditionalDirectories []string          `json:"additionalDirectories,omitempty"`
	MCPServers            []MCPServerConfig `json:"mcpServers,omitempty"`
}

// ForkSessionResult is the response payload for "session/fork". The new
// session is fully usable through session/prompt, so it mirrors
// NewSessionResult.
type ForkSessionResult struct {
	SessionID     string                `json:"sessionId"`
	Modes         *SessionModeState     `json:"modes,omitempty"`
	Models        *SessionModelState    `json:"models,omitempty"`
	ConfigOptions []SessionConfigOption `json:"configOptions,omitempty"`
}

// LoadSessionParams is the request payload for "session/load".
type LoadSessionParams struct {
	SessionID             string            `json:"sessionId"`
	CWD                   string            `json:"cwd"`
	AdditionalDirectories []string          `json:"additionalDirectories,omitempty"`
	MCPServers            []MCPServerConfig `json:"mcpServers"`
}

// LoadSessionResult is the response payload for "session/load".
type LoadSessionResult struct {
	Modes         *SessionModeState     `json:"modes,omitempty"`
	Models        *SessionModelState    `json:"models,omitempty"`
	ConfigOptions []SessionConfigOption `json:"configOptions,omitempty"`
}

// ResumeSessionParams is the request payload for "session/resume".
type ResumeSessionParams struct {
	SessionID             string            `json:"sessionId"`
	CWD                   string            `json:"cwd"`
	AdditionalDirectories []string          `json:"additionalDirectories,omitempty"`
	MCPServers            []MCPServerConfig `json:"mcpServers,omitempty"`
}

// ResumeSessionResult is the response payload for "session/resume".
type ResumeSessionResult struct {
	Modes         *SessionModeState     `json:"modes,omitempty"`
	Models        *SessionModelState    `json:"models,omitempty"`
	ConfigOptions []SessionConfigOption `json:"configOptions,omitempty"`
}

// ListSessionsParams is the request payload for "session/list".
type ListSessionsParams struct {
	CWD    string `json:"cwd,omitempty"`
	Cursor string `json:"cursor,omitempty"`
}

// SessionInfo summarizes one saved session for "session/list".
type SessionInfo struct {
	SessionID string `json:"sessionId"`
	CWD       string `json:"cwd"`
	Title     string `json:"title,omitempty"`
	UpdatedAt string `json:"updatedAt,omitempty"`
}

// ListSessionsResult is the response payload for "session/list".
type ListSessionsResult struct {
	Sessions   []SessionInfo `json:"sessions"`
	NextCursor *string       `json:"nextCursor,omitempty"`
}

// SessionIDParams is shared by session/close, session/delete, and session/cancel.
type SessionIDParams struct {
	SessionID string `json:"sessionId"`
}

// SetModelParams is the request payload for "session/set_model".
type SetModelParams struct {
	SessionID string `json:"sessionId"`
	ModelID   string `json:"modelId"`
}

// SetModeParams is the request payload for "session/set_mode".
type SetModeParams struct {
	SessionID string `json:"sessionId"`
	ModeID    string `json:"modeId"`
}

// SetConfigOptionParams is the request payload for "session/set_config_option".
type SetConfigOptionParams struct {
	SessionID string          `json:"sessionId"`
	ConfigID  string          `json:"configId"`
	Type      string          `json:"type,omitempty"`
	Value     json.RawMessage `json:"value"`
}

// SetConfigOptionResult is the response payload for "session/set_config_option".
type SetConfigOptionResult struct {
	ConfigOptions []SessionConfigOption `json:"configOptions"`
}

// EmbeddedResource holds an inline text or blob resource inside ContentBlock.
type EmbeddedResource struct {
	URI      string `json:"uri"`
	MIMEType string `json:"mimeType,omitempty"`
	Text     string `json:"text,omitempty"`
	Blob     string `json:"blob,omitempty"`
}

// ContentBlock represents an ACP v1 prompt or output content block.
type ContentBlock struct {
	Type     string            `json:"type"`
	Text     string            `json:"text,omitempty"`
	Data     string            `json:"data,omitempty"`
	MIMEType string            `json:"mimeType,omitempty"`
	URI      string            `json:"uri,omitempty"`
	Name     string            `json:"name,omitempty"`
	Title    string            `json:"title,omitempty"`
	Resource *EmbeddedResource `json:"resource,omitempty"`
}

// PromptParams is the request payload for "session/prompt".
type PromptParams struct {
	SessionID string         `json:"sessionId"`
	Prompt    []ContentBlock `json:"prompt"`
}

// Usage reports token usage on PromptResult (all counts non-negative).
type Usage struct {
	TotalTokens       int64  `json:"totalTokens"`
	InputTokens       int64  `json:"inputTokens"`
	OutputTokens      int64  `json:"outputTokens"`
	ThoughtTokens     *int64 `json:"thoughtTokens,omitempty"`
	CachedReadTokens  *int64 `json:"cachedReadTokens,omitempty"`
	CachedWriteTokens *int64 `json:"cachedWriteTokens,omitempty"`
}

// PromptResult is the response payload for "session/prompt".
type PromptResult struct {
	StopReason string `json:"stopReason"`
	Usage      *Usage `json:"usage,omitempty"`
}

// SessionTasksParams is the request payload for "session/tasks".
type SessionTasksParams struct {
	SessionID string `json:"sessionId"`
}

// SessionTaskInfo describes one durable task of a session.
type SessionTaskInfo struct {
	TaskID     int64  `json:"taskId"`
	CallID     string `json:"callId,omitempty"`
	Name       string `json:"name,omitempty"`
	Status     string `json:"status"`
	Diagnostic string `json:"diagnostic,omitempty"`
	HasResult  bool   `json:"hasResult,omitempty"`
	IsError    bool   `json:"isError,omitempty"`
}

// SessionTasksResult is the response payload for "session/tasks".
type SessionTasksResult struct {
	GenerationID int64             `json:"generationId,omitempty"`
	Tasks        []SessionTaskInfo `json:"tasks"`
}

// SessionSignalTaskParams is the request payload for "session/signal_task".
type SessionSignalTaskParams struct {
	SessionID string          `json:"sessionId"`
	TaskID    int64           `json:"taskId"`
	Key       string          `json:"key"`
	Value     json.RawMessage `json:"value,omitempty"`
}

// SessionSignalTaskResult is the response payload for "session/signal_task".
type SessionSignalTaskResult struct {
	Result string `json:"result"`
}

// SessionResumeTurnParams is the request payload for "session/resume_turn".
type SessionResumeTurnParams struct {
	SessionID string `json:"sessionId"`
}

// SessionNotification is the params payload for "session/update" notifications.
type SessionNotification struct {
	SessionID string         `json:"sessionId"`
	Update    any            `json:"update"`
	Meta      map[string]any `json:"_meta,omitempty"`
}

// MessageChunkUpdate carries a streamed text/thought/user chunk.
type MessageChunkUpdate struct {
	SessionUpdate string       `json:"sessionUpdate"`
	MessageID     string       `json:"messageId,omitempty"`
	Content       ContentBlock `json:"content"`
}

// ToolCallContent is one entry of tool_call / tool_call_update content. Type
// "content" carries a readable block; type "diff" carries an edit preview
// anchored at Path with the pre-image in OldText (nil for a new file).
type ToolCallContent struct {
	Type    string        `json:"type"`
	Content *ContentBlock `json:"content,omitempty"`
	Path    string        `json:"path,omitempty"`
	OldText *string       `json:"oldText,omitempty"`
	NewText *string       `json:"newText,omitempty"`
}

// ToolCallLocation points a tool call at a file, optionally at a 1-based line.
type ToolCallLocation struct {
	Path string `json:"path"`
	Line *int   `json:"line,omitempty"`
}

// ToolCallUpdateNotification represents both "tool_call" and "tool_call_update".
type ToolCallUpdateNotification struct {
	SessionUpdate string             `json:"sessionUpdate"`
	ToolCallID    string             `json:"toolCallId"`
	Title         string             `json:"title,omitempty"`
	Name          string             `json:"name,omitempty"`
	Kind          string             `json:"kind,omitempty"`
	Status        string             `json:"status,omitempty"`
	Content       []ToolCallContent  `json:"content,omitempty"`
	Locations     []ToolCallLocation `json:"locations,omitempty"`
	RawInput      any                `json:"rawInput,omitempty"`
	RawOutput     any                `json:"rawOutput,omitempty"`
}

// ConfigOptionUpdateNotification pushes updated session configOptions.
type ConfigOptionUpdateNotification struct {
	SessionUpdate string                `json:"sessionUpdate"`
	ConfigOptions []SessionConfigOption `json:"configOptions"`
}

// CurrentModeUpdateNotification pushes the active mode ID.
type CurrentModeUpdateNotification struct {
	SessionUpdate string `json:"sessionUpdate"`
	CurrentModeID string `json:"currentModeId"`
}

// UsageCost is a monetary amount accumulated by a session.
type UsageCost struct {
	Amount   float64 `json:"amount"`
	Currency string  `json:"currency"`
}

// UsageUpdateNotification pushes context window usage and, when known, the
// cumulative session cost.
type UsageUpdateNotification struct {
	SessionUpdate string     `json:"sessionUpdate"`
	Used          int64      `json:"used"`
	Size          int64      `json:"size"`
	Cost          *UsageCost `json:"cost,omitempty"`
}

// CompactionUpdateNotification reports one conversation compaction attempt.
// Status is "in_progress", "completed", "failed", or "cancelled".
type CompactionUpdateNotification struct {
	SessionUpdate string         `json:"sessionUpdate"`
	CompactionID  string         `json:"compactionId"`
	Status        string         `json:"status"`
	Summary       []ContentBlock `json:"summary,omitempty"`
	Error         string         `json:"error,omitempty"`
}

// AvailableCommandInput describes an optional input hint for an ACP slash command.
type AvailableCommandInput struct {
	Hint string `json:"hint"`
}

// AvailableCommand describes one slash command advertised to ACP clients.
type AvailableCommand struct {
	Name        string                 `json:"name"`
	Description string                 `json:"description"`
	Input       *AvailableCommandInput `json:"input,omitempty"`
}

// AvailableCommandsUpdateNotification pushes the session's available slash commands.
type AvailableCommandsUpdateNotification struct {
	SessionUpdate     string             `json:"sessionUpdate"`
	AvailableCommands []AvailableCommand `json:"availableCommands"`
}

// ClientCapabilities records the interactive features a client declared during
// initialize. Only features the client advertised explicitly are enabled, so a
// missing or null declaration never enables an RPC the client cannot answer.
type ClientCapabilities struct {
	ElicitationForm bool `json:"elicitationForm,omitempty"`
}

// Standard permission option kinds offered by session/request_permission.
const (
	PermissionKindAllowOnce    = "allow_once"
	PermissionKindAllowAlways  = "allow_always"
	PermissionKindRejectOnce   = "reject_once"
	PermissionKindRejectAlways = "reject_always"
)

// PermissionOption is one selectable answer offered to the user.
type PermissionOption struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name"`
	Kind     string `json:"kind"`
}

// PermissionToolCall describes the tool call awaiting approval.
type PermissionToolCall struct {
	ToolCallID string             `json:"toolCallId"`
	Title      string             `json:"title,omitempty"`
	Kind       string             `json:"kind,omitempty"`
	Status     string             `json:"status,omitempty"`
	Locations  []ToolCallLocation `json:"locations,omitempty"`
	RawInput   any                `json:"rawInput,omitempty"`
}

// RequestPermissionParams is the ACP v1 payload for "session/request_permission".
type RequestPermissionParams struct {
	SessionID string             `json:"sessionId"`
	ToolCall  PermissionToolCall `json:"toolCall"`
	Options   []PermissionOption `json:"options"`
}

// PermissionSubjectV2 names what an approval applies to in the ACP v2 shape.
type PermissionSubjectV2 struct {
	Type     string             `json:"type"`
	ToolCall PermissionToolCall `json:"toolCall"`
}

// RequestPermissionParamsV2 is the reserved ACP v2 payload. 2A only sends the
// v1 shape; the v2 shape is defined so 2B can switch without a wire break.
type RequestPermissionParamsV2 struct {
	SessionID   string              `json:"sessionId"`
	Title       string              `json:"title,omitempty"`
	Description string              `json:"description,omitempty"`
	Subject     PermissionSubjectV2 `json:"subject"`
	Options     []PermissionOption  `json:"options"`
}

// PermissionOutcome is the client's answer to a permission request.
type PermissionOutcome struct {
	Outcome  string `json:"outcome"` // "selected" or "cancelled"
	OptionID string `json:"optionId,omitempty"`
}

// RequestPermissionResult is the result payload for "session/request_permission".
type RequestPermissionResult struct {
	Outcome PermissionOutcome `json:"outcome"`
}

// PermissionDecision is the fail-closed interpretation of a permission outcome.
type PermissionDecision string

const (
	PermissionAllowOnce    PermissionDecision = "allow_once"
	PermissionAllowAlways  PermissionDecision = "allow_always"
	PermissionRejectOnce   PermissionDecision = "reject_once"
	PermissionRejectAlways PermissionDecision = "reject_always"
	// PermissionCancelled covers cancelled outcomes, unknown options, transport
	// failures and client errors; callers must treat it as a rejection.
	PermissionCancelled PermissionDecision = "cancelled"
)

// PermissionRequest is what a session asks its client to approve.
type PermissionRequest struct {
	SessionID  string
	ToolCallID string
	ToolName   string
	RawInput   json.RawMessage
}

// ElicitationCreateParams is the payload for "elicitation/create" in form mode.
type ElicitationCreateParams struct {
	SessionID       string         `json:"sessionId"`
	ToolCallID      string         `json:"toolCallId,omitempty"`
	Mode            string         `json:"mode"`
	Message         string         `json:"message"`
	RequestedSchema map[string]any `json:"requestedSchema"`
}

// ElicitationCreateResult is the client's answer to "elicitation/create".
type ElicitationCreateResult struct {
	Action  string         `json:"action"` // "accept" | "decline" | "cancel"
	Content map[string]any `json:"content,omitempty"`
}

// ElicitationRequest is what a session asks its client to render as a form.
type ElicitationRequest struct {
	SessionID       string
	ToolCallID      string
	Message         string
	RequestedSchema map[string]any
}

// ElicitationResult is the normalized form answer. Action is always one of
// "accept", "decline" or "cancel".
type ElicitationResult struct {
	Action  string
	Content map[string]any
}

// PlanEntry is one item of the plan a session reports to its client.
type PlanEntry struct {
	Content  string `json:"content"`
	Priority string `json:"priority"`
	Status   string `json:"status"`
}

// PlanNotification is the ACP v1 "plan" session update.
type PlanNotification struct {
	SessionUpdate string      `json:"sessionUpdate"`
	Entries       []PlanEntry `json:"entries"`
}

// PlanItems is the structured plan carried by ACP v2 plan updates.
type PlanItems struct {
	Type    string      `json:"type"`
	PlanID  string      `json:"planId"`
	Entries []PlanEntry `json:"entries"`
}

// PlanUpdateNotification is the ACP v2 "plan_update" session update.
type PlanUpdateNotification struct {
	SessionUpdate string    `json:"sessionUpdate"`
	Plan          PlanItems `json:"plan"`
}

// PlanRemovedNotification is the ACP v2 "plan_removed" session update.
type PlanRemovedNotification struct {
	SessionUpdate string `json:"sessionUpdate"`
	PlanID        string `json:"planId"`
}

// ClientBridge is the interactive ACP surface a session drives for one client
// connection. Implementations must fail closed: only an explicit, recognized
// client answer may approve work.
type ClientBridge interface {
	ClientCapabilities() ClientCapabilities
	RequestPermission(ctx context.Context, req PermissionRequest) (PermissionDecision, error)
	CreateElicitation(ctx context.Context, req ElicitationRequest) (ElicitationResult, error)
}

// ClientBridgeSetter is optionally implemented by a SessionHandle so the server
// can hand it a bridge bound to this connection and its session.
type ClientBridgeSetter interface {
	BindClientBridge(bridge ClientBridge)
}

// ApprovalModeSetter is optionally implemented by a SessionHandle that supports
// the "approval" config option ("auto" or "ask").
type ApprovalModeSetter interface {
	SetApprovalMode(ctx context.Context, mode string) (SessionSnapshot, error)
}
