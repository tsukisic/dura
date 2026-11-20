// Package agent defines the model and tool contracts shared by execution engines.
package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"time"
)

// Block carries text, thinking, an image, or one complete tool call.
type Block struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	MIMEType  string          `json:"mimeType,omitempty"`
	Data      string          `json:"data,omitempty"`
	Signature string          `json:"signature,omitempty"`
	// ToolState is committed with a successful tool result in session history.
	ToolState json.RawMessage `json:"toolState,omitempty"`
	// ToolPreview on the first result block travels with the execution receipt.
	// Session entries lift it out of the model-facing content.
	ToolPreview json.RawMessage `json:"toolPreview,omitempty"`
}

func TakeToolPreview(content []Block) ([]Block, json.RawMessage) {
	if len(content) == 0 || len(content[0].ToolPreview) == 0 {
		return content, nil
	}
	preview := content[0].ToolPreview
	content = slices.Clone(content)
	content[0].ToolPreview = nil
	return content, preview
}

// TakeToolState separates the first output block's persisted state from
// the model-facing output, without changing the caller's slice.
func TakeToolState(content []Block) ([]Block, json.RawMessage) {
	if len(content) == 0 || len(content[0].ToolState) == 0 {
		return content, nil
	}
	state := content[0].ToolState
	if content[0].Type == "" {
		return content[1:], state
	}
	content = slices.Clone(content)
	content[0].ToolState = nil
	return content, state
}

// WithToolState attaches state to a successful tool's output, or to a
// placeholder when a tool result hook removed the entire output.
func WithToolState(content []Block, state json.RawMessage) []Block {
	if len(state) == 0 {
		return content
	}
	if len(content) == 0 {
		return []Block{{ToolState: state}}
	}
	content = slices.Clone(content)
	content[0].ToolState = state
	return content
}

type Message struct {
	Role       string  `json:"role"`
	Content    []Block `json:"content"`
	ToolCallID string  `json:"toolCallId,omitempty"`
	IsError    bool    `json:"isError,omitempty"`
}
type ToolSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
	// OutputSchema describes the value returned to Codemode scripts.
	OutputSchema json.RawMessage `json:"outputSchema,omitempty"`
	// Namespace groups tools for discovery even when they are omitted from
	// Codemode's model-facing description.
	Namespace            string `json:"namespace,omitempty"`
	NamespaceDescription string `json:"namespaceDescription,omitempty"`
	CodemodeDeferred     bool   `json:"codemodeDeferred,omitempty"`
	// OpenAILarkGrammar constrains the raw input on supported Responses routes.
	OpenAILarkGrammar string `json:"openaiLarkGrammar,omitempty"`
	// RawInputProperty receives the raw input in the ordinary JSON arguments.
	RawInputProperty string `json:"rawInputProperty,omitempty"`
	// ExecutionMode controls batch scheduling locally.
	ExecutionMode ToolExecutionMode `json:"executionMode,omitempty"`
}

// Clone copies the schema bytes owned by the tool declaration.
func (t ToolSpec) Clone() ToolSpec {
	t.Parameters = bytes.Clone(t.Parameters)
	t.OutputSchema = bytes.Clone(t.OutputSchema)
	return t
}

type Request struct {
	Model, System string
	Messages      []Message
	Tools         []ToolSpec
}
type Usage struct{ Input, Output, CacheRead, CacheWrite int64 }
type Reply struct {
	Content    []Block
	StopReason string
	Usage      Usage
	Provider   string
	Model      string // Model ID returned by the provider, when available.
	CostUSD    *float64
	// Model limits, when known, let the session distinguish context pressure
	// from a response that reached its intended output limit.
	ContextWindow   int64
	MaxOutputTokens int64
	Deferred        *DeferredResponse `json:"-"`
}

// DeferredResponse represents an accepted provider request. Return it in a
// Reply with stop reason "deferred" to poll the same request. A DeferredProvider
// supplies a token that the durable engine can store and resolve after reopening.
type DeferredResponse struct {
	Token     string
	PollAfter time.Duration
	// Callbacks are available to in-process providers in the ordinary engine.
	Poll func(context.Context, func(Block) error) (Reply, error)
	// Cancel is optional cleanup for an abandoned response.
	Cancel func(context.Context) error
}

// PollDelay returns the requested interval or the default for a deferred reply.
func (r DeferredResponse) PollDelay() time.Duration {
	if r.PollAfter > 0 {
		return r.PollAfter
	}
	return 5 * time.Second
}

// DeferredProvider resolves accepted requests by token. PollDeferred can
// return another deferred reply or a completed response. The token is opaque
// and scoped to the selected model. Poll and cancel must tolerate replay of
// the same token after an interruption. CancelDeferred may be a no-op when
// the provider does not require cleanup.
type DeferredProvider interface {
	Provider
	PollDeferred(ctx context.Context, model, token string, emit func(Block) error) (Reply, error)
	CancelDeferred(ctx context.Context, model, token string) error
}

// Provider emits incremental display blocks. Reply contains the authoritative
// completed blocks, including tool arguments ready for validation.
type Provider interface {
	Stream(context.Context, Request, func(Block) error) (Reply, error)
}

// Tool executes a model call. Execute may run concurrently, including calls
// to the same tool. A tool that needs exclusive execution declares
// ToolExecutionSequential in its spec.
type Tool interface {
	Spec() ToolSpec
	Execute(context.Context, json.RawMessage, func(string)) ([]Block, error)
}

// StructuredTool exposes the JSON value of a nested tool call. Direct calls
// use Execute and its model-facing blocks.
type StructuredTool interface {
	Tool
	ExecuteStructured(context.Context, json.RawMessage) (json.RawMessage, error)
}
