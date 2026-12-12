// Package agent defines the model and tool contracts shared by execution engines.
package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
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
	// ToolState preserves state carried by older tool receipts.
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
	// ExecutionMode controls batch scheduling locally.
	ExecutionMode ToolExecutionMode `json:"executionMode,omitempty"`
}

// Clone copies the schema bytes owned by the tool declaration.
func (t ToolSpec) Clone() ToolSpec {
	t.Parameters = bytes.Clone(t.Parameters)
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

// ReplaySafeTool may be implemented by a Tool whose execution is safe to
// replay automatically after an interrupted durable attempt.
type ReplaySafeTool interface {
	ReplaySafe() bool
}
