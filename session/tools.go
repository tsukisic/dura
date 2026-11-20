package session

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

type toolCatalog struct {
	specs  []agent.ToolSpec
	modes  map[string]agent.ToolExecutionMode
	byName map[string]agent.Tool
}

func newToolCatalog(tools []agent.Tool) (*toolCatalog, error) {
	catalog := &toolCatalog{
		byName: make(map[string]agent.Tool, len(tools)),
		modes:  make(map[string]agent.ToolExecutionMode),
	}
	for _, tool := range tools {
		if tool == nil {
			return nil, errors.New("tool is nil")
		}
		spec := tool.Spec()
		if strings.TrimSpace(spec.Name) == "" {
			return nil, errors.New("tool name is empty")
		}
		if _, exists := catalog.byName[spec.Name]; exists {
			return nil, fmt.Errorf("duplicate tool %q", spec.Name)
		}
		if len(spec.Parameters) == 0 {
			spec.Parameters = json.RawMessage(`{"type":"object"}`)
		}
		if !json.Valid(spec.Parameters) {
			return nil, fmt.Errorf("tool %q has invalid parameters JSON", spec.Name)
		}
		if err := spec.ExecutionMode.Validate(); err != nil {
			return nil, fmt.Errorf("tool %q: %w", spec.Name, err)
		}
		if spec.ExecutionMode != "" {
			catalog.modes[spec.Name] = spec.ExecutionMode
		}
		spec = spec.Clone()
		catalog.specs = append(catalog.specs, spec)
		catalog.byName[spec.Name] = tool
	}
	return catalog, nil
}

func (c *toolCatalog) selectSpecs(specs []agent.ToolSpec) *toolCatalog {
	selected := &toolCatalog{specs: specs, byName: make(map[string]agent.Tool, len(specs)), modes: make(map[string]agent.ToolExecutionMode, len(specs))}
	for _, spec := range specs {
		selected.byName[spec.Name] = c.byName[spec.Name]
		selected.modes[spec.Name] = c.modes[spec.Name]
	}
	return selected
}

// SetTools replaces the catalog for future requests. The returned channel
// closes when any in-flight request and its tool calls have finished.
func (s *Session) SetTools(tools []agent.Tool) (<-chan struct{}, error) {
	catalog, err := newToolCatalog(tools)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replaceCatalog(catalog), nil
}

// SetExecution atomically installs a provider, system prompt and tool catalog.
func (s *Session) SetExecution(provider agent.Provider, system string, tools []agent.Tool) (<-chan struct{}, error) {
	if provider == nil {
		return nil, errors.New("session requires a provider")
	}
	catalog, err := newToolCatalog(tools)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.provider, s.system = provider, system
	return s.replaceCatalog(catalog), nil
}

func (s *Session) replaceCatalog(catalog *toolCatalog) <-chan struct{} {
	s.catalog = catalog
	if s.requestDone != nil {
		return s.inputCalls.Drained(s.requestDone)
	}
	return s.inputCalls.Drained()
}

func (s *Session) request() (agent.Request, *toolCatalog, agent.Provider) {
	s.mu.Lock()
	catalog := s.catalog
	s.requestDone = make(chan struct{})
	specs := slices.Clone(catalog.specs)
	for i := range specs {
		specs[i] = specs[i].Clone()
	}
	model, system, provider := s.model, s.system, s.provider
	s.mu.Unlock()
	return agent.Request{
		Model: model, System: system, Tools: specs,
	}, catalog, provider
}

// acquireProvider pins the provider for a standalone input or summary call.
func (s *Session) acquireProvider() (agent.Provider, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requestDone = make(chan struct{})
	return s.provider, s.model
}

func (s *Session) releaseRequest() {
	s.mu.Lock()
	defer s.mu.Unlock()
	close(s.requestDone)
	s.requestDone = nil
}

func truncated(reason string) bool {
	switch reason {
	case "length", "max_tokens", "max_output_tokens":
		return true
	default:
		return false
	}
}

type toolResult struct {
	content []agent.Block
	err     error
}

func (s *Session) executeTools(ctx context.Context, catalog *toolCatalog, calls []agent.ModelToolCall, mode agent.ToolExecutionMode) error {
	mode = agent.ToolBatchMode(mode, calls, func(name string) agent.ToolExecutionMode {
		return catalog.modes[name]
	})
	return agent.RunToolBatch(mode, len(calls), func(i int) {
		block := calls[i].Block
		s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: block.ID, ToolName: block.Name, Block: &block})
	}, func(i int) (Entry, error) {
		block := calls[i].Block
		result := s.executeTool(ctx, catalog, calls[i])
		message := cloneMessage(agent.ToolResultMessage(block.ID, result.content, result.err))
		entry := MessageEntry(message)
		entry.ID = rand.Text()
		s.emit(entry.ToolEndEvent(block.Name))
		return entry, nil
	}, func(_ int, entry Entry) error {
		// The assistant entry already names these calls. Pair it with results
		// even when cancellation stopped some or all tools from executing.
		return s.appendToolResult(context.WithoutCancel(ctx), entry)
	})
}

func (s *Session) executeTool(ctx context.Context, catalog *toolCatalog, call agent.ModelToolCall) (result toolResult) {
	block := call.Block
	if ctx.Err() != nil {
		return toolResult{err: errors.New(agent.SkippedToolCall)}
	}
	if call.Error != "" {
		return toolResult{err: errors.New(call.Error)}
	}
	tool := catalog.byName[block.Name]
	if tool == nil {
		return toolResult{err: fmt.Errorf("tool %q was not declared for this request", block.Name)}
	}
	defer func() {
		if value := recover(); value != nil {
			result = toolResult{err: fmt.Errorf("tool panicked: %v", value)}
		}
	}()
	result.content, result.err = tool.Execute(agent.WithToolCallID(ctx, block.ID), slices.Clone(block.Arguments), func(update string) {
		s.emit(agent.Event{
			Type: agent.EventToolExecutionDelta, ToolCallID: block.ID,
			ToolName: block.Name, Output: update,
		})
	})
	if result.err != nil && ctx.Err() != nil {
		result.err = fmt.Errorf("tool was interrupted after execution began; verify its outcome before repeating it: %w", result.err)
	}
	return result
}

func (s *Session) appendToolResult(ctx context.Context, entry Entry) error {
	id, err := s.append(ctx, entry)
	if err != nil {
		return err
	}
	s.emit(agent.Event{Type: agent.EventMessageEnd, EntryID: id, Message: entry.Message})
	return nil
}

func (s *Session) recoverTools(ctx context.Context) error {
	for _, block := range pendingToolCalls(s.Messages()) {
		unknown := "no tool result was recorded before interruption; verify its outcome before repeating it"
		message := agent.ToolResultMessage(block.ID, nil, errors.New(unknown))
		entry := Entry{Type: EntryMessage, ID: rand.Text(), Message: &message}
		s.emit(agent.ToolEndEvent(entry.ID, block.Name, message))
		if err := s.appendToolResult(ctx, entry); err != nil {
			return err
		}
	}
	return nil
}

func pendingToolCalls(messages []agent.Message) []agent.Block {
	resolved := make(map[string]bool)
	i := len(messages) - 1
	for ; i >= 0 && messages[i].Role == "tool"; i-- {
		resolved[messages[i].ToolCallID] = true
	}
	if i < 0 || messages[i].Role != "assistant" {
		return nil
	}
	var pending []agent.Block
	for _, block := range messages[i].Content {
		if block.Type == "tool_call" && !resolved[block.ID] {
			pending = append(pending, block)
		}
	}
	return pending
}
