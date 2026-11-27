package session

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/transcript"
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
		if err := transcript.ValidateToolName(spec.Name); err != nil {
			return nil, err
		}
		if _, exists := catalog.byName[spec.Name]; exists {
			return nil, fmt.Errorf("duplicate tool %q", spec.Name)
		}
		spec, err := transcript.NormalizeToolSpec(spec)
		if err != nil {
			return nil, err
		}
		if spec.ExecutionMode != "" {
			catalog.modes[spec.Name] = spec.ExecutionMode
		}
		catalog.specs = append(catalog.specs, spec)
		catalog.byName[spec.Name] = tool
	}
	return catalog, nil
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
		return s.requestDone
	}
	done := make(chan struct{})
	close(done)
	return done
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
		message := transcript.CloneMessage(agent.ToolResultMessage(block.ID, result.content, result.err))
		entry := transcript.MessageEntry(message)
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
	toolCtx := agent.WithToolIdentity(ctx, block.ID, "")
	result.content, result.err = tool.Execute(toolCtx, slices.Clone(block.Arguments), func(update string) {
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
	for _, block := range transcript.PendingToolCalls(s.Messages()) {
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
