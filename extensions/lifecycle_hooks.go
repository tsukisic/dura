package extensions

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/internal/providercap"
)

const (
	hookBeforeSwitch     hookName = "session_before_switch"
	hookBeforeFork       hookName = "session_before_fork"
	hookSessionShutdown  hookName = "session_shutdown"
	hookSessionStart     hookName = "session_start"
	hookBeforeCompact    hookName = "session_before_compact"
	hookCompact          hookName = "session_compact"
	hookCompactFailed    hookName = "session_compact_failed"
	hookBeforeAgentStart hookName = "before_agent_start"
	hookModelResponse    hookName = "model_response"
	hookProviderResponse hookName = "after_provider_response"
)

type lifecycleHooks struct {
	beforeSessionChange func(context.Context, agent.SessionTransition) error
	afterSessionChange  func(agent.SessionTransition)
	beforeCompaction    func(context.Context, agent.CompactionEvent) (*agent.CompactionPatch, error)
	afterCompaction     func(agent.CompactionEvent)
	beforeAgentStart    func(context.Context, agent.AgentStart) (agent.AgentStartPatch, error)
	providerResponse    func(agent.ProviderResponse)
	modelResponse       func(modelResponse)
}

func (h lifecycleHooks) active() bool {
	return h.beforeSessionChange != nil || h.afterSessionChange != nil ||
		h.beforeCompaction != nil || h.afterCompaction != nil ||
		h.beforeAgentStart != nil || h.modelResponse != nil || h.providerResponse != nil
}

type modelResponse struct {
	Model      string        `json:"model"`
	Content    []agent.Block `json:"content,omitempty"`
	StopReason string        `json:"stopReason,omitempty"`
	Usage      agent.Usage   `json:"usage"`
	Error      string        `json:"error,omitempty"`
}

func (h *Host) installLifecycleHooks(hooks *Hooks) {
	if len(h.hooks[hookBeforeSwitch])+len(h.hooks[hookBeforeFork]) > 0 {
		hooks.beforeSessionChange = h.beforeSessionChange
	}
	if len(h.hooks[hookSessionShutdown])+len(h.hooks[hookSessionStart]) > 0 {
		hooks.afterSessionChange = func(event agent.SessionTransition) {
			h.notifyHook(hookSessionShutdown, event)
			h.notifyHook(hookSessionStart, event)
		}
	}
	if len(h.hooks[hookBeforeCompact]) > 0 {
		hooks.beforeCompaction = h.beforeCompaction
	}
	if len(h.hooks[hookCompact])+len(h.hooks[hookCompactFailed]) > 0 {
		hooks.afterCompaction = func(event agent.CompactionEvent) {
			name := hookCompact
			if event.Error != "" {
				name = hookCompactFailed
			}
			h.notifyHook(name, event)
		}
	}
	if len(h.hooks[hookBeforeAgentStart]) > 0 {
		hooks.beforeAgentStart = h.beforeAgent
	}
	if len(h.hooks[hookModelResponse]) > 0 {
		hooks.modelResponse = func(event modelResponse) { h.notifyHook(hookModelResponse, event) }
	}
	if len(h.hooks[hookProviderResponse]) > 0 {
		hooks.providerResponse = func(event agent.ProviderResponse) { h.notifyHook(hookProviderResponse, event) }
	}
}

func (h *Host) notifyHook(name hookName, event any) {
	if len(h.hooks[name]) == 0 || h.begin() != nil {
		return
	}
	defer h.end()
	wire, err := encodeMessage(0, "hook/"+string(name), event)
	if err != nil {
		return
	}
	for _, process := range h.hooks[name] {
		process.notify(wire)
	}
}

func (h *Host) beforeSessionChange(ctx context.Context, event agent.SessionTransition) error {
	name := hookBeforeSwitch
	if event.Reason == "fork" {
		name = hookBeforeFork
	}
	if len(h.hooks[name]) == 0 {
		return nil
	}
	if err := h.begin(); err != nil {
		return err
	}
	defer h.end()
	for _, process := range h.hooks[name] {
		var result struct {
			Cancel bool `json:"cancel"`
		}
		if err := process.call(ctx, "hook/"+string(name), event, &result, nil); err != nil {
			return err
		}
		if result.Cancel {
			return agent.ErrHookCanceled
		}
	}
	return nil
}

func (h *Host) beforeCompaction(ctx context.Context, event agent.CompactionEvent) (*agent.CompactionPatch, error) {
	if err := h.begin(); err != nil {
		return nil, err
	}
	defer h.end()
	var patch *agent.CompactionPatch
	for _, process := range h.hooks[hookBeforeCompact] {
		var result struct {
			Cancel     bool                   `json:"cancel"`
			Compaction *agent.CompactionPatch `json:"compaction"`
		}
		if err := process.call(ctx, "hook/session_before_compact", event, &result, nil); err != nil {
			return nil, err
		}
		if result.Cancel {
			return nil, agent.ErrHookCanceled
		}
		if result.Compaction != nil {
			patch = result.Compaction
		}
	}
	return patch, nil
}

func (h *Host) beforeAgent(ctx context.Context, event agent.AgentStart) (agent.AgentStartPatch, error) {
	if err := h.begin(); err != nil {
		return agent.AgentStartPatch{}, err
	}
	defer h.end()
	var prompt strings.Builder
	var images []agent.Block
	for _, block := range event.Message.Content {
		switch block.Type {
		case "text":
			prompt.WriteString(block.Text)
		case "image":
			images = append(images, block)
		}
	}
	params := struct {
		agent.AgentStart
		MessageType string        `json:"messageType"`
		Prompt      string        `json:"prompt"`
		Images      []agent.Block `json:"images,omitempty"`
	}{event, event.Message.Role, prompt.String(), images}
	var patch agent.AgentStartPatch
	for _, process := range h.hooks[hookBeforeAgentStart] {
		var result struct {
			SystemPrompt *string         `json:"systemPrompt"`
			Message      json.RawMessage `json:"message"`
			Model        *string         `json:"model"`
			Thinking     *string         `json:"thinking"`
			ActiveTools  *[]string       `json:"activeTools"`
		}
		if err := process.call(ctx, "hook/before_agent_start", params, &result, nil); err != nil {
			return agent.AgentStartPatch{}, err
		}
		if result.SystemPrompt != nil {
			patch.SystemPrompt = result.SystemPrompt
			params.SystemPrompt = *result.SystemPrompt
		}
		patch.MergeSelection(&params.AgentStart, result.Model, result.Thinking, result.ActiveTools)
		if len(result.Message) != 0 && string(result.Message) != "null" {
			message, err := agentStartMessage(result.Message)
			if err != nil {
				return agent.AgentStartPatch{}, err
			}
			patch.Messages = append(patch.Messages, message)
		}
	}
	return patch, nil
}

func agentStartMessage(raw json.RawMessage) (agent.Message, error) {
	var wire struct {
		Role       string          `json:"role"`
		CustomType string          `json:"customType"`
		Content    json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return agent.Message{}, err
	}
	message := agent.Message{Role: wire.Role}
	if message.Role == "" && wire.CustomType != "" {
		message.Role = "custom"
	}
	if message.Role != "user" && message.Role != "custom" {
		return agent.Message{}, fmt.Errorf("before_agent_start: expected user or custom message")
	}
	var text string
	if json.Unmarshal(wire.Content, &text) == nil && text != "" {
		message.Content = []agent.Block{{Type: "text", Text: text}}
	} else if err := json.Unmarshal(wire.Content, &message.Content); err != nil {
		return agent.Message{}, err
	}
	return message, nil
}

func (p *hookedProvider) BeforeSessionChange(ctx context.Context, event agent.SessionTransition) error {
	if base, ok := providercap.Find[agent.SessionLifecycle](p.base); ok {
		if err := base.BeforeSessionChange(ctx, event); err != nil {
			return err
		}
	}
	if hook := p.hooks.beforeSessionChange; hook != nil {
		return hook(ctx, event)
	}
	return nil
}
func (p *hookedProvider) AfterSessionChange(event agent.SessionTransition) {
	if base, ok := providercap.Find[agent.SessionLifecycle](p.base); ok {
		base.AfterSessionChange(event)
	}
	if hook := p.hooks.afterSessionChange; hook != nil {
		hook(event)
	}
}
func (p *hookedProvider) BeforeCompaction(ctx context.Context, event agent.CompactionEvent) (*agent.CompactionPatch, error) {
	var patch *agent.CompactionPatch
	if base, ok := providercap.Find[agent.CompactionLifecycle](p.base); ok {
		var err error
		patch, err = base.BeforeCompaction(ctx, event)
		if err != nil {
			return nil, err
		}
	}
	if hook := p.hooks.beforeCompaction; hook != nil {
		if next, err := hook(ctx, event); next != nil || err != nil {
			return next, err
		}
	}
	return patch, nil
}
func (p *hookedProvider) AfterCompaction(event agent.CompactionEvent) {
	if base, ok := providercap.Find[agent.CompactionLifecycle](p.base); ok {
		base.AfterCompaction(event)
	}
	if hook := p.hooks.afterCompaction; hook != nil {
		hook(event)
	}
}
func (p *hookedProvider) BeforeAgentStart(ctx context.Context, event agent.AgentStart) (agent.AgentStartPatch, error) {
	patch, err := agent.PrepareAgentStart(ctx, p.base, event)
	if err != nil {
		return patch, err
	}
	if hook := p.hooks.beforeAgentStart; hook != nil {
		if patch.SystemPrompt != nil {
			event.SystemPrompt = *patch.SystemPrompt
		}
		patch.MergeSelection(&event, patch.Model, patch.Thinking, patch.ActiveTools)
		next, err := hook(ctx, event)
		if err != nil {
			return next, err
		}
		if next.SystemPrompt != nil {
			patch.SystemPrompt = next.SystemPrompt
		}
		patch.Messages = append(slices.Clone(patch.Messages), next.Messages...)
		patch.MergeSelection(&event, next.Model, next.Thinking, next.ActiveTools)
	}
	return patch, nil
}
