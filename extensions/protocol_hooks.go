package extensions

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

type hookName string

const (
	hookBeforeRequest         hookName = "before_request"
	hookBeforeProviderRequest hookName = "before_provider_request"
	hookInput                 hookName = "input"
	hookToolCall              hookName = "tool_call"
	hookToolResult            hookName = "tool_result"
	hookResourcesDiscover     hookName = "resources_discover"
	hookMCPServersChange      hookName = "mcp_servers_change"
	hookCacheWarmingDecision  hookName = "cache_warming_decision"
)

func (h *Host) registerHooks(process *process, regs registration) error {
	var hookNames []string
	for _, name := range regs.Hooks {
		switch name {
		case hookBeforeRequest, hookBeforeProviderRequest, hookInput, hookBeforeSwitch, hookBeforeFork, hookSessionShutdown, hookSessionStart,
			hookBeforeCompact, hookCompact, hookCompactFailed, hookBeforeAgentStart, hookModelResponse, hookProviderResponse, hookResourcesDiscover, hookMCPServersChange, hookCacheWarmingDecision:
		case hookToolCall, hookToolResult:
			if strings.TrimSpace(regs.HookVersion) == "" {
				return fmt.Errorf("extension %s: tool hooks require hookVersion", process.path)
			}
		default:
			return fmt.Errorf("extension %s: unknown hook %q", process.path, name)
		}
		if slices.Contains(h.hooks[name], process) {
			return fmt.Errorf("extension %s: duplicate hook %q", process.path, name)
		}
		h.hooks[name] = append(h.hooks[name], process)
		hookNames = append(hookNames, string(name))
	}
	if len(hookNames) == 0 {
		return nil
	}
	data, err := os.ReadFile(process.path)
	if err != nil {
		return fmt.Errorf("read hook generation %s: %w", process.path, err)
	}
	slices.Sort(hookNames)
	identity := []string{process.path, regs.HookVersion, fmt.Sprintf("%x", sha256.Sum256(data))}
	h.hookVersions = append(h.hookVersions, fingerprint(append(identity, hookNames...)))
	return nil
}

// Hooks returns callbacks backed by this host generation. Hooks run in the
// order of the paths supplied to Open.
func (h *Host) Hooks() Hooks {
	if len(h.hookVersions) == 0 {
		return Hooks{}
	}
	hooks := Hooks{Version: fingerprint(h.hookVersions)}
	if len(h.hooks[hookBeforeRequest]) > 0 {
		hooks.BeforeRequest = h.beforeRequest
	}
	if len(h.hooks[hookBeforeProviderRequest]) > 0 {
		hooks.beforeProviderRequest = h.beforeProviderRequest
	}
	if len(h.hooks[hookInput]) > 0 {
		hooks.Input = h.transformInput
	}
	if len(h.hooks[hookToolCall]) > 0 {
		hooks.toolArguments = h.prepareToolArguments
		hooks.ToolCall = func(ctx context.Context, call ToolCall) error {
			if agent.ToolArgumentsPrepared(ctx) {
				return nil
			}
			_, err := h.prepareToolArguments(ctx, call)
			return err
		}
	}
	if len(h.hooks[hookToolResult]) > 0 {
		hooks.ToolResult = h.transformToolResult
	}
	h.installLifecycleHooks(&hooks)
	return hooks
}

type requestParams struct {
	Model    string           `json:"model"`
	System   string           `json:"system"`
	Messages []agent.Message  `json:"messages"`
	Tools    []agent.ToolSpec `json:"tools"`
}

func (h *Host) beforeRequest(ctx context.Context, request agent.Request) (RequestPatch, error) {
	if err := h.begin(); err != nil {
		return RequestPatch{}, err
	}
	defer h.end()
	var patches RequestPatch
	for _, process := range h.hooks[hookBeforeRequest] {
		var patch RequestPatch
		params := requestParams{request.Model, request.System, request.Messages, request.Tools}
		if err := process.call(ctx, "hook/before_request", params, &patch, nil); err != nil {
			return RequestPatch{}, err
		}
		patch.apply(&request)
		if patch.System != nil {
			patches.System = patch.System
		}
		if patch.Messages != nil {
			patches.Messages = patch.Messages
		}
	}
	return patches, nil
}

type inputParams struct {
	Message agent.Message `json:"message"`
}

func (h *Host) transformInput(ctx context.Context, input agent.Message) (agent.Message, error) {
	if err := h.begin(); err != nil {
		return agent.Message{}, err
	}
	defer h.end()
	for _, process := range h.hooks[hookInput] {
		var result struct {
			Message *agent.Message `json:"message,omitempty"`
		}
		if err := process.call(ctx, "hook/input", inputParams{input}, &result, nil); err != nil {
			return agent.Message{}, err
		}
		if result.Message != nil {
			input = *result.Message
		}
	}
	return input, nil
}

func (h *Host) beforeProviderRequest(ctx context.Context, event agent.ProviderRequest) (json.RawMessage, error) {
	if err := h.begin(); err != nil {
		return nil, err
	}
	defer h.end()
	for _, process := range h.hooks[hookBeforeProviderRequest] {
		var result struct {
			Payload json.RawMessage `json:"payload"`
		}
		if err := process.call(ctx, "hook/before_provider_request", event, &result, nil); err != nil {
			return nil, err
		}
		if result.Payload != nil {
			if !isJSONObject(result.Payload) {
				return nil, errors.New("before_provider_request payload must be a JSON object")
			}
			event.Payload = result.Payload
		}
	}
	return event.Payload, nil
}

func (h *Host) prepareToolArguments(ctx context.Context, call ToolCall) (json.RawMessage, error) {
	if err := h.begin(); err != nil {
		return nil, err
	}
	defer h.end()
	if len(call.Arguments) == 0 {
		call.Arguments = json.RawMessage(`{}`)
	}
	for _, process := range h.hooks[hookToolCall] {
		var result struct {
			Deny      string          `json:"deny,omitempty"`
			Block     bool            `json:"block,omitempty"`
			Reason    string          `json:"reason,omitempty"`
			Arguments json.RawMessage `json:"arguments,omitempty"`
		}
		if err := process.call(ctx, "hook/tool_call", call, &result, nil); err != nil {
			return nil, err
		}
		if result.Deny != "" {
			return nil, errors.New(result.Deny)
		}
		if result.Block {
			if result.Reason == "" {
				result.Reason = "blocked by extension"
			}
			return nil, errors.New(result.Reason)
		}
		if result.Arguments != nil {
			if !isJSONObject(result.Arguments) {
				return nil, errors.New("tool_call arguments must be a JSON object")
			}
			call.Arguments = result.Arguments
		}
	}
	return call.Arguments, nil
}

func isJSONObject(raw json.RawMessage) bool {
	return len(raw) > 0 && raw[0] == '{' && json.Valid(raw)
}

func (h *Host) transformToolResult(ctx context.Context, result ToolResult) (ToolResult, error) {
	if err := h.begin(); err != nil {
		return ToolResult{}, err
	}
	defer h.end()
	if len(result.Arguments) == 0 {
		result.Arguments = json.RawMessage(`{}`)
	}
	for _, process := range h.hooks[hookToolResult] {
		var patch struct {
			Content          *[]agent.Block  `json:"content,omitempty"`
			StructuredOutput json.RawMessage `json:"structuredOutput,omitempty"`
			Error            *string         `json:"error,omitempty"`
		}
		if err := process.call(ctx, "hook/tool_result", result, &patch, nil); err != nil {
			return ToolResult{}, err
		}
		if patch.Content != nil {
			result.Content = *patch.Content
		}
		if patch.StructuredOutput != nil {
			result.StructuredOutput = patch.StructuredOutput
		}
		if patch.Error != nil && (result.Error == "" || *patch.Error != "") {
			result.Error = *patch.Error
		}
	}
	return result, nil
}
