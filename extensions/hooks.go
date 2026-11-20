package extensions

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/internal/providercap"
	"github.com/tsukisic/gopi/sdk/durabletool"
)

// Hooks wraps providers and tools with one generation of embedded callbacks.
// Set Version whenever a tool gate or result transform changes behavior.
type Hooks struct {
	lifecycleHooks
	Version               string
	BeforeRequest         func(context.Context, agent.Request) (RequestPatch, error)
	Input                 func(context.Context, agent.Message) (agent.Message, error)
	ToolCall              func(context.Context, ToolCall) error
	beforeProviderRequest agent.ProviderRequestHook
	toolArguments         func(context.Context, ToolCall) (json.RawMessage, error)
	ToolResult            func(context.Context, ToolResult) (ToolResult, error)
}

// RequestPatch can replace the system instruction and model-visible context.
// The request keeps its selected model and declared tools.
type RequestPatch struct {
	System   *string          `json:"system,omitempty"`
	Messages *[]agent.Message `json:"messages,omitempty"`
}

func (patch RequestPatch) apply(request *agent.Request) {
	if patch.System != nil {
		request.System = *patch.System
	}
	if patch.Messages != nil {
		request.Messages = *patch.Messages
	}
}

// ToolCall describes the arguments and model call ID passed to the tool.
type ToolCall struct {
	ID        string          `json:"toolCallId,omitempty"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// ToolResult carries the tool outcome before it is handed back to the model.
type ToolResult struct {
	ToolCall
	Content          []agent.Block   `json:"content"`
	StructuredOutput json.RawMessage `json:"structuredOutput,omitempty"`
	Error            string          `json:"error,omitempty"`
}

// WrapProvider adapts input and request callbacks to the shared provider interface.
func (hooks Hooks) WrapProvider(base agent.Provider) agent.Provider {
	if base == nil || (hooks.Input == nil && hooks.BeforeRequest == nil && hooks.beforeProviderRequest == nil && hooks.Version == "" && !hooks.lifecycleHooks.active()) {
		return base
	}
	p := &hookedProvider{base: base, hooks: hooks}
	if deferred, ok := base.(agent.DeferredProvider); ok {
		return &hookedDeferredProvider{hookedProvider: p, deferred: deferred}
	}
	return p
}

type hookedProvider struct {
	base  agent.Provider
	hooks Hooks
}

func (p *hookedProvider) ProviderBase() any { return p.base }

// DurableProviderVersion identifies the hooks used for a checkpointed request.
func (p *hookedProvider) DurableProviderVersion() string {
	base, ok := providercap.Find[interface{ DurableProviderVersion() string }](p.base)
	if !ok {
		return p.hooks.Version
	}
	baseVersion := base.DurableProviderVersion()
	if baseVersion == "" {
		return p.hooks.Version
	}
	if p.hooks.Version == "" {
		return baseVersion
	}
	return fingerprint([]string{baseVersion, p.hooks.Version})
}

func (p *hookedProvider) TransformInput(ctx context.Context, message agent.Message) (agent.Message, error) {
	message, err := agent.TransformInput(ctx, p.base, message)
	if err != nil || p.hooks.Input == nil {
		return message, err
	}
	return p.hooks.Input(ctx, message)
}

func (p *hookedProvider) Stream(ctx context.Context, request agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	if p.hooks.BeforeRequest != nil {
		patch, err := p.hooks.BeforeRequest(ctx, cloneRequest(request))
		if err != nil {
			return agent.Reply{}, fmt.Errorf("before request hook: %w", err)
		}
		patch.apply(&request)
	}
	if err := ctx.Err(); err != nil {
		return agent.Reply{}, err
	}
	if hook := p.hooks.beforeProviderRequest; hook != nil {
		parent := ctx
		ctx = agent.WithProviderRequestHook(ctx, func(ctx context.Context, event agent.ProviderRequest) (json.RawMessage, error) {
			payload, err := agent.TransformProviderRequest(parent, event)
			if err != nil {
				return nil, err
			}
			event.Payload = payload
			return hook(ctx, event)
		})
	}
	return p.observeResponse(ctx, request.Model, func(ctx context.Context) (agent.Reply, error) {
		return p.base.Stream(ctx, request, emit)
	})
}

func (p *hookedProvider) observeResponse(ctx context.Context, model string, run func(context.Context) (agent.Reply, error)) (agent.Reply, error) {
	if hook := p.hooks.providerResponse; hook != nil {
		parent := ctx
		ctx = agent.WithProviderResponseHook(ctx, func(response agent.ProviderResponse) {
			agent.NotifyProviderResponse(parent, response)
			hook(response)
		})
	}
	reply, err := run(ctx)
	if hook := p.hooks.modelResponse; hook != nil && ctx.Err() == nil {
		event := modelResponse{Model: model, Content: cloneBlocks(reply.Content), StopReason: reply.StopReason, Usage: reply.Usage}
		if err != nil {
			event.Error = err.Error()
		}
		hook(event)
	}
	if reply.Deferred != nil && reply.Deferred.Poll != nil &&
		(p.hooks.providerResponse != nil || p.hooks.modelResponse != nil) {
		handle := *reply.Deferred
		poll := handle.Poll
		handle.Poll = func(ctx context.Context, emit func(agent.Block) error) (agent.Reply, error) {
			return p.observeResponse(ctx, model, func(ctx context.Context) (agent.Reply, error) {
				return poll(ctx, emit)
			})
		}
		reply.Deferred = &handle
	}
	return reply, err
}

func (p *hookedProvider) DeferredProviderFor(model string) agent.DeferredProvider {
	if deferred := providercap.Deferred[agent.DeferredProvider](p.base, model); deferred != nil {
		return &hookedDeferredProvider{hookedProvider: p, deferred: deferred}
	}
	return nil
}

type hookedDeferredProvider struct {
	*hookedProvider
	deferred agent.DeferredProvider
}

func (p *hookedDeferredProvider) PollDeferred(ctx context.Context, model, token string, emit func(agent.Block) error) (agent.Reply, error) {
	return p.observeResponse(ctx, model, func(ctx context.Context) (agent.Reply, error) {
		return p.deferred.PollDeferred(ctx, model, token, emit)
	})
}

func (p *hookedDeferredProvider) CancelDeferred(ctx context.Context, model, token string) error {
	return p.deferred.CancelDeferred(ctx, model, token)
}

// WrapTools pins gate and transform callbacks to a tool catalog generation.
func (hooks Hooks) WrapTools(tools []agent.Tool) ([]agent.Tool, error) {
	wrapped := slices.Clone(tools)
	if hooks.ToolCall == nil && hooks.toolArguments == nil && hooks.ToolResult == nil && hooks.Version == "" {
		return wrapped, nil
	}
	if strings.TrimSpace(hooks.Version) == "" {
		return nil, errors.New("tool hooks require a stable version")
	}
	for i, base := range wrapped {
		if base == nil {
			return nil, errors.New("tool is nil")
		}
		var baseVersion string
		if versioned, ok := base.(interface{ DurableToolVersion() string }); ok {
			baseVersion = versioned.DurableToolVersion()
		}
		version := fingerprint([]string{
			"gopi-tool-hooks-v1", fmt.Sprintf("%T", base), baseVersion, hooks.Version,
			fmt.Sprint(hooks.ToolCall != nil || hooks.toolArguments != nil), fmt.Sprint(hooks.ToolResult != nil),
		})
		spec := base.Spec().Clone()
		tool := &hookedTool{base: base, spec: spec, hooks: hooks, version: version}
		wrapped[i] = tool.withCapabilities()
	}
	return wrapped, nil
}

type hookedTool struct {
	base    agent.Tool
	spec    agent.ToolSpec
	hooks   Hooks
	version string
}

func (t *hookedTool) Spec() agent.ToolSpec {
	return t.spec.Clone()
}
func (t *hookedTool) DurableToolVersion() string { return t.version }
func (t *hookedTool) DurableNestedEffects() bool {
	tool, ok := t.base.(interface{ DurableNestedEffects() bool })
	return ok && tool.DurableNestedEffects()
}

func (t *hookedTool) ReplayPolicy() durable.ReplayPolicy {
	if tool, ok := t.base.(interface{ ReplayPolicy() durable.ReplayPolicy }); ok {
		return tool.ReplayPolicy()
	}
	return durable.ReplayUnsafe
}

func (t *hookedTool) callInfo(ctx context.Context, args json.RawMessage) ToolCall {
	return ToolCall{ID: agent.ToolCallID(ctx), Name: t.spec.Name, Arguments: slices.Clone(args)}
}

func (t *hookedTool) PrepareToolArguments(ctx context.Context, args json.RawMessage) (json.RawMessage, error) {
	if t.hooks.toolArguments == nil {
		return nil, nil
	}
	prepared, err := t.hooks.toolArguments(ctx, t.callInfo(ctx, args))
	if err != nil {
		return nil, fmt.Errorf("tool call blocked for %q: %w", t.spec.Name, err)
	}
	return prepared, ctx.Err()
}

func (t *hookedTool) authorize(ctx context.Context, args json.RawMessage) (json.RawMessage, error) {
	if !agent.ToolArgumentsPrepared(ctx) {
		prepared, err := t.PrepareToolArguments(ctx, args)
		if err != nil {
			return nil, err
		}
		if prepared != nil {
			args = prepared
			ctx = agent.WithPreparedToolArguments(ctx)
		}
	}
	if t.hooks.ToolCall != nil {
		if err := t.hooks.ToolCall(ctx, t.callInfo(ctx, args)); err != nil {
			return nil, fmt.Errorf("tool call blocked for %q: %w", t.spec.Name, err)
		}
	}
	return args, ctx.Err()
}

func (t *hookedTool) Execute(ctx context.Context, args json.RawMessage, emit func(string)) ([]agent.Block, error) {
	args, err := t.authorize(ctx, args)
	if err != nil {
		return nil, err
	}
	content, toolErr := t.base.Execute(ctx, args, emit)
	if t.hooks.ToolResult == nil || ctx.Err() != nil {
		return content, toolErr
	}
	content, state := agent.TakeToolState(content)
	content, preview := agent.TakeToolPreview(content)
	result := ToolResult{ToolCall: t.callInfo(ctx, args), Content: cloneBlocks(content)}
	transformed, err := t.transform(ctx, result, toolErr)
	if err != nil {
		return transformed.Content, err
	}
	output, _ := agent.TakeToolState(transformed.Content)
	output, _ = agent.TakeToolPreview(output)
	if len(preview) > 0 && reflect.DeepEqual(content, output) {
		output = slices.Clone(output)
		output[0].ToolPreview = preview
	}
	return agent.WithToolState(output, state), nil
}

type structuredExecution interface {
	ExecuteStructured(context.Context, json.RawMessage) (json.RawMessage, error)
}

type durableExecution interface {
	ExecuteDurable(context.Context, durabletool.ToolInvocation) (durabletool.ToolExecution, error)
	StructuredOutputSchema() json.RawMessage
}

// Select the method set independently of the tool's hook metadata.
func (t *hookedTool) withCapabilities() agent.Tool {
	structured, hasStructured := t.base.(agent.StructuredTool)
	resumable, hasDurable := t.base.(durabletool.DurableTool)
	canceler, hasCancel := t.base.(durabletool.ToolCanceler)
	s := hookedStructuredTool{hookedTool: t, structured: structured}
	d := hookedDurableTool{tool: t, resumable: resumable}
	switch {
	case hasStructured && hasDurable && hasCancel:
		return struct {
			*hookedTool
			structuredExecution
			durableExecution
			durabletool.ToolCanceler
		}{t, s, d, canceler}
	case hasStructured && hasDurable:
		return struct {
			*hookedTool
			structuredExecution
			durableExecution
		}{t, s, d}
	case hasDurable && hasCancel:
		return struct {
			*hookedTool
			durableExecution
			durabletool.ToolCanceler
		}{t, d, canceler}
	case hasStructured && hasCancel:
		return struct {
			*hookedTool
			structuredExecution
			durabletool.ToolCanceler
		}{t, s, canceler}
	case hasStructured:
		return &s
	case hasDurable:
		return struct {
			*hookedTool
			durableExecution
		}{t, d}
	case hasCancel:
		return struct {
			*hookedTool
			durabletool.ToolCanceler
		}{t, canceler}
	default:
		return t
	}
}

type hookedStructuredTool struct {
	*hookedTool
	structured agent.StructuredTool
}

func (s hookedStructuredTool) ExecuteStructured(ctx context.Context, args json.RawMessage) (json.RawMessage, error) {
	t := s.hookedTool
	args, err := t.authorize(ctx, args)
	if err != nil {
		return nil, err
	}
	value, toolErr := s.structured.ExecuteStructured(ctx, args)
	if t.hooks.ToolResult == nil || ctx.Err() != nil {
		return value, toolErr
	}
	result := ToolResult{ToolCall: t.callInfo(ctx, args), StructuredOutput: slices.Clone(value)}
	transformed, err := t.transform(ctx, result, toolErr)
	return transformed.StructuredOutput, err
}

type hookedDurableTool struct {
	tool      *hookedTool
	resumable durabletool.DurableTool
}

func (d hookedDurableTool) StructuredOutputSchema() json.RawMessage {
	return d.resumable.StructuredOutputSchema()
}

func (d hookedDurableTool) ExecuteDurable(ctx context.Context, invocation durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
	t := d.tool
	ctx = agent.WithToolCallID(ctx, invocation.CallID)
	args, err := t.authorize(ctx, invocation.Arguments)
	if err != nil {
		return durabletool.ToolExecution{}, err
	}
	invocation.Arguments = args
	execution, toolErr := d.resumable.ExecuteDurable(ctx, invocation)
	if t.hooks.ToolResult == nil || ctx.Err() != nil || execution.Park != nil {
		return execution, toolErr
	}
	result := ToolResult{ToolCall: t.callInfo(ctx, invocation.Arguments)}
	var receipt durabletool.ToolResult
	if execution.Result != nil {
		receipt = *execution.Result
		result.Content = cloneBlocks(receipt.Output)
		result.StructuredOutput = slices.Clone(receipt.StructuredOutput)
	} else if toolErr == nil {
		return execution, nil // Let the engine report an invalid execution.
	}
	transformed, err := t.transform(ctx, result, toolErr)
	if err != nil {
		return execution, err
	}
	receipt.Output = transformed.Content
	receipt.StructuredOutput = transformed.StructuredOutput
	execution.Result = &receipt
	return execution, nil
}

func (t *hookedTool) transform(ctx context.Context, result ToolResult, toolErr error) (ToolResult, error) {
	if toolErr != nil {
		result.Error = toolErr.Error()
	}
	transformed, err := t.hooks.ToolResult(ctx, result)
	if err != nil {
		return ToolResult{}, fmt.Errorf("tool result hook failed after %q ran: %w", t.spec.Name, err)
	}
	if toolErr != nil && (transformed.Error == "" || transformed.Error == result.Error) {
		return transformed, toolErr
	}
	if transformed.Error != "" {
		return transformed, errors.New(transformed.Error)
	}
	return transformed, nil
}

func fingerprint(fields []string) string {
	data, _ := json.Marshal(fields)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func cloneRequest(request agent.Request) agent.Request {
	request.Messages = slices.Clone(request.Messages)
	for i := range request.Messages {
		request.Messages[i].Content = cloneBlocks(request.Messages[i].Content)
	}
	request.Tools = slices.Clone(request.Tools)
	for i := range request.Tools {
		request.Tools[i] = request.Tools[i].Clone()
	}
	return request
}

func cloneBlocks(blocks []agent.Block) []agent.Block {
	result := slices.Clone(blocks)
	for i := range result {
		result[i].Arguments = slices.Clone(result[i].Arguments)
	}
	return result
}
