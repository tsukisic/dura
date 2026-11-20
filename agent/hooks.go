package agent

import (
	"context"
	"encoding/json"

	"github.com/tsukisic/gopi/internal/providercap"
)

// InputTransformer can be implemented by a provider wrapper to transform
// freshly submitted user input before it enters the transcript.
type InputTransformer interface {
	TransformInput(context.Context, Message) (Message, error)
}

// TransformInput applies the provider's optional input transform.
func TransformInput(ctx context.Context, provider Provider, message Message) (Message, error) {
	if transformer, ok := providercap.Find[InputTransformer](provider); ok {
		return transformer.TransformInput(ctx, message)
	}
	return message, nil
}

type toolCallIDKey struct{}

// WithToolCallID associates a model tool call with the executing tool.
func WithToolCallID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, toolCallIDKey{}, id)
}

// ToolCallID returns the model's call ID, or an empty string for direct calls.
func ToolCallID(ctx context.Context) string {
	id, _ := ctx.Value(toolCallIDKey{}).(string)
	return id
}

// ToolArgumentPreparer provides a tool's pre-execution argument transform to
// engines that journal the final arguments before starting an external effect.
// A nil result indicates that the tool has no transform.
type ToolArgumentPreparer interface {
	PrepareToolArguments(context.Context, json.RawMessage) (json.RawMessage, error)
}

type toolArgumentsPreparedKey struct{}

func WithPreparedToolArguments(ctx context.Context) context.Context {
	return context.WithValue(ctx, toolArgumentsPreparedKey{}, ToolCallID(ctx))
}

func ToolArgumentsPrepared(ctx context.Context) bool {
	id, ok := ctx.Value(toolArgumentsPreparedKey{}).(string)
	return ok && id == ToolCallID(ctx)
}
