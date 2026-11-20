package agent

import (
	"context"
	"encoding/json"
)

// ProviderRequest carries the encoded JSON body and resolved HTTP protocol.
type ProviderRequest struct {
	API     string          `json:"api"`
	Model   string          `json:"model"`
	Payload json.RawMessage `json:"payload"`
}

type providerRequestKey struct{}

type ProviderRequestHook func(context.Context, ProviderRequest) (json.RawMessage, error)

func WithProviderRequestHook(ctx context.Context, hook ProviderRequestHook) context.Context {
	return context.WithValue(ctx, providerRequestKey{}, hook)
}

func TransformProviderRequest(ctx context.Context, request ProviderRequest) (json.RawMessage, error) {
	if hook, ok := ctx.Value(providerRequestKey{}).(ProviderRequestHook); ok {
		return hook(ctx, request)
	}
	return request.Payload, nil
}
