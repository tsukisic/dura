package agent

import "context"

// RequestIdentity carries immutable correlation identifiers across model and tool calls.
type RequestIdentity struct {
	TraceID       string
	AgentID       string
	ParentAgentID string
	ToolCallID    string
	IntentID      string
}

// CredentialRequest describes an outbound HTTP call requesting a delegated token.
type CredentialRequest struct {
	TargetURL string
	Identity  RequestIdentity
	Scopes    []string
}

// CredentialFunc resolves a per-request bearer token. Returning ("", nil) leaves
// static credentials untouched; returning an error must fail closed without falling
// back to static credentials.
type CredentialFunc func(context.Context, CredentialRequest) (string, error)

type identityKey struct{}
type credentialFuncKey struct{}

// WithIdentity attaches an immutable RequestIdentity to ctx.
func WithIdentity(ctx context.Context, id RequestIdentity) context.Context {
	return context.WithValue(ctx, identityKey{}, id)
}

// IdentityFromContext returns the RequestIdentity stored in ctx, if any.
func IdentityFromContext(ctx context.Context) RequestIdentity {
	if ctx == nil {
		return RequestIdentity{}
	}
	id, _ := ctx.Value(identityKey{}).(RequestIdentity)
	return id
}

// WithToolIdentity derives a tool-call identity while preserving trace and agent lineage.
// Passing an empty intentID explicitly clears any inherited parent intent ID.
func WithToolIdentity(ctx context.Context, toolCallID, intentID string) context.Context {
	id := IdentityFromContext(ctx)
	id.ToolCallID = toolCallID
	id.IntentID = intentID
	return WithIdentity(ctx, id)
}

// WithChildAgentIdentity derives an identity for a child agent under the current agent.
// ToolCallID and IntentID are cleared so child calls never reuse parent idempotency keys.
func WithChildAgentIdentity(ctx context.Context, childAgentID string) context.Context {
	id := IdentityFromContext(ctx)
	id.ParentAgentID = id.AgentID
	id.AgentID = childAgentID
	id.ToolCallID = ""
	id.IntentID = ""
	return WithIdentity(ctx, id)
}

// WithCredentialFunc attaches a per-request credential resolver to ctx.
func WithCredentialFunc(ctx context.Context, fn CredentialFunc) context.Context {
	return context.WithValue(ctx, credentialFuncKey{}, fn)
}

// CredentialFuncFromContext returns the per-request credential resolver in ctx, if any.
func CredentialFuncFromContext(ctx context.Context) CredentialFunc {
	if ctx == nil {
		return nil
	}
	fn, _ := ctx.Value(credentialFuncKey{}).(CredentialFunc)
	return fn
}
