package mcpclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/trace"
)

type handshakeSessionKey struct{}

type handshakeSessionOverride struct {
	protocol  string
	sessionID string
}

func withHandshakeSession(ctx context.Context, protocol, sessionID string) context.Context {
	return context.WithValue(ctx, handshakeSessionKey{}, handshakeSessionOverride{
		protocol:  protocol,
		sessionID: sessionID,
	})
}

func handshakeSessionFromContext(ctx context.Context) (handshakeSessionOverride, bool) {
	if ctx == nil {
		return handshakeSessionOverride{}, false
	}
	v, ok := ctx.Value(handshakeSessionKey{}).(handshakeSessionOverride)
	return v, ok
}

type httpSessionHooks struct {
	state           func() (protocol, sessionID string, epoch uint64)
	takeSession     func() (protocol, sessionID string)
	setResponseMode func(mode string)
}

type httpTransport struct {
	cfg           Config
	http          *http.Client
	hooks         httpSessionHooks
	headerSecrets []string

	closeOnce sync.Once
	closeErr  error
}

func newHTTPTransport(cfg Config, hooks httpSessionHooks) *httpTransport {
	base := cfg.HTTPClient
	if base == nil {
		base = &http.Client{Timeout: defaultTimeout}
	}
	noRedirect := *base
	noRedirect.CheckRedirect = func(*http.Request, []*http.Request) error {
		return errors.New("mcpclient: HTTP redirects are disabled")
	}
	return &httpTransport{
		cfg:           cfg,
		http:          &noRedirect,
		hooks:         hooks,
		headerSecrets: collectHeaderSecrets(cfg.Headers),
	}
}

func (t *httpTransport) secrets(token string) []string {
	secrets := make([]string, 0, len(t.headerSecrets)+2)
	if token != "" {
		secrets = append(secrets, token)
	}
	if t.cfg.BearerToken != "" {
		secrets = append(secrets, t.cfg.BearerToken)
	}
	secrets = append(secrets, t.headerSecrets...)
	return secrets
}

func (t *httpTransport) do(ctx context.Context, body []byte, withIdempotency bool) (rpcEnvelope, http.Header, error) {
	id, err := extractRequestID(body)
	if err != nil {
		return rpcEnvelope{}, nil, err
	}
	resp, token, sid, epoch, err := t.post(ctx, body, withIdempotency)
	secrets := t.secrets(token)
	if err != nil {
		return rpcEnvelope{}, nil, redactSecrets(err, secrets...)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		cleanBody := redactString(strings.TrimSpace(string(msg)), secrets...)
		return rpcEnvelope{}, nil, &httpStatusError{
			code:         resp.StatusCode,
			body:         cleanBody,
			sessionID:    sid,
			sessionEpoch: epoch,
		}
	}
	var env rpcEnvelope
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.HasPrefix(ct, "text/event-stream") {
		if t.hooks.setResponseMode != nil {
			t.hooks.setResponseMode("sse")
		}
		env, err = readSSEResponse(resp.Body, id, t.cfg.MaxResponseBytes)
	} else {
		if t.hooks.setResponseMode != nil {
			t.hooks.setResponseMode("json")
		}
		env, err = readJSONResponse(resp.Body, t.cfg.MaxResponseBytes)
	}
	if err != nil {
		return rpcEnvelope{}, nil, redactSecrets(err, secrets...)
	}
	if env.Error != nil {
		return rpcEnvelope{}, nil, redactSecrets(env.Error, secrets...)
	}
	return env, resp.Header, nil
}

func (t *httpTransport) notify(ctx context.Context, body []byte) error {
	resp, token, sid, epoch, err := t.post(ctx, body, false)
	secrets := t.secrets(token)
	if err != nil {
		return redactSecrets(err, secrets...)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		cleanBody := redactString(strings.TrimSpace(string(msg)), secrets...)
		return &httpStatusError{
			code:         resp.StatusCode,
			body:         cleanBody,
			sessionID:    sid,
			sessionEpoch: epoch,
		}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return nil
}

func (t *httpTransport) close(ctx context.Context) error {
	t.closeOnce.Do(func() {
		if t.hooks.takeSession == nil {
			return
		}
		proto, sid := t.hooks.takeSession()
		if sid == "" {
			return
		}
		if ctx == nil {
			ctx = context.Background()
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, t.cfg.Endpoint, nil)
		if err != nil {
			t.closeErr = err
			return
		}
		t.applyCustomHeaders(req)
		if req.Header.Get("X-Client") == "" {
			req.Header.Set("X-Client", "dura")
		}
		if proto != "" {
			req.Header.Set("MCP-Protocol-Version", proto)
		}
		req.Header.Set("Mcp-Session-Id", sid)
		id := agent.IdentityFromContext(ctx)
		token, err := t.resolveBearerToken(ctx, id)
		secrets := t.secrets(token)
		if err != nil {
			t.closeErr = redactSecrets(err, secrets...)
			return
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := t.http.Do(req)
		if err == nil {
			trace.GatewayResponse(ctx, resp.Header.Get("X-Request-Id"))
		}
		if err != nil {
			t.closeErr = redactSecrets(err, secrets...)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			return
		}
		if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotImplemented {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			return
		}
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		cleanBody := redactString(strings.TrimSpace(string(msg)), secrets...)
		t.closeErr = &httpStatusError{
			code:      resp.StatusCode,
			body:      cleanBody,
			sessionID: sid,
		}
	})
	return t.closeErr
}

func (t *httpTransport) post(ctx context.Context, body []byte, withIdempotency bool) (*http.Response, string, string, uint64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, "", "", 0, err
	}
	// Apply user custom headers first so protocol/session/identity headers stay authoritative.
	t.applyCustomHeaders(req)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if req.Header.Get("X-Client") == "" {
		req.Header.Set("X-Client", "dura")
	}
	var proto, sid string
	var epoch uint64
	if ov, ok := handshakeSessionFromContext(ctx); ok {
		proto, sid = ov.protocol, ov.sessionID
	} else if t.hooks.state != nil {
		proto, sid, epoch = t.hooks.state()
	}
	if proto != "" {
		req.Header.Set("MCP-Protocol-Version", proto)
	}
	if sid != "" {
		req.Header.Set("Mcp-Session-Id", sid)
	}
	id := agent.IdentityFromContext(ctx)
	if id.TraceID != "" {
		req.Header.Set("X-Trace-Id", id.TraceID)
	}
	if id.AgentID != "" {
		req.Header.Set("X-Agent-Id", id.AgentID)
	}
	if id.ParentAgentID != "" {
		req.Header.Set("X-Parent-Agent-Id", id.ParentAgentID)
	}
	if id.ToolCallID != "" {
		req.Header.Set("X-Tool-Call-Id", id.ToolCallID)
	}
	if withIdempotency && id.IntentID != "" {
		req.Header.Set("X-Idempotency-Key", id.IntentID)
	}
	token, err := t.resolveBearerToken(ctx, id)
	if err != nil {
		return nil, "", sid, epoch, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := t.http.Do(req)
	if err == nil {
		trace.GatewayResponse(ctx, resp.Header.Get("X-Request-Id"))
	}
	return resp, token, sid, epoch, err
}

func (t *httpTransport) applyCustomHeaders(req *http.Request) {
	for k, v := range t.cfg.Headers {
		key := strings.TrimSpace(k)
		if key == "" {
			continue
		}
		req.Header.Set(key, v)
	}
}

func (t *httpTransport) resolveBearerToken(ctx context.Context, id agent.RequestIdentity) (string, error) {
	if fn := agent.CredentialFuncFromContext(ctx); fn != nil {
		token, err := fn(ctx, agent.CredentialRequest{TargetURL: t.cfg.Endpoint, Identity: id})
		if err != nil {
			return "", fmt.Errorf("mcpclient: resolve delegated credential: %w", err)
		}
		if token != "" {
			return token, nil
		}
	}
	return t.cfg.BearerToken, nil
}
