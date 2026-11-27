// Package mcpclient implements a minimal Streamable HTTP MCP client adapted to agent.Tool.
package mcpclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tsukisic/gopi/agent"
)

const (
	defaultProtocolVersion  = "2025-03-26"
	defaultMaxResponseBytes = 4 << 20
	defaultTimeout          = 30 * time.Second
)

// Config configures a Streamable HTTP MCP client.
type Config struct {
	Endpoint string
	// Trusted marks an endpoint whose explicitly allowlisted read-only tools may
	// opt into ReplaySafe. Untrusted endpoints always keep all tools External.
	Trusted bool
	// ContractVersion identifies the expected tool contract version on the server.
	ContractVersion string
	// ReadOnlyAllowlist maps tool name -> required contract version (empty matches any).
	ReadOnlyAllowlist map[string]string
	ProtocolVersion   string
	BearerToken       string
	HTTPClient        *http.Client
	MaxResponseBytes  int64
}

// ToolAnnotations captures standard MCP tool behavior hints.
type ToolAnnotations struct {
	ReadOnlyHint bool `json:"readOnlyHint,omitempty"`
}

// ToolDefinition describes one remote MCP tool returned by tools/list.
type ToolDefinition struct {
	Name        string           `json:"name"`
	Description string           `json:"description,omitempty"`
	InputSchema json.RawMessage  `json:"inputSchema,omitempty"`
	Annotations *ToolAnnotations `json:"annotations,omitempty"`
}

// ReadOnlyTool is implemented by MCP tools discovered as read-only on a trusted endpoint.
type ReadOnlyTool interface {
	IsReadOnly() bool
}

// Client speaks the Streamable HTTP MCP subset:
// initialize -> notifications/initialized -> tools/list -> tools/call.
type Client struct {
	cfg        Config
	http       *http.Client
	nextID     atomic.Int64
	mu         sync.RWMutex
	sessionID  string
	protocol   string
	serverInfo string
}

// New validates cfg and creates a Client with redirects disabled.
func New(cfg Config) (*Client, error) {
	u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, errors.New("mcpclient: Endpoint must be an HTTP or HTTPS URL")
	}
	if u.User != nil || u.Fragment != "" {
		return nil, errors.New("mcpclient: Endpoint must omit user info and fragments")
	}
	cfg.Endpoint = u.String()
	if cfg.ProtocolVersion == "" {
		cfg.ProtocolVersion = defaultProtocolVersion
	}
	if cfg.MaxResponseBytes <= 0 {
		cfg.MaxResponseBytes = defaultMaxResponseBytes
	}
	if cfg.ReadOnlyAllowlist != nil {
		cfg.ReadOnlyAllowlist = maps.Clone(cfg.ReadOnlyAllowlist)
	}
	base := cfg.HTTPClient
	if base == nil {
		base = &http.Client{Timeout: defaultTimeout}
	}
	noRedirect := *base
	noRedirect.CheckRedirect = func(*http.Request, []*http.Request) error {
		return errors.New("mcpclient: HTTP redirects are disabled")
	}
	return &Client{cfg: cfg, http: &noRedirect, protocol: cfg.ProtocolVersion}, nil
}

// Initialize performs protocol handshake and sends notifications/initialized.
func (c *Client) Initialize(ctx context.Context) error {
	params := map[string]any{
		"protocolVersion": c.cfg.ProtocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]string{"name": "gopi", "version": "1"},
	}
	raw, headers, err := c.rpc(ctx, "initialize", params, false)
	if err != nil {
		return err
	}
	var resp struct {
		ProtocolVersion string `json:"protocolVersion"`
		ServerInfo      struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"serverInfo"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return fmt.Errorf("mcpclient: decode initialize result: %w", err)
	}
	c.mu.Lock()
	if resp.ProtocolVersion != "" {
		c.protocol = resp.ProtocolVersion
	}
	if sid := strings.TrimSpace(headers.Get("Mcp-Session-Id")); sid != "" {
		c.sessionID = sid
	}
	if resp.ServerInfo.Name != "" {
		c.serverInfo = resp.ServerInfo.Name + "@" + resp.ServerInfo.Version
	}
	c.mu.Unlock()
	return c.notify(ctx, "notifications/initialized", nil)
}

// ListTools fetches all tools across paginated tools/list responses.
func (c *Client) ListTools(ctx context.Context) ([]ToolDefinition, error) {
	var all []ToolDefinition
	var cursor string
	for page := 0; page < 100; page++ {
		var params any
		if cursor != "" {
			params = map[string]string{"cursor": cursor}
		}
		raw, _, err := c.rpc(ctx, "tools/list", params, false)
		if err != nil {
			return nil, err
		}
		var resp struct {
			Tools      []ToolDefinition `json:"tools"`
			NextCursor string           `json:"nextCursor"`
		}
		if err := json.Unmarshal(raw, &resp); err != nil {
			return nil, fmt.Errorf("mcpclient: decode tools/list: %w", err)
		}
		all = append(all, resp.Tools...)
		if resp.NextCursor == "" {
			return all, nil
		}
		cursor = resp.NextCursor
	}
	return nil, errors.New("mcpclient: tools/list exceeded maximum page limit")
}

// CallTool invokes a remote tool and maps its content blocks to agent.Block.
func (c *Client) CallTool(ctx context.Context, name string, args json.RawMessage) ([]agent.Block, error) {
	if len(bytes.TrimSpace(args)) == 0 {
		args = json.RawMessage("{}")
	}
	params := struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}{Name: name, Arguments: args}
	raw, _, err := c.rpc(ctx, "tools/call", params, true)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Content []struct {
			Type     string `json:"type"`
			Text     string `json:"text,omitempty"`
			Data     string `json:"data,omitempty"`
			MIMEType string `json:"mimeType,omitempty"`
		} `json:"content"`
		IsError bool `json:"isError"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, fmt.Errorf("mcpclient: decode tools/call result: %w", err)
	}
	blocks := make([]agent.Block, 0, len(resp.Content))
	for _, item := range resp.Content {
		switch item.Type {
		case "text":
			blocks = append(blocks, agent.Block{Type: "text", Text: item.Text})
		case "image":
			blocks = append(blocks, agent.Block{Type: "image", MIMEType: item.MIMEType, Data: item.Data})
		default:
			if item.Text != "" {
				blocks = append(blocks, agent.Block{Type: "text", Text: item.Text})
			}
		}
	}
	if resp.IsError {
		msg := "remote MCP tool returned an error"
		for _, b := range blocks {
			if b.Type == "text" && strings.TrimSpace(b.Text) != "" {
				msg = b.Text
				break
			}
		}
		return blocks, &agent.ToolResultError{Message: msg}
	}
	return blocks, nil
}

// Tools initializes the client if needed, lists remote tools, and adapts them to agent.Tool.
func (c *Client) Tools(ctx context.Context) ([]agent.Tool, error) {
	defs, err := c.ListTools(ctx)
	if err != nil {
		return nil, err
	}
	tools := make([]agent.Tool, 0, len(defs))
	for _, def := range defs {
		schema := def.InputSchema
		if len(bytes.TrimSpace(schema)) == 0 {
			schema = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		readOnly := c.isReadOnly(def)
		tools = append(tools, remoteTool{
			client: c,
			spec: agent.ToolSpec{
				Name:        def.Name,
				Description: def.Description,
				Parameters:  schema,
			},
			readOnly:   readOnly,
			replaySafe: readOnly,
			version:    c.toolVersion(def.Name),
		})
	}
	return tools, nil
}

// SameOriginEndpoint derives the standard /mcp endpoint from a model API base URL (e.g. .../v1 -> .../mcp).
func SameOriginEndpoint(baseURL string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return "", errors.New("mcpclient: invalid base URL for same-origin MCP probe")
	}
	u.User, u.RawQuery, u.Fragment = nil, "", ""
	p := strings.TrimRight(u.Path, "/")
	for _, suffix := range []string{"/v1/chat/completions", "/v1/responses", "/v1"} {
		if strings.HasSuffix(p, suffix) {
			p = strings.TrimSuffix(p, suffix)
			break
		}
	}
	u.Path = p + "/mcp"
	return u.String(), nil
}

// ProbeSameOrigin attempts a standard MCP initialize + tools/list against the same-origin
// /mcp path derived from baseURL. Missing/non-MCP endpoints (e.g. 404/405) return (nil, nil, nil).
func ProbeSameOrigin(ctx context.Context, baseURL string, cfg Config) (*Client, []agent.Tool, error) {
	endpoint, err := SameOriginEndpoint(baseURL)
	if err != nil {
		return nil, nil, nil
	}
	cfg.Endpoint = endpoint
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 3 * time.Second}
	}
	c, err := New(cfg)
	if err != nil {
		return nil, nil, nil
	}
	if err := c.Initialize(ctx); err != nil {
		var statusErr *httpStatusError
		if errors.As(err, &statusErr) && (statusErr.code == http.StatusNotFound || statusErr.code == http.StatusMethodNotAllowed || statusErr.code == http.StatusNotImplemented) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	tools, err := c.Tools(ctx)
	if err != nil {
		return nil, nil, err
	}
	return c, tools, nil
}

func (c *Client) isReadOnly(def ToolDefinition) bool {
	if !c.cfg.Trusted {
		return false
	}
	if def.Annotations != nil && def.Annotations.ReadOnlyHint {
		return true
	}
	return c.isReplaySafe(def.Name)
}

func (c *Client) isReplaySafe(name string) bool {
	if !c.cfg.Trusted || c.cfg.ReadOnlyAllowlist == nil {
		return false
	}
	requiredVer, ok := c.cfg.ReadOnlyAllowlist[name]
	if !ok {
		return false
	}
	return requiredVer == "" || requiredVer == c.cfg.ContractVersion
}

func (c *Client) toolVersion(name string) string {
	return "mcp/1/" + c.cfg.Endpoint + "/" + name + "@" + c.cfg.ContractVersion
}

type remoteTool struct {
	client     *Client
	spec       agent.ToolSpec
	readOnly   bool
	replaySafe bool
	version    string
}

func (t remoteTool) Spec() agent.ToolSpec          { return t.spec.Clone() }
func (t remoteTool) IsReadOnly() bool              { return t.readOnly }
func (t remoteTool) ReplaySafe() bool              { return t.replaySafe }
func (t remoteTool) DurableToolVersion() string    { return t.version }
func (t remoteTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	return t.client.CallTool(ctx, t.spec.Name, args)
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int64          `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  any             `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *rpcError) Error() string {
	return fmt.Sprintf("mcpclient: RPC error %d: %s", e.Code, e.Message)
}

type httpStatusError struct {
	code int
	body string
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("mcpclient: HTTP %d: %s", e.code, e.body)
}

func (c *Client) notify(ctx context.Context, method string, params any) error {
	body, err := json.Marshal(rpcEnvelope{JSONRPC: "2.0", Method: method, Params: params})
	if err != nil {
		return err
	}
	resp, token, err := c.post(ctx, body, false)
	if err != nil {
		return redactSecrets(err, token, c.cfg.BearerToken)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return redactSecrets(&httpStatusError{code: resp.StatusCode, body: strings.TrimSpace(string(msg))}, token, c.cfg.BearerToken)
	}
	return nil
}

func (c *Client) rpc(ctx context.Context, method string, params any, withIdempotency bool) (json.RawMessage, http.Header, error) {
	id := c.nextID.Add(1)
	body, err := json.Marshal(rpcEnvelope{JSONRPC: "2.0", ID: &id, Method: method, Params: params})
	if err != nil {
		return nil, nil, err
	}
	resp, token, err := c.post(ctx, body, withIdempotency)
	if err != nil {
		return nil, nil, redactSecrets(err, token, c.cfg.BearerToken)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, nil, redactSecrets(&httpStatusError{code: resp.StatusCode, body: strings.TrimSpace(string(msg))}, token, c.cfg.BearerToken)
	}
	var env rpcEnvelope
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.HasPrefix(ct, "text/event-stream") {
		env, err = readSSEResponse(resp.Body, id, c.cfg.MaxResponseBytes)
	} else {
		env, err = readJSONResponse(resp.Body, c.cfg.MaxResponseBytes)
	}
	if err != nil {
		return nil, nil, redactSecrets(err, token, c.cfg.BearerToken)
	}
	if env.Error != nil {
		return nil, nil, redactSecrets(env.Error, token, c.cfg.BearerToken)
	}
	return env.Result, resp.Header, nil
}

func (c *Client) post(ctx context.Context, body []byte, withIdempotency bool) (*http.Response, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("X-Client", "gopi")
	c.mu.RLock()
	proto, sid := c.protocol, c.sessionID
	c.mu.RUnlock()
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
	token, err := c.resolveBearerToken(ctx, id)
	if err != nil {
		return nil, "", err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.http.Do(req)
	return resp, token, err
}

func (c *Client) resolveBearerToken(ctx context.Context, id agent.RequestIdentity) (string, error) {
	if fn := agent.CredentialFuncFromContext(ctx); fn != nil {
		token, err := fn(ctx, agent.CredentialRequest{TargetURL: c.cfg.Endpoint, Identity: id})
		if err != nil {
			return "", fmt.Errorf("mcpclient: resolve delegated credential: %w", err)
		}
		if token != "" {
			return token, nil
		}
	}
	return c.cfg.BearerToken, nil
}

func readJSONResponse(r io.Reader, limit int64) (rpcEnvelope, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return rpcEnvelope{}, err
	}
	if int64(len(data)) > limit {
		return rpcEnvelope{}, errors.New("mcpclient: response exceeded size limit")
	}
	var env rpcEnvelope
	if err := json.Unmarshal(data, &env); err != nil {
		return rpcEnvelope{}, fmt.Errorf("mcpclient: decode response: %w", err)
	}
	return env, nil
}

func readSSEResponse(r io.Reader, targetID int64, limit int64) (rpcEnvelope, error) {
	lr := &io.LimitedReader{R: r, N: limit + 1}
	scanner := bufio.NewScanner(lr)
	scanner.Buffer(make([]byte, 0, 16*1024), int(min(limit, 1<<20)))
	var dataLines []string
	flush := func() (rpcEnvelope, bool, error) {
		if len(dataLines) == 0 {
			return rpcEnvelope{}, false, nil
		}
		payload := strings.Join(dataLines, "\n")
		dataLines = nil
		var env rpcEnvelope
		if err := json.Unmarshal([]byte(payload), &env); err != nil {
			return rpcEnvelope{}, false, nil
		}
		if env.ID != nil && *env.ID == targetID {
			return env, true, nil
		}
		return rpcEnvelope{}, false, nil
	}
	for scanner.Scan() {
		if lr.N <= 0 {
			return rpcEnvelope{}, errors.New("mcpclient: SSE response exceeded size limit")
		}
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			if env, ok, err := flush(); err != nil || ok {
				return env, err
			}
			continue
		}
		if after, ok := strings.CutPrefix(line, "data:"); ok {
			dataLines = append(dataLines, strings.TrimSpace(after))
		}
	}
	if err := scanner.Err(); err != nil {
		return rpcEnvelope{}, err
	}
	if lr.N <= 0 {
		return rpcEnvelope{}, errors.New("mcpclient: SSE response exceeded size limit")
	}
	if env, ok, err := flush(); err != nil || ok {
		return env, err
	}
	return rpcEnvelope{}, errors.New("mcpclient: SSE stream ended without matching response")
}

type redactedError struct {
	msg   string
	cause error
}

func (e redactedError) Error() string { return e.msg }
func (e redactedError) Unwrap() error { return e.cause }

func redactSecrets(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	changed := false
	for _, s := range secrets {
		if s != "" && strings.Contains(msg, s) {
			msg = strings.ReplaceAll(msg, s, "[redacted]")
			changed = true
		}
	}
	if !changed {
		return err
	}
	return redactedError{msg: msg, cause: err}
}
