// Package mcpclient implements a Streamable HTTP and Stdio MCP client adapted to agent.Tool.
package mcpclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tsukisic/dura/agent"
)

const (
	defaultProtocolVersion  = "2025-03-26"
	defaultMaxResponseBytes = 4 << 20
	defaultTimeout          = 30 * time.Second
)

var defaultAllowedProtocolVersions = []string{
	"2024-11-05",
	"2025-03-26",
	"2025-06-18",
	"2025-11-25",
}

// Config configures a Streamable HTTP or Stdio MCP client.
type Config struct {
	// ServerName identifies a named MCP server (e.g. from mcpServers config).
	// When empty, legacy single-endpoint behavior is preserved (unprefixed tool
	// names and endpoint-based toolVersion for checkpoint compatibility).
	ServerName string
	// Transport selects "http" or "stdio". Empty auto-infers from Command/Endpoint.
	Transport string

	// HTTP transport settings.
	Endpoint    string
	Headers     map[string]string
	BearerToken string
	HTTPClient  *http.Client

	// Stdio transport settings.
	Command string
	Args    []string
	Env     map[string]string
	CWD     string

	// ToolPrefix overrides the public tool name prefix. When empty and ServerName
	// is set, defaults to "<ServerName>__". When both are empty, no prefix is added.
	ToolPrefix string
	// Trusted marks a server whose explicitly allowlisted or readOnlyHint tools may
	// opt into ReplaySafe and read-only execution mode. Untrusted servers keep all
	// tools External/ReplayUnsafe.
	Trusted bool
	// ContractVersion identifies the expected tool contract version on the server.
	ContractVersion string
	// ReadOnlyAllowlist maps remote tool name -> required contract version (empty matches any).
	ReadOnlyAllowlist map[string]string
	ProtocolVersion   string
	// AllowedProtocolVersions optionally restricts acceptable server-negotiated protocol versions.
	// Defaults to accepting standard MCP versions (2024-11-05, 2025-03-26, 2025-06-18, 2025-11-25).
	AllowedProtocolVersions []string
	MaxResponseBytes        int64
	// Required causes Manager initialization to fail if this server fails to start or collides.
	Required bool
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

// IsReadOnlyTool reports whether t declares itself a trusted read-only MCP tool.
func IsReadOnlyTool(t agent.Tool) bool {
	if t == nil {
		return false
	}
	ro, ok := t.(ReadOnlyTool)
	return ok && ro.IsReadOnly()
}

// FilterReadOnlyTools returns the subset of tools implementing ReadOnlyTool
// with IsReadOnly() == true, preserving original tool instances and order.
func FilterReadOnlyTools(tools []agent.Tool) []agent.Tool {
	var out []agent.Tool
	for _, t := range tools {
		if IsReadOnlyTool(t) {
			out = append(out, t)
		}
	}
	return out
}

// RemoteToolInfo exposes the underlying MCP server and wire tool name.
type RemoteToolInfo interface {
	RemoteName() string
	ServerName() string
}

// Client speaks the standard MCP lifecycle over Streamable HTTP or Stdio:
// initialize -> notifications/initialized -> tools/list -> tools/call -> close.
type Client struct {
	cfg           Config
	transportType string
	tr            transport
	nextID        atomic.Int64

	mu             sync.RWMutex
	sessionID      string
	sessionEpoch   uint64
	protocol       string
	serverInfo     string
	instructions   string
	responseMode   string
	discovered     map[string]ToolDefinition
	reconnecting   bool
	reconnectDone  chan struct{}
	needsReconnect bool

	contractMu    sync.Mutex
	verifiedEpoch uint64
	verifiedDefs  map[string]ToolDefinition
}

// New validates cfg and creates a Client for Streamable HTTP or Stdio transport.
func New(cfg Config) (*Client, error) {
	transportType, err := resolveTransportType(cfg)
	if err != nil {
		return nil, err
	}
	cfg.ServerName = strings.TrimSpace(cfg.ServerName)
	cfg.Transport = transportType
	if cfg.ProtocolVersion == "" {
		cfg.ProtocolVersion = defaultProtocolVersion
	}
	if cfg.MaxResponseBytes <= 0 {
		cfg.MaxResponseBytes = defaultMaxResponseBytes
	}
	if cfg.ReadOnlyAllowlist != nil {
		cfg.ReadOnlyAllowlist = maps.Clone(cfg.ReadOnlyAllowlist)
	}
	if cfg.Headers != nil {
		cfg.Headers = maps.Clone(cfg.Headers)
	}
	if cfg.Env != nil {
		cfg.Env = maps.Clone(cfg.Env)
	}
	if cfg.Args != nil {
		cfg.Args = slices.Clone(cfg.Args)
	}
	if cfg.AllowedProtocolVersions != nil {
		cfg.AllowedProtocolVersions = slices.Clone(cfg.AllowedProtocolVersions)
	}

	c := &Client{
		cfg:           cfg,
		transportType: transportType,
		protocol:      cfg.ProtocolVersion,
	}

	switch transportType {
	case "http":
		u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return nil, errors.New("mcpclient: Endpoint must be an HTTP or HTTPS URL")
		}
		if u.User != nil || u.Fragment != "" {
			return nil, errors.New("mcpclient: Endpoint must omit user info and fragments")
		}
		cfg.Endpoint = u.String()
		c.cfg = cfg
		c.tr = newHTTPTransport(cfg, httpSessionHooks{
			state: c.sessionState,
			takeSession: func() (string, string) {
				c.mu.Lock()
				defer c.mu.Unlock()
				proto, sid := c.protocol, c.sessionID
				c.sessionID = ""
				return proto, sid
			},
			setResponseMode: c.setResponseMode,
		})
	case "stdio":
		cfg.Command = strings.TrimSpace(cfg.Command)
		if cfg.Command == "" {
			return nil, errors.New("mcpclient: Command is required for stdio transport")
		}
		c.cfg = cfg
		c.tr = newStdioTransport(cfg, c.setResponseMode)
	default:
		return nil, fmt.Errorf("mcpclient: unsupported transport %q", transportType)
	}
	return c, nil
}

func resolveTransportType(cfg Config) (string, error) {
	raw := strings.ToLower(strings.TrimSpace(cfg.Transport))
	switch raw {
	case "":
		hasCmd := strings.TrimSpace(cfg.Command) != ""
		hasEP := strings.TrimSpace(cfg.Endpoint) != ""
		if hasCmd && hasEP {
			return "", errors.New("mcpclient: configure either Endpoint or Command, or set Transport explicitly")
		}
		if hasCmd {
			return "stdio", nil
		}
		return "http", nil
	case "http", "streamable-http", "streamable_http":
		return "http", nil
	case "stdio":
		return "stdio", nil
	default:
		return "", fmt.Errorf("mcpclient: unsupported transport %q", cfg.Transport)
	}
}

func (c *Client) sessionState() (protocol, sessionID string, epoch uint64) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.protocol, c.sessionID, c.sessionEpoch
}

func (c *Client) setResponseMode(mode string) {
	c.mu.Lock()
	c.responseMode = mode
	c.mu.Unlock()
}

// Trusted reports whether this client is configured as a trusted MCP server.
func (c *Client) Trusted() bool {
	if c == nil {
		return false
	}
	return c.cfg.Trusted
}

// Instructions returns the server-supplied instructions captured during Initialize.
func (c *Client) Instructions() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.instructions
}

// ProtocolVersion returns the negotiated MCP protocol version.
func (c *Client) ProtocolVersion() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.protocol
}

// ServerInfo returns the server's name@version reported during Initialize.
func (c *Client) ServerInfo() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.serverInfo
}

// SessionID returns the current Mcp-Session-Id (empty for stateless/stdio servers).
func (c *Client) SessionID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.sessionID
}

// TransportType returns "http" or "stdio".
func (c *Client) TransportType() string {
	return c.transportType
}

// LastResponseMode returns the last observed transport response mode ("sse", "json", or "stdio").
func (c *Client) LastResponseMode() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.responseMode
}

// ServerName returns the configured ServerName (empty in legacy single-URL mode).
func (c *Client) ServerName() string {
	return c.cfg.ServerName
}

// Close terminates the MCP session (HTTP DELETE when holding a session ID) or
// shuts down and reaps the stdio subprocess. Close is safe to call repeatedly.
func (c *Client) Close(ctx context.Context) error {
	if c == nil || c.tr == nil {
		return nil
	}
	return c.tr.close(ctx)
}

type handshakeResult struct {
	protocol     string
	sessionID    string
	serverInfo   string
	instructions string
}

func (c *Client) doHandshake(ctx context.Context) (handshakeResult, error) {
	params := map[string]any{
		"protocolVersion": c.cfg.ProtocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]string{"name": "dura", "version": "1"},
	}
	initCtx := withHandshakeSession(ctx, c.cfg.ProtocolVersion, "")
	raw, headers, err := c.rpc(initCtx, "initialize", params, false)
	if err != nil {
		return handshakeResult{}, err
	}
	var resp struct {
		ProtocolVersion string `json:"protocolVersion"`
		Instructions    string `json:"instructions,omitempty"`
		ServerInfo      struct {
			Name    string `json:"name"`
			Version string `json:"version"`
		} `json:"serverInfo"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return handshakeResult{}, fmt.Errorf("mcpclient: decode initialize result: %w", err)
	}
	if resp.ProtocolVersion != "" && !c.isProtocolAllowed(resp.ProtocolVersion) {
		return handshakeResult{}, fmt.Errorf("mcpclient: unsupported negotiated protocol version %q", resp.ProtocolVersion)
	}
	res := handshakeResult{
		protocol:     c.cfg.ProtocolVersion,
		instructions: strings.TrimSpace(resp.Instructions),
	}
	if resp.ProtocolVersion != "" {
		res.protocol = resp.ProtocolVersion
	}
	if headers != nil {
		res.sessionID = strings.TrimSpace(headers.Get("Mcp-Session-Id"))
	}
	if resp.ServerInfo.Name != "" {
		res.serverInfo = resp.ServerInfo.Name + "@" + resp.ServerInfo.Version
	}
	// Send notifications/initialized using the local temporary session ID before
	// atomically publishing the new session to concurrent callers.
	notifyCtx := withHandshakeSession(ctx, res.protocol, res.sessionID)
	if err := c.notify(notifyCtx, "notifications/initialized", nil); err != nil {
		return handshakeResult{}, err
	}
	return res, nil
}

func (c *Client) publishHandshakeLocked(res handshakeResult) {
	c.protocol = res.protocol
	c.sessionID = res.sessionID
	c.sessionEpoch++
	c.needsReconnect = false
	if res.serverInfo != "" {
		c.serverInfo = res.serverInfo
	}
	c.instructions = res.instructions
}

// Initialize performs protocol handshake and sends notifications/initialized.
func (c *Client) Initialize(ctx context.Context) error {
	res, err := c.doHandshake(ctx)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.publishHandshakeLocked(res)
	c.mu.Unlock()
	return nil
}

func (c *Client) isProtocolAllowed(version string) bool {
	if len(c.cfg.AllowedProtocolVersions) > 0 {
		return slices.Contains(c.cfg.AllowedProtocolVersions, version)
	}
	if version == c.cfg.ProtocolVersion {
		return true
	}
	return slices.Contains(defaultAllowedProtocolVersions, version)
}

func (c *Client) awaitReconnect(ctx context.Context, ch <-chan struct{}) error {
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) waitReadyForRequest(ctx context.Context) error {
	for {
		c.mu.Lock()
		if c.reconnecting {
			ch := c.reconnectDone
			c.mu.Unlock()
			if err := c.awaitReconnect(ctx, ch); err != nil {
				return err
			}
			continue
		}
		needs, staleSID, staleEpoch := c.needsReconnect, c.sessionID, c.sessionEpoch
		c.mu.Unlock()
		if !needs {
			return nil
		}
		if err := c.reconnect(ctx, staleSID, staleEpoch); err != nil {
			return err
		}
	}
}

func (c *Client) reconnect(ctx context.Context, staleSessionID string, staleEpoch uint64) error {
	for {
		c.mu.Lock()
		if !c.needsReconnect && (c.sessionEpoch != staleEpoch || (c.sessionID != "" && c.sessionID != staleSessionID)) {
			c.mu.Unlock()
			return nil
		}
		if c.reconnecting {
			ch := c.reconnectDone
			c.mu.Unlock()
			if err := c.awaitReconnect(ctx, ch); err != nil {
				return err
			}
			continue
		}
		c.reconnecting = true
		c.needsReconnect = true
		done := make(chan struct{})
		c.reconnectDone = done
		c.mu.Unlock()

		res, err := c.doHandshake(ctx)

		c.mu.Lock()
		if err == nil {
			c.publishHandshakeLocked(res)
		}
		c.reconnecting = false
		close(done)
		c.mu.Unlock()
		return err
	}
}

func isStaleSession404(err error) (string, uint64, bool) {
	var statusErr *httpStatusError
	if !errors.As(err, &statusErr) {
		return "", 0, false
	}
	if statusErr.code != http.StatusNotFound || statusErr.sessionID == "" {
		return "", 0, false
	}
	return statusErr.sessionID, statusErr.sessionEpoch, true
}

// ListTools fetches all tools across paginated tools/list responses.
// If an HTTP session expires (404 with a stale Mcp-Session-Id), it reconnects once and retries.
func (c *Client) ListTools(ctx context.Context) ([]ToolDefinition, error) {
	defs, err := c.listToolsOnce(ctx)
	if err != nil {
		if staleSID, staleEpoch, ok := isStaleSession404(err); ok {
			if reconnErr := c.reconnect(ctx, staleSID, staleEpoch); reconnErr != nil {
				return nil, reconnErr
			}
			defs, err = c.listToolsOnce(ctx)
		}
	}
	if err != nil {
		return nil, err
	}
	c.cacheDiscovered(defs)
	return defs, nil
}

func (c *Client) listToolsOnce(ctx context.Context) ([]ToolDefinition, error) {
	if err := c.waitReadyForRequest(ctx); err != nil {
		return nil, err
	}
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

func (c *Client) cacheDiscovered(defs []ToolDefinition) {
	m := make(map[string]ToolDefinition, len(defs))
	for _, d := range defs {
		m[d.Name] = d
	}
	c.mu.Lock()
	c.discovered = m
	c.mu.Unlock()
}

func (c *Client) snapshotToolContract(remoteName string) (replaySafe bool, prevDef ToolDefinition, hadPrev bool, epoch uint64) {
	c.mu.RLock()
	epoch = c.sessionEpoch
	prevDef, hadPrev = c.discovered[remoteName]
	c.mu.RUnlock()
	if !c.cfg.Trusted {
		return false, prevDef, hadPrev, epoch
	}
	if hadPrev {
		return c.isReadOnly(prevDef), prevDef, true, epoch
	}
	return c.isReplaySafe(remoteName), ToolDefinition{}, false, epoch
}

func (c *Client) verifyToolContractAfterReconnect(ctx context.Context, remoteName string, prevDef ToolDefinition, hadPrev bool) error {
	c.contractMu.Lock()
	defer c.contractMu.Unlock()

	_, _, epoch := c.sessionState()
	if c.verifiedEpoch != epoch || c.verifiedDefs == nil {
		defs, err := c.listToolsOnce(ctx)
		if err != nil {
			return fmt.Errorf("mcpclient: verify tool contract after reconnect: %w", err)
		}
		c.cacheDiscovered(defs)
		byName := make(map[string]ToolDefinition, len(defs))
		for _, d := range defs {
			byName[d.Name] = d
		}
		c.verifiedDefs = byName
		c.verifiedEpoch = epoch
	}

	newDef, ok := c.verifiedDefs[remoteName]
	if !ok {
		return fmt.Errorf("mcpclient: tool %q missing after session reconnect", remoteName)
	}
	if !c.isReadOnly(newDef) {
		return fmt.Errorf("mcpclient: tool %q is no longer trusted read-only after session reconnect", remoteName)
	}
	if hadPrev && !equalSchema(prevDef.InputSchema, newDef.InputSchema) {
		return fmt.Errorf("mcpclient: tool %q input schema changed after session reconnect", remoteName)
	}
	return nil
}

func equalSchema(a, b json.RawMessage) bool {
	ca := compactSchema(a)
	cb := compactSchema(b)
	return bytes.Equal(ca, cb)
}

func compactSchema(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return []byte(`{"type":"object","properties":{}}`)
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, trimmed); err != nil {
		return trimmed
	}
	return buf.Bytes()
}

// CallTool invokes a remote tool and maps its content blocks to agent.Block.
// On HTTP 404 session expiry, it coalesces reconnects and only retries once when the
// endpoint is trusted, the pre-send tool contract was ReplaySafe/read-only, and the
// post-reconnect contract still matches.
func (c *Client) CallTool(ctx context.Context, name string, args json.RawMessage) ([]agent.Block, error) {
	if err := c.waitReadyForRequest(ctx); err != nil {
		return nil, err
	}
	// Snapshot retry eligibility and contract BEFORE sending the first request so
	// concurrent reconnects cannot retroactively promote a non-idempotent call.
	origReplaySafe, origDef, hadOrigDef, origEpoch := c.snapshotToolContract(name)

	blocks, err := c.callToolOnce(ctx, name, args)
	if err == nil {
		return blocks, nil
	}
	staleSID, staleEpoch, is404 := isStaleSession404(err)
	if !is404 {
		return nil, err
	}

	reconnErr := c.reconnect(ctx, staleSID, staleEpoch)
	if !origReplaySafe {
		return nil, fmt.Errorf("mcpclient: session expired during non-idempotent tool %q (not retried): %w", name, err)
	}
	if staleEpoch != origEpoch {
		return nil, fmt.Errorf("mcpclient: session epoch changed before tool %q send (not retried): %w", name, err)
	}
	if reconnErr != nil {
		return nil, reconnErr
	}
	if verifyErr := c.verifyToolContractAfterReconnect(ctx, name, origDef, hadOrigDef); verifyErr != nil {
		return nil, verifyErr
	}
	return c.callToolOnce(ctx, name, args)
}

func (c *Client) callToolOnce(ctx context.Context, name string, args json.RawMessage) ([]agent.Block, error) {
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

// Tools lists remote tools and adapts them to agent.Tool.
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
		pubName := c.publicToolName(def.Name)
		readOnly := c.isReadOnly(def)
		tools = append(tools, remoteTool{
			client:     c,
			publicName: pubName,
			remoteName: def.Name,
			spec: agent.ToolSpec{
				Name:        pubName,
				Description: def.Description,
				Parameters:  schema,
			},
			readOnly:   readOnly,
			replaySafe: readOnly,
			version:    c.toolVersion(def.Name),
		})
	}
	slices.SortStableFunc(tools, func(a, b agent.Tool) int {
		return strings.Compare(a.Spec().Name, b.Spec().Name)
	})
	return tools, nil
}

// IsLoopbackEndpoint reports whether rawURL is an HTTP(S) URL targeting a
// loopback host ("localhost" or a loopback IP literal such as 127.0.0.1,
// 127.x.x.x, ::1, or IPv4-mapped loopback).
func IsLoopbackEndpoint(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return false
	}
	host := u.Hostname()
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") || strings.EqualFold(host, "localhost.") {
		return true
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return addr.Unmap().IsLoopback()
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
		return nil, nil, nil //nolint:nilerr // ProbeSameOrigin treats non-derivable base URLs as absent MCP
	}
	cfg.Endpoint = endpoint
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 3 * time.Second}
	}
	c, err := New(cfg)
	if err != nil {
		return nil, nil, nil //nolint:nilerr // ProbeSameOrigin treats invalid derived endpoint config as absent MCP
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
		_ = c.Close(ctx)
		return nil, nil, err
	}
	return c, tools, nil
}

func (c *Client) publicToolName(remoteName string) string {
	if c.cfg.ToolPrefix != "" {
		return c.cfg.ToolPrefix + remoteName
	}
	if c.cfg.ServerName != "" {
		return c.cfg.ServerName + "__" + remoteName
	}
	return remoteName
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

func (c *Client) isReplaySafe(remoteName string) bool {
	if !c.cfg.Trusted || c.cfg.ReadOnlyAllowlist == nil {
		return false
	}
	requiredVer, ok := c.cfg.ReadOnlyAllowlist[remoteName]
	if !ok {
		pubName := c.publicToolName(remoteName)
		if pubName != remoteName {
			requiredVer, ok = c.cfg.ReadOnlyAllowlist[pubName]
		}
	}
	if !ok {
		return false
	}
	return requiredVer == "" || requiredVer == c.cfg.ContractVersion
}

func (c *Client) toolVersion(remoteName string) string {
	if c.cfg.ServerName != "" {
		return "mcp/1/" + c.cfg.ServerName + "/" + remoteName + "@" + c.cfg.ContractVersion
	}
	return "mcp/1/" + c.cfg.Endpoint + "/" + remoteName + "@" + c.cfg.ContractVersion
}

type remoteTool struct {
	client     *Client
	publicName string
	remoteName string
	spec       agent.ToolSpec
	readOnly   bool
	replaySafe bool
	version    string
}

func (t remoteTool) Spec() agent.ToolSpec       { return t.spec.Clone() }
func (t remoteTool) IsReadOnly() bool           { return t.readOnly }
func (t remoteTool) ReplaySafe() bool           { return t.replaySafe }
func (t remoteTool) DurableToolVersion() string { return t.version }
func (t remoteTool) RemoteName() string         { return t.remoteName }
func (t remoteTool) ServerName() string         { return t.client.cfg.ServerName }
func (t remoteTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	return t.client.CallTool(ctx, t.remoteName, args)
}

func (c *Client) notify(ctx context.Context, method string, params any) error {
	body, err := json.Marshal(rpcEnvelope{JSONRPC: "2.0", Method: method, Params: params})
	if err != nil {
		return err
	}
	return c.tr.notify(ctx, body)
}

func (c *Client) rpc(ctx context.Context, method string, params any, withIdempotency bool) (json.RawMessage, http.Header, error) {
	id := c.nextID.Add(1)
	body, err := json.Marshal(rpcEnvelope{JSONRPC: "2.0", ID: &id, Method: method, Params: params})
	if err != nil {
		return nil, nil, err
	}
	env, headers, err := c.tr.do(ctx, body, withIdempotency)
	if err != nil {
		return nil, nil, err
	}
	return env.Result, headers, nil
}
