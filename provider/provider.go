// Package provider implements the HTTP streaming APIs used by agent.Provider.
package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/tsukisic/gopi/agent"
)

// API selects the wire protocol.
type API string

const (
	OpenAIResponses       API = "openai-responses"
	OpenAIChatCompletions API = "openai-completions"
)

// Config configures a streaming client for one API.
type Config struct {
	API API
	// BaseURL is the API root (including any version prefix), or the full
	// endpoint URL. The zero value selects the public API.
	BaseURL string
	// APIKey supplies bearer auth. Leave it empty for a local service without auth.
	APIKey string
	// HTTPClient defaults to http.DefaultClient.
	HTTPClient *http.Client
	// MaxTokens limits output.
	MaxTokens int
	// DeepSeekThinking enables DeepSeek's thinking mode on Chat Completions.
	// It also selects api.deepseek.com when BaseURL is empty.
	DeepSeekThinking bool
	// Thinking controls the request-level effort. The zero value leaves it
	// to the endpoint, while ThinkingOff explicitly disables thinking.
	Thinking ThinkingLevel
	// ReasoningEffort overrides the protocol's effort value for Thinking.
	ReasoningEffort string
}

// Client implements agent.Provider and can be used by concurrent streams.
type Client struct {
	config   Config
	endpoint string
	http     *http.Client
}

var _ agent.Provider = (*Client)(nil)

// New constructs a streaming client. Credentials come from Config.APIKey.
func New(config Config) (*Client, error) {
	baseURL := config.BaseURL
	var defaultURL, path string
	switch config.API {
	case OpenAIResponses:
		defaultURL, path = "https://api.openai.com/v1", "/responses"
	case OpenAIChatCompletions:
		defaultURL, path = "https://api.openai.com/v1", "/chat/completions"
		if config.DeepSeekThinking {
			defaultURL = "https://api.deepseek.com"
		}
	default:
		return nil, fmt.Errorf("provider: unknown API %q", config.API)
	}
	if config.MaxTokens < 0 {
		return nil, errors.New("provider: MaxTokens must be nonnegative")
	}
	if config.DeepSeekThinking && config.API != OpenAIChatCompletions {
		return nil, errors.New("provider: DeepSeekThinking requires Chat Completions")
	}
	if config.Thinking != ThinkingDefault {
		level, err := ParseThinkingLevel(string(config.Thinking))
		if err != nil {
			return nil, err
		}
		config.Thinking = level
	}
	if baseURL == "" {
		baseURL = defaultURL
	}
	endpoint, err := url.Parse(baseURL)
	if err != nil || endpoint.Hostname() == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https") {
		return nil, errors.New("provider: BaseURL must be an HTTP or HTTPS URL")
	}
	if endpoint.User != nil || endpoint.Fragment != "" {
		return nil, errors.New("provider: BaseURL must omit user info and fragments")
	}
	endpoint.Path = strings.TrimRight(endpoint.Path, "/")
	if !strings.HasSuffix(endpoint.Path, path) {
		endpoint.Path += path
	}
	endpoint.RawPath = ""
	client := config.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	noRedirect := *client
	if noRedirect.CheckRedirect == nil {
		noRedirect.CheckRedirect = func(*http.Request, []*http.Request) error {
			return errors.New("provider: HTTP redirects are disabled")
		}
	}
	return &Client{config: config, endpoint: endpoint.String(), http: &noRedirect}, nil
}

// APIError reports an HTTP or in-stream error from the model service.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
	RetryAfter time.Duration
}

func (e *APIError) Error() string {
	prefix := "provider API"
	if e.StatusCode != 0 {
		prefix += fmt.Sprintf(" HTTP %d", e.StatusCode)
	}
	if e.Code != "" {
		prefix += " " + e.Code
	}
	return prefix + ": " + e.Message
}

type wireError struct {
	Code    json.RawMessage `json:"code"`
	Type    string          `json:"type"`
	Message string          `json:"message"`
}

func (e wireError) apiError(status int, fallback string) *APIError {
	code := e.Type
	if len(e.Code) != 0 && string(e.Code) != "null" {
		if err := json.Unmarshal(e.Code, &code); err != nil {
			code = string(e.Code)
		}
	}
	if e.Message != "" {
		fallback = e.Message
	}
	return &APIError{StatusCode: status, Code: code, Message: fallback}
}

func httpError(response *http.Response) error {
	data, _ := io.ReadAll(io.LimitReader(response.Body, 8192))
	var envelope struct {
		Error wireError `json:"error"`
	}
	_ = json.Unmarshal(data, &envelope)
	message := strings.TrimSpace(string(data))
	if message == "" {
		message = response.Status
	}
	apiErr := envelope.Error.apiError(response.StatusCode, message)
	if retry := response.Header.Get("Retry-After"); retry != "" {
		if seconds, err := strconv.ParseUint(retry, 10, 31); err == nil {
			apiErr.RetryAfter = time.Duration(seconds) * time.Second
		} else if at, err := http.ParseTime(retry); err == nil {
			apiErr.RetryAfter = max(0, time.Until(at))
		}
	}
	return apiErr
}

// Stream sends one request. The callback receives text and thinking deltas
// and complete tool calls. A length stop can include partial tool arguments
// in Reply for validation by the conversation engine.
// StopReason is stop, tool_use, length, content_filter, or a native reason
// for other successful stops.
func (c *Client) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	if err := ctx.Err(); err != nil {
		return agent.Reply{}, err
	}
	if req.Model == "" {
		return agent.Reply{}, errors.New("provider: model is required")
	}
	var payload any
	var read func(io.Reader, emitter) (agent.Reply, error)
	switch c.config.API {
	case OpenAIResponses:
		payload, read = responsesRequest(c.config, req), readResponses
	case OpenAIChatCompletions:
		payload, read = chatRequest(c.config, req), readChat
	default:
		return agent.Reply{}, errors.New("provider: initialize Client with New")
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return agent.Reply{}, fmt.Errorf("provider: encode request: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return agent.Reply{}, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "text/event-stream")
	request.Header.Set("X-Client", "gopi")
	id := agent.IdentityFromContext(ctx)
	if id.TraceID != "" {
		request.Header.Set("X-Trace-Id", id.TraceID)
	}
	if id.AgentID != "" {
		request.Header.Set("X-Agent-Id", id.AgentID)
	}
	if id.ParentAgentID != "" {
		request.Header.Set("X-Parent-Agent-Id", id.ParentAgentID)
	}
	if id.ToolCallID != "" {
		request.Header.Set("X-Tool-Call-Id", id.ToolCallID)
	}
	token, err := c.resolveBearerToken(ctx, id)
	if err != nil {
		return agent.Reply{}, redactSecrets(err, c.config.APIKey)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}

	response, err := c.http.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return agent.Reply{}, ctx.Err()
		}
		return agent.Reply{}, redactSecrets(err, token, c.config.APIKey)
	}
	defer response.Body.Close()

	if response.StatusCode < 200 || response.StatusCode >= 300 {
		err := httpError(response)
		if ctx.Err() != nil {
			return agent.Reply{}, ctx.Err()
		}
		return agent.Reply{}, redactSecrets(err, token, c.config.APIKey)
	}
	reply, err := read(response.Body, emitter{ctx: ctx, callback: emit})
	if ctx.Err() != nil {
		return agent.Reply{}, ctx.Err()
	}
	if err != nil {
		return agent.Reply{}, redactSecrets(err, token, c.config.APIKey)
	}
	return reply, nil
}

func (c *Client) resolveBearerToken(ctx context.Context, id agent.RequestIdentity) (string, error) {
	if fn := agent.CredentialFuncFromContext(ctx); fn != nil {
		token, err := fn(ctx, agent.CredentialRequest{TargetURL: c.endpoint, Identity: id})
		if err != nil {
			return "", fmt.Errorf("provider: resolve delegated credential: %w", err)
		}
		if token != "" {
			return token, nil
		}
	}
	return c.config.APIKey, nil
}

type redactedError struct {
	message string
	cause   error
}

func (e redactedError) Error() string { return e.message }
func (e redactedError) Unwrap() error { return e.cause }

func redactSecrets(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	var apiErr *APIError
	isAPI := errors.As(err, &apiErr)
	var safeAPI APIError
	if isAPI {
		safeAPI = *apiErr
	}
	msg := err.Error()
	changed := false
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		if isAPI && (strings.Contains(safeAPI.Code, secret) || strings.Contains(safeAPI.Message, secret)) {
			safeAPI.Code = strings.ReplaceAll(safeAPI.Code, secret, "[redacted]")
			safeAPI.Message = strings.ReplaceAll(safeAPI.Message, secret, "[redacted]")
			changed = true
		}
		if strings.Contains(msg, secret) {
			msg = strings.ReplaceAll(msg, secret, "[redacted]")
			changed = true
		}
	}
	if !changed {
		return err
	}
	if isAPI {
		return &safeAPI
	}
	return redactedError{message: msg, cause: err}
}

func toolSchema(tool agent.ToolSpec) json.RawMessage {
	if len(tool.Parameters) == 0 {
		return json.RawMessage(`{"type":"object","properties":{}}`)
	}
	return tool.Parameters
}

func arguments(block agent.Block) string {
	if len(block.Arguments) == 0 {
		return "{}"
	}
	return string(block.Arguments)
}

func imageURL(block agent.Block) string {
	return "data:" + block.MIMEType + ";base64," + block.Data
}

func joinText(content []agent.Block, separator string) string {
	var parts []string
	for _, block := range content {
		if block.Type == "text" {
			parts = append(parts, block.Text)
		}
	}
	return strings.Join(parts, separator)
}

func toolResultText(message agent.Message) string {
	text := joinText(message.Content, "\n")
	if message.IsError {
		return "Error: " + text
	}
	return text
}

func completedTool(block agent.Block, args string) (agent.Block, error) {
	if block.ID == "" || block.Name == "" {
		return agent.Block{}, errors.New("provider: streamed tool call is missing its ID or name")
	}
	if args == "" {
		args = "{}"
	}
	if !json.Valid([]byte(args)) {
		return agent.Block{}, fmt.Errorf("provider: invalid JSON arguments for tool %q (%s)", block.Name, block.ID)
	}
	block.Arguments = json.RawMessage(args)
	return block, nil
}

func appendTruncatedTool(content []agent.Block, block agent.Block, args string) []agent.Block {
	if block.ID == "" || block.Name == "" {
		return content
	}
	block.Arguments = json.RawMessage(args)
	return append(content, block)
}

func openAIUsage(input, output, read, write int64) agent.Usage {
	return agent.Usage{Input: max(0, input-read-write), Output: output, CacheRead: read, CacheWrite: write}
}

type cacheDetails struct {
	Read  *int64 `json:"cached_tokens"`
	Write int64  `json:"cache_write_tokens"`
}

func (details cacheDetails) readOr(fallback int64) int64 {
	if details.Read != nil {
		return *details.Read
	}
	return fallback
}
