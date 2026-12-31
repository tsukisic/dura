package memory

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
)

// This file is Dura's whole model client: an OpenAI-compatible chat client,
// a controlled tool loop, and the System One (Jev) decision client. Dura
// stays a single binary with no SDK; it talks to the local gateway by
// default and to any other OpenAI-compatible endpoint that Preferences names.

const (
	defaultAPIBaseURL = "http://127.0.0.1:3425/v1"
	defaultAgentModel = "group/ds-flash"
	defaultJevModel   = "~typesafe/jev-latest"
	// jevPath hangs off the API base alongside /v1/chat/completions, so a
	// custom base moves both.
	jevPath = "/systemone"

	chatBodyLimit = 64 << 20
	errorBodySize = 8 << 10
)

var (
	errModelOutputTruncated = errors.New("模型输出达到长度上限被截断")
	errStreamPrematureEOF   = errors.New("模型流式回复提前中断（未收到结束标记）")
)

// ChatMessage is one turn of an OpenAI-compatible conversation. ToolCalls is
// set on assistant turns that asked for tools, ToolCallID on the tool turns
// answering them.
type ChatMessage struct {
	Role       string     `json:"role"`
	Content    string     `json:"content,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

type ToolCall struct {
	Index    int          `json:"index,omitempty"`
	ID       string       `json:"id,omitempty"`
	Type     string       `json:"type,omitempty"`
	Function ToolFunction `json:"function"`
}

type ToolFunction struct {
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
}

// Tool is one capability the loop may run. Run receives the raw JSON object
// the model produced, validated by the owning tool, and returns text for the
// model.
type Tool struct {
	Name        string
	Description string
	Parameters  json.RawMessage
	Run         func(ctx context.Context, arguments string) (string, error)
}

type ChatClient struct {
	BaseURL         string
	APIKey          string
	Model           string
	MaxTokens       int
	ReasoningEffort string
	HTTPClient      *http.Client
}

// newChatClient reads its defaults from the preferences' optional override so
// an unset endpoint still reaches the local gateway.
func newChatClient(baseURL, apiKey, model string) *ChatClient {
	baseURL = strings.TrimSpace(baseURL)
	if baseURL == "" {
		baseURL = defaultAPIBaseURL
	}
	model = strings.TrimSpace(model)
	if model == "" {
		model = defaultAgentModel
	}
	return &ChatClient{
		BaseURL:    strings.TrimRight(baseURL, "/"),
		APIKey:     strings.TrimSpace(apiKey),
		Model:      model,
		MaxTokens:  2048,
		HTTPClient: defaultMemoryHTTPClient(),
	}
}

func (c *ChatClient) client() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return defaultMemoryHTTPClient()
}

func (c *ChatClient) endpoint() string {
	base := strings.TrimRight(strings.TrimSpace(c.BaseURL), "/")
	if base == "" {
		base = defaultAPIBaseURL
	}
	if strings.HasSuffix(base, "/chat/completions") {
		return base
	}
	return base + "/chat/completions"
}

type chatTool struct {
	Type     string       `json:"type"`
	Function chatToolFunc `json:"function"`
}

type chatToolFunc struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

type chatPayload struct {
	Model           string        `json:"model"`
	Messages        []ChatMessage `json:"messages"`
	Stream          bool          `json:"stream,omitempty"`
	MaxTokens       int           `json:"max_tokens,omitempty"`
	ReasoningEffort string        `json:"reasoning_effort,omitempty"`
	Tools           []chatTool    `json:"tools,omitempty"`
}

func chatTools(tools []Tool) []chatTool {
	if len(tools) == 0 {
		return nil
	}
	out := make([]chatTool, 0, len(tools))
	for _, tool := range tools {
		out = append(out, chatTool{Type: "function", Function: chatToolFunc{
			Name: tool.Name, Description: tool.Description, Parameters: tool.Parameters,
		}})
	}
	return out
}

// Complete sends a whole conversation and returns one reply, without
// streaming: for the memory compression turn, whose text only feeds the next
// request.
func (c *ChatClient) Complete(ctx context.Context, messages []ChatMessage) (ChatMessage, error) {
	return c.chat(ctx, messages, nil, false, nil)
}

// toolLoopOptions tunes RunToolLoop. OnText receives streamed text deltas and
// OnTool each finished tool call, for live preview and the transcript.
// StopWhen, when non-nil, is checked after every individual tool call and
// short-circuits both any remaining tool calls in the same turn and future
// turns once it returns true. OnStepStart is invoked before each turn with the
// 1-based step index and maxStep. OnNoToolCall lets callers decide whether a
// plain-text turn without tool calls should terminate, fail, or inject a
// follow-up user message to keep steering the loop.
type toolLoopOptions struct {
	MaxStep      int
	OnText       func(string)
	OnTool       func(call ToolCall, output string, err error)
	OnStepStart  func(step, maxStep int)
	StopWhen     func() bool
	OnNoToolCall func(reply ChatMessage, step, maxStep int) (followUp string, stop bool, err error)
}

type toolLoopResult struct {
	Messages []ChatMessage
	// Text is the last text the model produced, which is its answer.
	Text      string
	Steps     int
	Exhausted bool
}

// RunToolLoop streams one turn: ask, run the tools the model asked for one at
// a time, feed their output back, and repeat until the model answers without
// tools, StopWhen fires, or MaxStep steps are used. There is no shell tool and
// no way for a tool to be called out of turn, so a misbehaving model cannot
// widen its reach.
func (c *ChatClient) RunToolLoop(ctx context.Context, messages []ChatMessage, tools []Tool, options toolLoopOptions) (toolLoopResult, error) {
	if options.MaxStep <= 0 {
		options.MaxStep = 10
	}
	result := toolLoopResult{Messages: append([]ChatMessage(nil), messages...)}
	for step := range options.MaxStep {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if options.OnStepStart != nil {
			options.OnStepStart(step+1, options.MaxStep)
		}
		reply, err := c.chat(ctx, result.Messages, tools, true, options.OnText)
		if err != nil {
			return result, err
		}
		result.Steps = step + 1
		result.Messages = append(result.Messages, reply)
		if text := strings.TrimSpace(reply.Content); text != "" {
			result.Text = text
		}
		if len(reply.ToolCalls) == 0 {
			if options.OnNoToolCall == nil {
				return result, nil
			}
			followUp, stop, hookErr := options.OnNoToolCall(reply, step+1, options.MaxStep)
			if hookErr != nil {
				return result, hookErr
			}
			if stop {
				return result, nil
			}
			if strings.TrimSpace(followUp) != "" {
				result.Messages = append(result.Messages, ChatMessage{Role: "user", Content: followUp})
			}
			continue
		}
		for _, call := range reply.ToolCalls {
			output, runErr := runTool(ctx, tools, call)
			if options.OnTool != nil {
				options.OnTool(call, output, runErr)
			}
			if runErr != nil && ctx.Err() != nil {
				return result, runErr
			}
			result.Messages = append(result.Messages, ChatMessage{Role: "tool", ToolCallID: call.ID, Content: output})
			if options.StopWhen != nil && options.StopWhen() {
				return result, nil
			}
		}
	}
	result.Exhausted = true
	return result, nil
}

// runTool answers in the model's own protocol: an unknown or failing tool
// becomes an error answer it can read, rather than a broken turn.
func runTool(ctx context.Context, tools []Tool, call ToolCall) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	name := call.Function.Name
	for _, tool := range tools {
		if tool.Name != name {
			continue
		}
		output, err := tool.Run(ctx, call.Function.Arguments)
		if err != nil {
			return toolErrorText(err), err
		}
		return output, nil
	}
	return toolErrorText(fmt.Errorf("没有名为 %s 的工具", name)), fmt.Errorf("没有名为 %s 的工具", name)
}

func toolErrorText(err error) string {
	data, marshalErr := json.Marshal(map[string]string{"error": err.Error()})
	if marshalErr != nil {
		return `{"error":"工具调用失败"}`
	}
	return string(data)
}

type chatChunk struct {
	Choices []struct {
		Delta struct {
			Content   string `json:"content"`
			ToolCalls []struct {
				Index    int    `json:"index"`
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

func (c *ChatClient) chat(ctx context.Context, messages []ChatMessage, tools []Tool, stream bool, onText func(string)) (ChatMessage, error) {
	payload := chatPayload{
		Model:           c.Model,
		Messages:        messages,
		Stream:          stream,
		MaxTokens:       c.MaxTokens,
		ReasoningEffort: strings.TrimSpace(c.ReasoningEffort),
		Tools:           chatTools(tools),
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return ChatMessage{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint(), bytes.NewReader(data))
	if err != nil {
		return ChatMessage{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	if c.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	resp, err := c.client().Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return ChatMessage{}, errors.New("模型请求超时")
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return ChatMessage{}, ctx.Err()
		}
		return ChatMessage{}, fmt.Errorf("无法连接模型接口（%s）", c.endpoint())
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodySize))
		message := strings.TrimSpace(string(body))
		if message == "" {
			return ChatMessage{}, fmt.Errorf("模型接口返回 HTTP %d", resp.StatusCode)
		}
		return ChatMessage{}, fmt.Errorf("模型接口返回 HTTP %d：%s", resp.StatusCode, message)
	}
	if !stream {
		return decodeChatResponse(resp.Body)
	}
	return readChatStream(ctx, io.LimitReader(resp.Body, chatBodyLimit), onText)
}

func decodeChatResponse(body io.Reader) (ChatMessage, error) {
	var response struct {
		Choices []struct {
			Message struct {
				Content   string     `json:"content"`
				ToolCalls []ToolCall `json:"tool_calls"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(body, chatBodyLimit)).Decode(&response); err != nil {
		return ChatMessage{}, errors.New("无法读取模型回复")
	}
	if response.Error != nil {
		return ChatMessage{}, fmt.Errorf("模型接口返回错误：%s", response.Error.Message)
	}
	if len(response.Choices) == 0 {
		return ChatMessage{}, errors.New("模型返回了空回复")
	}
	choice := response.Choices[0]
	reply := ChatMessage{Role: "assistant", Content: choice.Message.Content, ToolCalls: choice.Message.ToolCalls}
	if strings.EqualFold(strings.TrimSpace(choice.FinishReason), "length") {
		return reply, errModelOutputTruncated
	}
	return reply, nil
}

// readChatStream rebuilds the reply from the deltas: content arrives in
// pieces, and each tool call arrives as fragments of its id, name and
// arguments keyed by index, so the pieces are joined per index.
func readChatStream(ctx context.Context, body io.Reader, onText func(string)) (ChatMessage, error) {
	reader := bufio.NewReader(body)
	reply := ChatMessage{Role: "assistant"}
	var text strings.Builder
	var calls []ToolCall
	var finishReason string
	var sawDone bool
	for {
		if err := ctx.Err(); err != nil {
			return reply, err
		}
		line, readErr := reader.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "data:") {
			payload := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
			if payload == "[DONE]" {
				sawDone = true
				break
			}
			if payload != "" {
				var chunk chatChunk
				if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
					return reply, errors.New("无法解析模型流式回复")
				}
				if chunk.Error != nil {
					return reply, fmt.Errorf("模型接口返回错误：%s", chunk.Error.Message)
				}
				for _, choice := range chunk.Choices {
					if choice.FinishReason != "" {
						finishReason = choice.FinishReason
					}
					if choice.Delta.Content != "" {
						text.WriteString(choice.Delta.Content)
						if onText != nil {
							onText(choice.Delta.Content)
						}
					}
					for _, fragment := range choice.Delta.ToolCalls {
						for len(calls) <= fragment.Index {
							calls = append(calls, ToolCall{Index: len(calls)})
						}
						call := &calls[fragment.Index]
						if fragment.ID != "" {
							call.ID = fragment.ID
						}
						if fragment.Type != "" {
							call.Type = fragment.Type
						}
						call.Function.Name += fragment.Function.Name
						call.Function.Arguments += fragment.Function.Arguments
					}
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			if ctx.Err() != nil {
				return reply, ctx.Err()
			}
			return reply, errors.New("读取模型流式回复中断")
		}
	}
	reply.Content = text.String()
	for i := range calls {
		if calls[i].Type == "" {
			calls[i].Type = "function"
		}
		if calls[i].ID == "" {
			calls[i].ID = fmt.Sprintf("call_%d", i)
		}
	}
	reply.ToolCalls = calls
	if strings.EqualFold(strings.TrimSpace(finishReason), "length") {
		return reply, errModelOutputTruncated
	}
	if !sawDone && strings.TrimSpace(finishReason) == "" {
		return reply, errStreamPrematureEOF
	}
	return reply, nil
}

// CompleteJSON sends one non-streaming JSON-object chat request with thinking
// disabled, used by lightweight classifiers such as optional chat topic routing.
func (c *ChatClient) CompleteJSON(ctx context.Context, messages []ChatMessage, maxTokens int) (string, string, error) {
	if maxTokens <= 0 {
		maxTokens = 256
	}
	reqBody := map[string]any{
		"model":           c.Model,
		"messages":        messages,
		"temperature":     0,
		"max_tokens":      maxTokens,
		"stream":          false,
		"thinking":        map[string]string{"type": "disabled"},
		"response_format": map[string]string{"type": "json_object"},
	}
	body, err := json.Marshal(reqBody)
	if err != nil {
		return "", "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint(), bytes.NewReader(body))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	resp, err := c.client().Do(req)
	if err != nil {
		return "", "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		rawErr, readErr := io.ReadAll(io.LimitReader(resp.Body, errorBodySize))
		if readErr != nil {
			return "", "", fmt.Errorf("chat HTTP %d", resp.StatusCode)
		}
		detail := strings.TrimSpace(string(rawErr))
		if detail == "" {
			return "", "", fmt.Errorf("chat HTTP %d", resp.StatusCode)
		}
		return "", "", fmt.Errorf("chat HTTP %d: %s", resp.StatusCode, truncateBytes(detail, 240))
	}
	var decoded struct {
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&decoded); err != nil {
		return "", "", fmt.Errorf("chat 响应无法解析：%w", err)
	}
	if len(decoded.Choices) == 0 {
		return "", "", errors.New("chat 响应缺少 choices")
	}
	content := stripJSONCodeFence(decoded.Choices[0].Message.Content)
	if content == "" {
		return "", "", errors.New("chat 响应内容为空")
	}
	model := strings.TrimSpace(decoded.Model)
	if model == "" {
		model = c.Model
	}
	return content, model, nil
}

func stripJSONCodeFence(s string) string {
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, "```") {
		return s
	}
	if idx := strings.IndexByte(s, '\n'); idx >= 0 {
		s = s[idx+1:]
	}
	if end := strings.LastIndex(s, "```"); end >= 0 {
		s = s[:end]
	}
	return strings.TrimSpace(s)
}

// JevClient asks a System One decision endpoint, which answers each question
// with probabilities rather than words.
type JevClient struct {
	Endpoint   string
	Model      string
	APIKey     string
	HTTPClient *http.Client
}

// jevEndpointOf derives the decision endpoint from an API base, so an
// override of the chat endpoint moves the classifier with it.
func jevEndpointOf(baseURL string) string {
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if base == "" {
		base = defaultAPIBaseURL
	}
	base = strings.TrimSuffix(base, "/chat/completions")
	return base + jevPath
}

func newJevClient(endpoint, apiKey string) *JevClient {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		endpoint = jevEndpointOf("")
	}
	return &JevClient{Endpoint: endpoint, Model: defaultJevModel, APIKey: strings.TrimSpace(apiKey), HTTPClient: defaultMemoryHTTPClient()}
}

// JevQuestion is one thing to decide. A choice question names its options in
// Criteria (option to what it means) or Choices (bare names) and may carry a
// Legend for score-style options; a score question rates Criteria steps.
// Instructions is a sentence, or a map of named fields for a decision that
// needs structured material, as the activity classifier sends.
type JevQuestion struct {
	Type         string            `json:"type"`
	Instructions any               `json:"instructions,omitempty"`
	Criteria     any               `json:"criteria,omitempty"`
	Choices      []string          `json:"choices,omitempty"`
	Legend       map[string]string `json:"legend,omitempty"`
}

// JevChoice asks which of the criteria fits. The criteria are what each
// option means, as Jev is much steadier when told.
func JevChoice(instructions string, criteria map[string]string) JevQuestion {
	return JevQuestion{Type: "choice", Instructions: instructions, Criteria: criteria}
}

// JevScore asks how much a thing is, across the given steps, lowest first.
func JevScore(instructions string, criteria []string) JevQuestion {
	return JevQuestion{Type: "score", Instructions: instructions, Criteria: criteria}
}

// JevNoul asks a calibrated yes/no probability against the shared state.
func JevNoul(instructions string) JevQuestion {
	return JevQuestion{Type: "noul", Instructions: instructions}
}

type JevAnswer struct {
	Type          string             `json:"type"`
	Choice        string             `json:"choice"`
	Score         float64            `json:"score"`
	Noul          float64            `json:"noul"`
	NoulPresent   bool               `json:"-"`
	Confidence    float64            `json:"confidence"`
	Probabilities map[string]float64 `json:"probabilities"`
	Legend        map[string]string  `json:"legend"`
}

type JevResult struct {
	Model   string
	Answers map[string]JevAnswer
}

// Decide asks every question in one call and returns the answers by id.
func (j *JevClient) Decide(ctx context.Context, state map[string]string, questions map[string]JevQuestion) (JevResult, error) {
	endpoint := strings.TrimSpace(j.Endpoint)
	if endpoint == "" {
		endpoint = jevEndpointOf("")
	}
	model := j.Model
	if model == "" {
		model = defaultJevModel
	}
	body, err := json.Marshal(map[string]any{"model": model, "state": state, "questions": questions})
	if err != nil {
		return JevResult{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return JevResult{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	if j.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+j.APIKey)
	}
	client := j.HTTPClient
	if client == nil {
		client = defaultMemoryHTTPClient()
	}
	resp, err := client.Do(req)
	if err != nil {
		return JevResult{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return JevResult{}, fmt.Errorf("jev HTTP %d", resp.StatusCode)
	}
	var response struct {
		Model   string                     `json:"model"`
		Answers map[string]json.RawMessage `json:"answers"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&response); err != nil {
		return JevResult{}, err
	}
	if response.Model == "" {
		return JevResult{}, errors.New("jev 响应缺少模型名称")
	}
	result := JevResult{Model: response.Model, Answers: make(map[string]JevAnswer, len(response.Answers))}
	for id, raw := range response.Answers {
		var answer JevAnswer
		if err := json.Unmarshal(raw, &answer); err != nil {
			return JevResult{}, fmt.Errorf("jev 判别结果 %s 无法解析", id)
		}
		var rawFields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &rawFields); err == nil {
			if rawNoul, ok := rawFields["noul"]; ok {
				trimmed := bytes.TrimSpace(rawNoul)
				if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
					answer.NoulPresent = true
				}
			}
		}
		result.Answers[id] = answer
	}
	return result, nil
}

// Score returns the answer's score, and whether it gave one.
func (a JevAnswer) HasScore() bool { return a.Type == "score" }

// HasNoul reports whether the answer is a valid calibrated noul probability in [0, 1].
func (a JevAnswer) HasNoul() bool {
	return a.Type == "noul" && a.NoulPresent && !math.IsNaN(a.Noul) && !math.IsInf(a.Noul, 0) && a.Noul >= 0 && a.Noul <= 1
}

// Certainty is how sure the answer is of its choice: the top probability when
// it gave the options' probabilities, else the confidence it stated.
func (a JevAnswer) Certainty() float64 {
	if len(a.Probabilities) < 2 {
		return a.Confidence
	}
	var top float64
	for _, value := range a.Probabilities {
		top = max(top, value)
	}
	return top
}
