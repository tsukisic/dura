package provider

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

type anthropicMessage struct {
	Role    string           `json:"role"`
	Content []map[string]any `json:"content"`
}

func anthropicRequest(config Config, req agent.Request) map[string]any {
	messages := make([]anthropicMessage, 0, len(req.Messages))
	system := req.System
	for _, message := range req.Messages {
		role := message.Role
		var content []map[string]any
		switch role {
		case "system":
			if text := joinText(message.Content, "\n"); text != "" {
				if system != "" {
					system += "\n\n"
				}
				system += text
			}
			continue
		case "tool":
			role = "user"
			result := map[string]any{
				"type": "tool_result", "tool_use_id": message.ToolCallID, "is_error": message.IsError,
			}
			if parts := anthropicInput(message.Content); len(parts) != 0 {
				result["content"] = parts
			}
			content = append(content, result)
		case "assistant":
			content = anthropicAssistant(message.Content)
		default:
			content = anthropicInput(message.Content)
		}
		if len(content) == 0 {
			continue
		}
		last := len(messages) - 1
		if last >= 0 && messages[last].Role == role {
			// Parallel tool outputs share one user turn. Preserve their order
			// before any user text in the same turn.
			messages[last].Content = append(messages[last].Content, content...)
		} else {
			messages = append(messages, anthropicMessage{Role: role, Content: content})
		}
	}
	maxTokens := config.MaxTokens
	if maxTokens == 0 {
		maxTokens = 4096
	}
	body := map[string]any{"model": req.Model, "messages": messages, "stream": true, "max_tokens": maxTokens}
	switch config.Thinking {
	case ThinkingOff:
		body["thinking"] = map[string]string{"type": "disabled"}
	case ThinkingDefault:
	default:
		body["thinking"] = map[string]string{"type": "adaptive", "display": "summarized"}
		body["output_config"] = map[string]string{"effort": config.anthropicEffort()}
	}
	if system != "" {
		body["system"] = system
	}
	if len(req.Tools) != 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, tool := range req.Tools {
			tools = append(tools, map[string]any{
				"name": tool.Name, "description": tool.Description, "input_schema": toolSchema(tool),
			})
		}
		body["tools"] = tools
	}
	return body
}

func anthropicInput(blocks []agent.Block) []map[string]any {
	var content []map[string]any
	for _, block := range blocks {
		switch block.Type {
		case "text":
			if block.Text != "" {
				content = append(content, map[string]any{"type": "text", "text": block.Text})
			}
		case "image":
			content = append(content, map[string]any{
				"type": "image", "source": map[string]string{"type": "base64", "media_type": block.MIMEType, "data": block.Data},
			})
		}
	}
	return content
}

func anthropicAssistant(blocks []agent.Block) []map[string]any {
	var content []map[string]any
	for _, block := range blocks {
		switch block.Type {
		case "text":
			if block.Text != "" {
				content = append(content, map[string]any{"type": "text", "text": block.Text})
			}
		case "thinking":
			if block.Data != "" {
				content = append(content, map[string]any{"type": "redacted_thinking", "data": block.Data})
			} else if block.Signature != "" && !isChatReasoning(block.Signature) && !strings.HasPrefix(block.Signature, "{") {
				content = append(content, map[string]any{
					"type": "thinking", "thinking": block.Text, "signature": block.Signature,
				})
			}
		case "tool_call":
			content = append(content, map[string]any{
				"type": "tool_use", "id": block.ID, "name": block.Name, "input": json.RawMessage(arguments(block)),
			})
		}
	}
	return content
}

type anthropicUsage struct {
	Input  *int64 `json:"input_tokens"`
	Output *int64 `json:"output_tokens"`
	Read   *int64 `json:"cache_read_input_tokens"`
	Write  *int64 `json:"cache_creation_input_tokens"`
}

func (u anthropicUsage) update(usage *agent.Usage) {
	if u.Input != nil {
		usage.Input = *u.Input
	}
	if u.Output != nil {
		usage.Output = *u.Output
	}
	if u.Read != nil {
		usage.CacheRead = *u.Read
	}
	if u.Write != nil {
		usage.CacheWrite = *u.Write
	}
}

type anthropicEvent struct {
	Type  string `json:"type"`
	Index int    `json:"index"`
	Block struct {
		Type      string          `json:"type"`
		Text      string          `json:"text"`
		Thinking  string          `json:"thinking"`
		Signature string          `json:"signature"`
		Data      string          `json:"data"`
		ID        string          `json:"id"`
		Name      string          `json:"name"`
		Input     json.RawMessage `json:"input"`
	} `json:"content_block"`
	Delta struct {
		Type       string `json:"type"`
		Text       string `json:"text"`
		Thinking   string `json:"thinking"`
		Signature  string `json:"signature"`
		Input      string `json:"partial_json"`
		StopReason string `json:"stop_reason"`
	} `json:"delta"`
	Message struct {
		Model      string         `json:"model"`
		Usage      anthropicUsage `json:"usage"`
		StopReason string         `json:"stop_reason"`
	} `json:"message"`
	Usage anthropicUsage `json:"usage"`
	Error *wireError     `json:"error"`
}

type anthropicSlot struct {
	block        agent.Block
	text         strings.Builder
	args         strings.Builder
	initialInput string
	stopped      bool
}

func (event anthropicEvent) startBlock(emit emitter) (*anthropicSlot, error) {
	wire := event.Block
	slot := &anthropicSlot{}
	switch wire.Type {
	case "text":
		slot.block.Type = "text"
		slot.text.WriteString(wire.Text)
		return slot, emit.text("text", wire.Text)
	case "thinking":
		slot.block.Type = "thinking"
		slot.block.Signature = wire.Signature
		slot.text.WriteString(wire.Thinking)
		return slot, emit.text("thinking", wire.Thinking)
	case "redacted_thinking":
		slot.block = agent.Block{Type: "thinking", Data: wire.Data}
	case "tool_use":
		slot.block = agent.Block{Type: "tool_call", ID: wire.ID, Name: wire.Name}
		if string(wire.Input) != "null" {
			slot.initialInput = string(wire.Input)
		}
	}
	return slot, nil
}

func (slot *anthropicSlot) appendDelta(emit emitter, event anthropicEvent) error {
	switch event.Delta.Type {
	case "text_delta":
		slot.text.WriteString(event.Delta.Text)
		return emit.text("text", event.Delta.Text)
	case "thinking_delta":
		slot.text.WriteString(event.Delta.Thinking)
		return emit.text("thinking", event.Delta.Thinking)
	case "signature_delta":
		slot.block.Signature += event.Delta.Signature
	case "input_json_delta":
		slot.args.WriteString(event.Delta.Input)
	}
	return nil
}

func readAnthropic(body io.Reader, emit emitter) (agent.Reply, error) {
	stream := newSSE(body)
	slots := make(map[int]*anthropicSlot)
	var usage agent.Usage
	var model string
	var stop string
	for {
		raw, err := stream.next()
		if err != nil {
			return agent.Reply{}, streamReadError(err)
		}
		var event anthropicEvent
		if err := raw.decode(&event); err != nil {
			return agent.Reply{}, err
		}
		if event.Type == "" {
			event.Type = raw.name
		}
		if event.Error != nil {
			return agent.Reply{}, event.Error.apiError(0, "Anthropic request failed")
		}
		switch event.Type {
		case "error":
			return agent.Reply{}, (&wireError{}).apiError(0, "Anthropic request failed")
		case "message_start":
			model = event.Message.Model
			event.Message.Usage.update(&usage)
			stop = event.Message.StopReason
		case "content_block_start":
			slot, err := event.startBlock(emit)
			if err != nil {
				return agent.Reply{}, err
			}
			slots[event.Index] = slot
		case "content_block_delta", "content_block_stop":
			slot := slots[event.Index]
			if slot == nil || slot.stopped {
				return agent.Reply{}, fmt.Errorf("provider: unexpected Anthropic %s for content index %d", event.Type, event.Index)
			}
			if event.Type == "content_block_stop" {
				slot.stopped = true
			} else if err := slot.appendDelta(emit, event); err != nil {
				return agent.Reply{}, err
			}
		case "message_delta":
			event.Usage.update(&usage)
			if event.Delta.StopReason != "" {
				stop = event.Delta.StopReason
			}
		case "message_stop":
			reply, err := finishAnthropic(emit, slots, stop, usage)
			reply.Model = model
			return reply, err
		}
	}
}

func finishAnthropic(emit emitter, slots map[int]*anthropicSlot, stop string, usage agent.Usage) (agent.Reply, error) {
	switch stop {
	case "", "end_turn", "stop_sequence":
		stop = "stop"
	case "max_tokens":
		stop = "length"
	case "refusal", "sensitive":
		stop = "content_filter"
	}
	reply := agent.Reply{StopReason: stop, Usage: usage}
	for _, index := range slices.Sorted(maps.Keys(slots)) {
		slot := slots[index]
		block := slot.block
		switch block.Type {
		case "text", "thinking":
			block.Text = slot.text.String()
		case "tool_call":
			args := slot.initialInput
			if slot.args.Len() != 0 {
				args = slot.args.String()
			}
			if stop == "length" {
				reply.Content = appendTruncatedTool(reply.Content, block, args)
				continue
			}
			if stop != "stop" && stop != "tool_use" {
				continue
			}
			if !slot.stopped {
				return agent.Reply{}, fmt.Errorf("provider: Anthropic completed with an unfinished tool call (%s)", block.ID)
			}
			call, err := completedTool(block, args)
			if err != nil {
				return agent.Reply{}, err
			}
			block = call
			reply.StopReason = "tool_use"
		default:
			continue
		}
		reply.Content = append(reply.Content, block)
	}
	if reply.StopReason != "tool_use" {
		return reply, nil
	}
	for _, block := range reply.Content {
		if block.Type == "tool_call" {
			if err := emit.block(block); err != nil {
				return agent.Reply{}, err
			}
		}
	}
	return reply, nil
}
