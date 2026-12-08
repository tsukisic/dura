package provider

import (
	"errors"
	"io"
	"maps"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
)

func chatRequest(config Config, req agent.Request) map[string]any {
	messages := make([]map[string]any, 0, len(req.Messages)+1)
	if req.System != "" {
		messages = append(messages, map[string]any{"role": "system", "content": req.System})
	}
	var toolImages []map[string]any
	for _, message := range req.Messages {
		// Chat tool messages carry text. Place images after the complete
		// sequence of tool outputs so parallel call IDs stay paired.
		if message.Role != "tool" && len(toolImages) != 0 {
			messages = append(messages, map[string]any{"role": "user", "content": toolImages})
			toolImages = nil
		}
		switch message.Role {
		case "assistant":
			messages = append(messages, chatAssistant(config, message))
		case "tool":
			messages = append(messages, map[string]any{
				"role": "tool", "tool_call_id": message.ToolCallID, "content": toolResultText(message),
			})
			for _, block := range message.Content {
				if block.Type == "image" {
					toolImages = append(toolImages, chatImage(block))
				}
			}
		default:
			messages = append(messages, map[string]any{"role": message.Role, "content": chatContent(message.Content)})
		}
	}
	if len(toolImages) != 0 {
		messages = append(messages, map[string]any{"role": "user", "content": toolImages})
	}

	body := map[string]any{
		"model": req.Model, "messages": messages, "stream": true,
		"stream_options": map[string]bool{"include_usage": true},
	}
	if config.DeepSeekThinking {
		mode := "enabled"
		if config.Thinking == ThinkingOff {
			mode = "disabled"
		}
		body["thinking"] = map[string]string{"type": mode}
		if config.Thinking != ThinkingDefault && config.Thinking != ThinkingOff {
			body["reasoning_effort"] = config.deepSeekEffort()
		}
	} else if config.Thinking != ThinkingDefault {
		body["reasoning_effort"] = config.openAIEffort()
	}
	if config.MaxTokens != 0 {
		field := "max_completion_tokens"
		if config.DeepSeekThinking {
			field = "max_tokens"
		}
		body[field] = config.MaxTokens
	}
	if len(req.Tools) != 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, tool := range req.Tools {
			tools = append(tools, map[string]any{
				"type": "function", "function": map[string]any{
					"name": tool.Name, "description": tool.Description, "parameters": toolSchema(tool),
				},
			})
		}
		body["tools"] = tools
	}
	return body
}

func chatAssistant(config Config, message agent.Message) map[string]any {
	out := map[string]any{"role": "assistant", "content": nil}
	if text := joinText(message.Content, ""); text != "" {
		out["content"] = text
	}
	var calls []map[string]any
	var reasoning strings.Builder
	var reasoningField string
	for _, block := range message.Content {
		switch block.Type {
		case "thinking":
			field := block.Signature
			if config.DeepSeekThinking && config.Thinking == ThinkingOff {
				continue
			}
			if config.DeepSeekThinking && (field == "" || isChatReasoning(field)) {
				field = "reasoning_content"
			}
			if isChatReasoning(field) {
				if reasoningField == "" {
					reasoningField = field
				}
				reasoning.WriteString(block.Text)
			}
		case "tool_call":
			calls = append(calls, map[string]any{
				"id": block.ID, "type": "function", "function": map[string]string{
					"name": block.Name, "arguments": arguments(block),
				},
			})
		}
	}
	if len(calls) != 0 {
		out["tool_calls"] = calls
	} else if out["content"] == nil {
		out["content"] = ""
	}
	if reasoningField != "" {
		out[reasoningField] = reasoning.String()
	} else if config.DeepSeekThinking && config.Thinking != ThinkingOff {
		out["reasoning_content"] = ""
	}
	return out
}

func isChatReasoning(field string) bool {
	switch field {
	case "reasoning_content", "reasoning", "reasoning_text":
		return true
	}
	return false
}

func chatContent(blocks []agent.Block) any {
	var parts []map[string]any
	var hasImages bool
	for _, block := range blocks {
		switch block.Type {
		case "text":
			parts = append(parts, map[string]any{"type": "text", "text": block.Text})
		case "image":
			hasImages = true
			parts = append(parts, chatImage(block))
		}
	}
	if hasImages {
		return parts
	}
	return joinText(blocks, "")
}

func chatImage(block agent.Block) map[string]any {
	return map[string]any{"type": "image_url", "image_url": map[string]string{"url": imageURL(block)}}
}

type chatUsage struct {
	reportedCost
	Input        int64        `json:"prompt_tokens"`
	Output       int64        `json:"completion_tokens"`
	CacheHit     *int64       `json:"prompt_cache_hit_tokens"`
	CachedTokens int64        `json:"cached_tokens"`
	Details      cacheDetails `json:"prompt_tokens_details"`
}

func (u chatUsage) usage() agent.Usage {
	cacheRead := u.CachedTokens
	if u.CacheHit != nil {
		cacheRead = *u.CacheHit
	}
	return openAIUsage(u.Input, u.Output, u.Details.readOr(cacheRead), u.Details.Write)
}

type chatChunk struct {
	Model   string `json:"model"`
	Choices []struct {
		Index  int    `json:"index"`
		Finish string `json:"finish_reason"`
		Delta  struct {
			Text             string `json:"content"`
			Refusal          string `json:"refusal"`
			ReasoningContent string `json:"reasoning_content"`
			Reasoning        string `json:"reasoning"`
			ReasoningText    string `json:"reasoning_text"`
			Tools            []struct {
				Index    int    `json:"index"`
				ID       string `json:"id"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *chatUsage `json:"usage"`
	Error *wireError `json:"error"`
}

type chatTool struct {
	id   string
	name strings.Builder
	args strings.Builder
}

func readChat(body io.Reader, emit emitter) (agent.Reply, error) {
	stream := newSSE(body)
	calls := make(map[int]*chatTool)
	var text, thinking strings.Builder
	var reply agent.Reply
	var reasoningField string

	for {
		event, err := stream.next()
		if errors.Is(err, io.EOF) && reply.StopReason != "" {
			break
		}
		if err != nil {
			return agent.Reply{}, streamReadError(err)
		}
		if strings.TrimSpace(event.data) == "[DONE]" {
			if reply.StopReason == "" {
				return agent.Reply{}, streamReadError(io.EOF)
			}
			break
		}
		var chunk chatChunk
		if err := event.decode(&chunk); err != nil {
			return agent.Reply{}, err
		}
		if chunk.Error != nil {
			return agent.Reply{}, chunk.Error.apiError(0, "Chat Completions request failed")
		}
		if chunk.Model != "" {
			reply.Model = chunk.Model
		}
		if chunk.Usage != nil {
			reply.Usage = chunk.Usage.usage()
			reply.CostUSD = chunk.Usage.usd()
		}
		for _, choice := range chunk.Choices {
			if choice.Index != 0 {
				continue
			}
			delta := choice.Delta
			field, reasoning := "reasoning_content", delta.ReasoningContent
			if reasoning == "" {
				field, reasoning = "reasoning", delta.Reasoning
			}
			if reasoning == "" {
				field, reasoning = "reasoning_text", delta.ReasoningText
			}
			if reasoning != "" {
				if reasoningField == "" {
					reasoningField = field
				}
				thinking.WriteString(reasoning)
				if err := emit.text("thinking", reasoning); err != nil {
					return agent.Reply{}, err
				}
			}
			part := delta.Text + delta.Refusal
			text.WriteString(part)
			if err := emit.text("text", part); err != nil {
				return agent.Reply{}, err
			}
			for _, tool := range delta.Tools {
				call := calls[tool.Index]
				if call == nil {
					call = &chatTool{}
					calls[tool.Index] = call
				}
				if tool.ID != "" {
					call.id = tool.ID
				}
				call.name.WriteString(tool.Function.Name)
				call.args.WriteString(tool.Function.Arguments)
			}
			if choice.Finish != "" {
				reply.StopReason = choice.Finish
			}
		}
	}
	if thinking.Len() != 0 {
		reply.Content = append(reply.Content, agent.Block{Type: "thinking", Text: thinking.String(), Signature: reasoningField})
	}
	if text.Len() != 0 {
		reply.Content = append(reply.Content, agent.Block{Type: "text", Text: text.String()})
	}
	switch reply.StopReason {
	case "tool_calls":
		reply.StopReason = "tool_use"
	case "stop":
		if len(calls) != 0 {
			reply.StopReason = "tool_use"
		}
	}
	if reply.StopReason == "tool_use" || reply.StopReason == "length" {
		for _, index := range slices.Sorted(maps.Keys(calls)) {
			call := calls[index]
			block := agent.Block{Type: "tool_call", ID: call.id, Name: call.name.String()}
			if reply.StopReason == "length" {
				reply.Content = appendTruncatedTool(reply.Content, block, call.args.String())
				continue
			}
			block, err := completedTool(block, call.args.String())
			if err != nil {
				return agent.Reply{}, err
			}
			reply.Content = append(reply.Content, block)
		}
	}
	if reply.StopReason == "tool_use" {
		for _, block := range reply.Content {
			if block.Type == "tool_call" {
				if err := emit.block(block); err != nil {
					return agent.Reply{}, err
				}
			}
		}
	}
	return reply, nil
}
