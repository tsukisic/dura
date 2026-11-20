package provider

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

func responsesCodec(config Config, req agent.Request) (map[string]any, func(io.Reader, emitter) (agent.Reply, error)) {
	native := make(map[string]string)
	if config.SupportsOpenAIGrammarTools {
		for _, tool := range req.Tools {
			if tool.OpenAILarkGrammar != "" && tool.RawInputProperty != "" {
				native[tool.Name] = tool.RawInputProperty
			}
		}
	}
	return responsesRequest(config, req, native), func(body io.Reader, emit emitter) (agent.Reply, error) {
		return readResponses(body, emit, native)
	}
}

func responsesRequest(config Config, req agent.Request, native map[string]string) map[string]any {
	customCalls := make(map[string]bool)
	input := make([]map[string]any, 0, len(req.Messages))
	for _, message := range req.Messages {
		switch message.Role {
		case "assistant":
			for _, block := range message.Content {
				switch block.Type {
				case "text":
					item := map[string]any{"role": "assistant", "content": block.Text}
					var signature responseTextSignature
					if json.Unmarshal([]byte(block.Signature), &signature) == nil && strings.HasPrefix(signature.ID, "msg_") {
						item = map[string]any{
							"type": "message", "role": "assistant", "id": signature.ID, "status": "completed",
							"content": []map[string]any{{"type": "output_text", "text": block.Text, "annotations": []any{}}},
						}
						if signature.Phase != "" {
							item["phase"] = signature.Phase
						}
					}
					input = append(input, item)
				case "thinking":
					var item map[string]any
					if json.Unmarshal([]byte(block.Signature), &item) == nil && item["type"] == "reasoning" {
						input = append(input, item)
					}
				case "tool_call":
					delete(customCalls, block.ID)
					item := map[string]any{
						"type": "function_call", "call_id": block.ID, "name": block.Name, "arguments": arguments(block),
					}
					if source, ok := rawToolInput(block, native[block.Name]); ok {
						item["type"] = "custom_tool_call"
						item["input"] = source
						delete(item, "arguments")
						customCalls[block.ID] = true
						if strings.HasPrefix(block.Signature, "ctc_") {
							item["id"] = block.Signature
						}
					} else if strings.HasPrefix(block.Signature, "fc_") {
						item["id"] = block.Signature
					}
					input = append(input, item)
				}
			}
		case "tool":
			kind := "function_call_output"
			if customCalls[message.ToolCallID] {
				kind = "custom_tool_call_output"
			}
			input = append(input, map[string]any{
				"type": kind, "call_id": message.ToolCallID, "output": responsesToolOutput(message),
			})
		default:
			input = append(input, map[string]any{"role": message.Role, "content": responsesInput(message.Content)})
		}
	}
	body := map[string]any{
		"model": req.Model, "input": input, "stream": true, "store": false,
		"include": []string{"reasoning.encrypted_content"},
	}
	if req.System != "" {
		body["instructions"] = req.System
	}
	if config.MaxTokens != 0 {
		body["max_output_tokens"] = config.MaxTokens
	}
	if config.Thinking != ThinkingDefault {
		reasoning := map[string]string{"effort": config.openAIEffort()}
		if config.Thinking != ThinkingOff {
			reasoning["summary"] = "auto"
		}
		body["reasoning"] = reasoning
	}
	if len(req.Tools) != 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, tool := range req.Tools {
			if native[tool.Name] != "" {
				tools = append(tools, map[string]any{
					"type": "custom", "name": tool.Name, "description": tool.Description,
					"format": map[string]string{"type": "grammar", "syntax": "lark", "definition": tool.OpenAILarkGrammar},
				})
				continue
			}
			tools = append(tools, map[string]any{
				"type": "function", "name": tool.Name, "description": tool.Description,
				"parameters": toolSchema(tool), "strict": false,
			})
		}
		body["tools"] = tools
	}
	return body
}

// Calls with legacy arguments other than the raw input still replay as functions.
func rawToolInput(block agent.Block, property string) (string, bool) {
	if property == "" {
		return "", false
	}
	var args map[string]json.RawMessage
	if json.Unmarshal(block.Arguments, &args) != nil || len(args) != 1 {
		return "", false
	}
	var source *string
	if json.Unmarshal(args[property], &source) != nil || source == nil {
		return "", false
	}
	return *source, true
}

func responsesInput(content []agent.Block) []map[string]any {
	parts := make([]map[string]any, 0, len(content))
	for _, block := range content {
		switch block.Type {
		case "text":
			parts = append(parts, map[string]any{"type": "input_text", "text": block.Text})
		case "image":
			parts = append(parts, map[string]any{"type": "input_image", "image_url": imageURL(block), "detail": "auto"})
		}
	}
	return parts
}

func responsesToolOutput(message agent.Message) any {
	for _, block := range message.Content {
		if block.Type == "image" {
			parts := responsesInput(message.Content)
			if message.IsError {
				parts = append([]map[string]any{{"type": "input_text", "text": "Error:"}}, parts...)
			}
			return parts
		}
	}
	return toolResultText(message)
}

type responseTextSignature struct {
	ID    string `json:"id"`
	Phase string `json:"phase,omitempty"`
}

type responsePart struct {
	Text    string `json:"text"`
	Refusal string `json:"refusal"`
}

type responseItem struct {
	Type      string         `json:"type"`
	ID        string         `json:"id"`
	CallID    string         `json:"call_id"`
	Name      string         `json:"name"`
	Arguments *string        `json:"arguments"`
	Input     *string        `json:"input"`
	Phase     string         `json:"phase"`
	Status    string         `json:"status"`
	Content   []responsePart `json:"content"`
	Summary   []responsePart `json:"summary"`
	Encrypted string         `json:"encrypted_content"`
}

type responseEvent struct {
	Type         string          `json:"type"`
	Index        int             `json:"output_index"`
	ContentIndex int             `json:"content_index"`
	SummaryIndex int             `json:"summary_index"`
	Delta        string          `json:"delta"`
	Text         string          `json:"text"`
	Refusal      string          `json:"refusal"`
	Arguments    *string         `json:"arguments"`
	Input        *string         `json:"input"`
	Name         string          `json:"name"`
	Item         json.RawMessage `json:"item"`
	Response     struct {
		Model      string            `json:"model"`
		Status     string            `json:"status"`
		Error      *wireError        `json:"error"`
		Output     []json.RawMessage `json:"output"`
		Incomplete struct {
			Reason string `json:"reason"`
		} `json:"incomplete_details"`
		Usage struct {
			reportedCost
			Input   int64        `json:"input_tokens"`
			Output  int64        `json:"output_tokens"`
			Details cacheDetails `json:"input_tokens_details"`
		} `json:"usage"`
	} `json:"response"`
	Error   *wireError      `json:"error"`
	Code    json.RawMessage `json:"code"`
	Message string          `json:"message"`
}

type responseSlot struct {
	block       agent.Block
	parts       map[int]*strings.Builder
	args        strings.Builder
	argComplete bool
	inputKind   string
	encrypted   bool
}

func (slot *responseSlot) part(index int) *strings.Builder {
	if slot.parts == nil {
		slot.parts = make(map[int]*strings.Builder)
	}
	part := slot.parts[index]
	if part == nil {
		part = &strings.Builder{}
		slot.parts[index] = part
	}
	return part
}

func (slot *responseSlot) text() string {
	var parts []string
	for _, index := range slices.Sorted(maps.Keys(slot.parts)) {
		parts = append(parts, slot.parts[index].String())
	}
	separator := ""
	if slot.block.Type == "thinking" {
		separator = "\n\n"
	}
	return strings.Join(parts, separator)
}

func (slot *responseSlot) textDelta(emit emitter, kind string, index int, delta string) error {
	slot.block.Type = kind
	slot.part(index).WriteString(delta)
	return emit.text(kind, delta)
}

func (slot *responseSlot) textDone(emit emitter, kind string, index int, text string) error {
	slot.block.Type = kind
	part := slot.part(index)
	rest, extends := strings.CutPrefix(text, part.String())
	part.Reset()
	part.WriteString(text)
	if extends {
		return emit.text(kind, rest)
	}
	return nil
}

func (slot *responseSlot) item(emit emitter, raw json.RawMessage, done bool) error {
	var item responseItem
	if err := json.Unmarshal(raw, &item); err != nil {
		return err
	}
	switch item.Type {
	case "message", "reasoning":
		kind := "text"
		parts := item.Content
		if item.Type == "reasoning" {
			kind = "thinking"
			if len(item.Summary) != 0 {
				parts = item.Summary
			}
			if done && (!slot.encrypted || item.Encrypted != "") {
				slot.block.Signature = string(raw)
				slot.encrypted = item.Encrypted != ""
			}
		} else if done && item.ID != "" {
			data, _ := json.Marshal(responseTextSignature{ID: item.ID, Phase: item.Phase})
			slot.block.Signature = string(data)
		}
		slot.block.Type = kind
		for index, part := range parts {
			text := part.Text + part.Refusal
			if done || slot.part(index).Len() == 0 {
				if err := slot.textDone(emit, kind, index, text); err != nil {
					return err
				}
			}
		}
	case "function_call", "custom_tool_call":
		if err := slot.setInputKind(item.Type); err != nil {
			return err
		}
		if item.CallID != "" {
			slot.block.ID = item.CallID
		}
		if item.Name != "" {
			slot.block.Name = item.Name
		}
		if item.ID != "" {
			slot.block.Signature = item.ID
		}
		value := item.Arguments
		if item.Type == "custom_tool_call" {
			value = item.Input
		}
		if value != nil && (item.Type == "custom_tool_call" || *value != "") && (done || slot.args.Len() == 0) {
			slot.replaceInput(*value)
		}
		if done && item.Status != "incomplete" && item.Status != "in_progress" {
			slot.argComplete = true
		}
	}
	return nil
}

func (slot *responseSlot) setInputKind(kind string) error {
	if slot.inputKind != "" && slot.inputKind != kind {
		return fmt.Errorf("provider: Responses mixed %s and %s for one tool call", slot.inputKind, kind)
	}
	slot.inputKind = kind
	slot.block.Type = "tool_call"
	return nil
}

func (slot *responseSlot) replaceInput(input string) {
	slot.args.Reset()
	slot.args.WriteString(input)
}

func readResponses(body io.Reader, emit emitter, native map[string]string) (agent.Reply, error) {
	stream := newSSE(body)
	var model string
	slots := make(map[int]*responseSlot)
	slotAt := func(index int) *responseSlot {
		slot := slots[index]
		if slot == nil {
			slot = &responseSlot{}
			slots[index] = slot
		}
		return slot
	}
	for {
		raw, err := stream.next()
		if err != nil {
			return agent.Reply{}, streamReadError(err)
		}
		var event responseEvent
		if err := raw.decode(&event); err != nil {
			return agent.Reply{}, err
		}
		if event.Type == "" {
			event.Type = raw.name
		}
		if event.Error != nil {
			return agent.Reply{}, event.Error.apiError(0, "Responses request failed")
		}
		if event.Response.Model != "" {
			model = event.Response.Model
		}
		switch event.Type {
		case "error":
			failure := wireError{Code: event.Code, Message: event.Message}
			return agent.Reply{}, failure.apiError(0, "Responses request failed")
		case "response.failed", "response.cancelled":
			if event.Response.Error != nil {
				return agent.Reply{}, event.Response.Error.apiError(0, event.Type)
			}
			return agent.Reply{}, (&wireError{}).apiError(0, event.Type)
		case "response.output_item.added", "response.output_item.done":
			err = slotAt(event.Index).item(emit, event.Item, event.Type == "response.output_item.done")
		case "response.output_text.delta", "response.refusal.delta":
			err = slotAt(event.Index).textDelta(emit, "text", event.ContentIndex, event.Delta)
		case "response.output_text.done":
			err = slotAt(event.Index).textDone(emit, "text", event.ContentIndex, event.Text)
		case "response.refusal.done":
			err = slotAt(event.Index).textDone(emit, "text", event.ContentIndex, event.Refusal)
		case "response.reasoning_summary_text.delta":
			err = slotAt(event.Index).textDelta(emit, "thinking", event.SummaryIndex, event.Delta)
		case "response.reasoning_summary_text.done":
			err = slotAt(event.Index).textDone(emit, "thinking", event.SummaryIndex, event.Text)
		case "response.reasoning_text.delta":
			err = slotAt(event.Index).textDelta(emit, "thinking", event.ContentIndex, event.Delta)
		case "response.reasoning_text.done":
			err = slotAt(event.Index).textDone(emit, "thinking", event.ContentIndex, event.Text)
		case "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
			slot := slotAt(event.Index)
			kind := "function_call"
			if event.Type == "response.custom_tool_call_input.delta" {
				kind = "custom_tool_call"
			}
			if err = slot.setInputKind(kind); err == nil {
				slot.args.WriteString(event.Delta)
			}
		case "response.function_call_arguments.done", "response.custom_tool_call_input.done":
			slot := slotAt(event.Index)
			kind, value := "function_call", event.Arguments
			if event.Type == "response.custom_tool_call_input.done" {
				kind, value = "custom_tool_call", event.Input
			}
			if err = slot.setInputKind(kind); err != nil {
				break
			}
			if event.Name != "" {
				slot.block.Name = event.Name
			}
			if value != nil {
				slot.replaceInput(*value)
			}
			slot.argComplete = true
		case "response.completed", "response.incomplete":
			if event.Response.Error != nil {
				return agent.Reply{}, event.Response.Error.apiError(0, "Responses request failed")
			}
			stop := "stop"
			if event.Type == "response.incomplete" || event.Response.Status == "incomplete" {
				switch event.Response.Incomplete.Reason {
				case "max_output_tokens":
					stop = "length"
				case "content_filter":
					stop = "content_filter"
				case "":
					stop = "incomplete"
				default:
					stop = event.Response.Incomplete.Reason
				}
			}
			for index, item := range event.Response.Output {
				if err := slotAt(index).item(emit, item, true); err != nil {
					return agent.Reply{}, err
				}
			}
			usage := event.Response.Usage
			reply, err := finishResponses(emit, slots, stop, openAIUsage(usage.Input, usage.Output, usage.Details.readOr(0), usage.Details.Write), native)
			reply.Model, reply.CostUSD = model, usage.usd()
			return reply, err
		}
		if err != nil {
			return agent.Reply{}, err
		}
	}
}

func finishResponses(emit emitter, slots map[int]*responseSlot, stop string, usage agent.Usage, native map[string]string) (agent.Reply, error) {
	reply := agent.Reply{StopReason: stop, Usage: usage}
	for _, index := range slices.Sorted(maps.Keys(slots)) {
		slot := slots[index]
		block := slot.block
		switch block.Type {
		case "tool_call":
			if stop == "length" && (block.ID == "" || block.Name == "") {
				continue
			}
			args := slot.args.String()
			if slot.inputKind == "custom_tool_call" && (stop == "stop" || stop == "length") {
				property := native[block.Name]
				if property == "" {
					return agent.Reply{}, fmt.Errorf("provider: Responses returned undeclared custom tool %q", block.Name)
				}
				encoded, err := json.Marshal(map[string]string{property: args})
				if err != nil {
					return agent.Reply{}, err
				}
				args = string(encoded)
			}
			if stop == "length" {
				reply.Content = appendTruncatedTool(reply.Content, block, args)
				continue
			}
			if stop != "stop" {
				continue
			}
			if !slot.argComplete {
				return agent.Reply{}, errors.New("provider: Responses completed with an unfinished tool call")
			}
			call, err := completedTool(block, args)
			if err != nil {
				return agent.Reply{}, err
			}
			block = call
			reply.StopReason = "tool_use"
		case "text", "thinking":
			block.Text = slot.text()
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
