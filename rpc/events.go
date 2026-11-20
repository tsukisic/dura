package rpc

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/session"
)

// WriteEvents subscribes to the same wire events used by Run. It reports the
// first write error, if any. The returned function detaches the listener.
func WriteEvents(s sdk.Conversation, w io.Writer, onError func(error)) (detach func()) {
	var mu sync.Mutex
	var err error
	stopped := false
	stream := eventStream{}
	unsubscribe := s.Subscribe(func(event agent.Event) {
		mu.Lock()
		if stopped || err != nil {
			mu.Unlock()
			return
		}
		stream.accept(event, func(value any) {
			if err == nil {
				err = writeRecord(w, value)
			}
		})
		writeErr := err
		mu.Unlock()
		if writeErr != nil && onError != nil {
			onError(writeErr)
		}
	})
	return func() {
		mu.Lock()
		if stopped {
			mu.Unlock()
			return
		}
		stopped = true
		mu.Unlock()
		unsubscribe()
	}
}

func writeRecord(w io.Writer, value any) error {
	line, err := json.Marshal(value)
	if err == nil {
		line = append(line, '\n')
		var n int
		n, err = w.Write(line)
		if err == nil && n != len(line) {
			err = io.ErrShortWrite
		}
	}
	if err != nil {
		return fmt.Errorf("write RPC record: %w", err)
	}
	return nil
}

type eventStream struct {
	messages   []object
	results    []object
	turn       object
	toolArgs   map[string]any
	toolNames  map[string]string
	toolOutput map[string]*strings.Builder
	block      strings.Builder
	blockKind  string
	blockIndex int
	blockID    string
	partial    []agent.Block
	compacting bool
	timestamp  int64
	assistant  bool
	runEnded   bool
}

func (s *server) onEvent(ev agent.Event) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.ctx.Err() != nil {
		return
	}
	op := s.active
	if op != nil && op.prompt {
		if !op.acked {
			s.acknowledge(op)
		}
		if ev.Type == agent.EventAgentEnd {
			op.endError = ev.Error
			s.events.writeAgentEnd(s.write, ev.Error, ev.WillRetry)
			return
		}
	}
	s.events.accept(ev, s.write)
}

func (e *eventStream) accept(ev agent.Event, emit func(any)) {
	record := object{"type": string(ev.Type)}
	if ev.EntryID != "" {
		record["entryId"] = ev.EntryID
	}
	if ev.Error != "" {
		record["error"] = ev.Error
	}
	switch ev.Type {
	case agent.EventAutoRetryStart, agent.EventSummaryRetryScheduled:
		delete(record, "error")
		record["attempt"], record["maxAttempts"], record["delayMs"], record["errorMessage"] = ev.Attempt, ev.MaxAttempts, ev.DelayMS, ev.Error
	case agent.EventAutoRetryEnd:
		delete(record, "error")
		record["attempt"], record["success"] = ev.Attempt, ev.Error == ""
		if ev.Error != "" {
			record["finalError"] = ev.Error
		}
	case agent.EventSummaryRetryAttemptStart:
		record["source"] = ev.Source
		if ev.Reason != "" {
			record["reason"] = ev.Reason
		}
	case agent.EventDeferredPoll:
		record["pollAt"] = ev.PollAt
	case agent.EventAgentStart, agent.EventAgentAttemptStart:
		*e = eventStream{compacting: e.compacting}
		record["type"] = "agent_start"
	case agent.EventTurnStart:
		e.results, e.turn = nil, nil
	case agent.EventMessageStart:
		e.timestamp = time.Now().UnixMilli()
		if ev.Message != nil {
			msg := wireMessage(*ev.Message, e.timestamp, ev.Usage, ev.StopReason, ev.Error)
			if ev.Message.Role == "assistant" {
				e.assistant = true
				e.blockIndex, e.blockKind, e.blockID = 0, "", ""
				e.block.Reset()
				e.partial = nil
				msg["stopReason"] = "pending"
			}
			record["message"] = msg
		}
	case agent.EventMessageDelta:
		if ev.Block != nil {
			e.delta(*ev.Block, ev.Usage, emit)
		}
		return
	case agent.EventMessageEnd:
		if ev.Message == nil {
			return
		}
		stamp := e.timestamp
		if ev.Message.Role == "assistant" {
			e.closeBlock(ev.Usage, emit)
			e.assistant = false
		} else if ev.Message.Role == "tool" || stamp == 0 {
			stamp = time.Now().UnixMilli()
		}
		message := wireMessage(*ev.Message, stamp, ev.Usage, ev.StopReason, ev.Error)
		if ev.Message.Role == "tool" {
			toolName := ev.ToolName
			if toolName == "" {
				toolName = e.toolNames[ev.Message.ToolCallID]
			}
			message["toolName"] = toolName
			e.results = append(e.results, message)
		} else if ev.Message.Role == "assistant" {
			e.turn = message
		}
		e.messages = append(e.messages, message)
		record["message"] = message
	case agent.EventTurnEnd:
		if ev.Error != "" {
			e.endPartial(ev.Error, emit)
		}
		if e.turn != nil {
			record["message"] = e.turn
		} else if ev.Message != nil {
			record["message"] = wireMessage(*ev.Message, e.timestamp, ev.Usage, ev.StopReason, ev.Error)
		}
		record["toolResults"] = emptyObjects(e.results)
	case agent.EventAgentEnd:
		e.writeAgentEnd(emit, ev.Error, ev.WillRetry)
		writeSettled(emit, ev.Error, ev.Aborted || ev.Error == context.Canceled.Error())
		return
	case agent.EventAgentAttemptEnd:
		e.writeAgentEnd(emit, ev.Error, ev.WillRetry)
		return
	case agent.EventToolExecutionStart, agent.EventToolExecutionDelta, agent.EventToolExecutionEnd:
		e.tool(ev, record)
	case agent.EventCompactionStart:
		e.compacting = true
		record["reason"] = compactionReason(ev)
	case agent.EventCompactionEnd:
		e.compacting = false
		delete(record, "error")
		cancelled := ev.Aborted || ev.Error == context.Canceled.Error() || ev.Error == agent.ErrHookCanceled.Error()
		record["reason"], record["aborted"], record["willRetry"] = compactionReason(ev), cancelled, ev.WillRetry && ev.Error == ""
		if ev.Error == "" && !cancelled && ev.Message != nil {
			summary := strings.TrimPrefix(messageText(*ev.Message), "Summary of earlier conversation:\n")
			result := object{
				"summary": summary, "firstKeptEntryId": ev.FirstKeptEntryID,
				"tokensBefore": ev.TokensBefore, "estimatedTokensAfter": ev.EstimatedTokensAfter,
			}
			if ev.Usage != nil {
				result["usage"] = wireUsage(ev.Usage)
			}
			record["result"] = result
		}
		if ev.Error != "" && !cancelled {
			record["errorMessage"] = ev.Error
		}
	}
	emit(record)
}

func emptyObjects(values []object) []object {
	if values == nil {
		return []object{}
	}
	return values
}

func (e *eventStream) writeAgentEnd(emit func(any), errorText string, willRetry bool) {
	if e.runEnded {
		return
	}
	e.endPartial(errorText, emit)
	record := object{"type": "agent_end", "messages": emptyObjects(e.messages), "willRetry": willRetry}
	emit(record)
	e.messages = nil
	e.runEnded = true
}

func writeSettled(emit func(any), errorText string, aborted bool) {
	record := object{"type": "agent_settled", "aborted": aborted}
	if errorText != "" {
		record["error"] = errorText
	}
	emit(record)
}

func (e *eventStream) endPartial(errorText string, emit func(any)) {
	if !e.assistant {
		return
	}
	e.closeBlock(nil, emit)
	e.assistant = false
	if errorText == "" {
		return
	}
	message := agent.Message{Role: "assistant", Content: e.partial}
	e.turn = wireMessage(message, e.timestamp, nil, "error", errorText)
	e.messages = append(e.messages, e.turn)
	emit(object{"type": "message_end", "message": e.turn})
}

func emitUpdate(emit func(any), usage *agent.Usage, update object) {
	emit(object{"type": "message_update", "usage": wireUsage(usage), "assistantMessageEvent": update})
}

func (e *eventStream) delta(block agent.Block, usage *agent.Usage, emit func(any)) {
	switch block.Type {
	case "text", "thinking":
		if e.blockKind != block.Type || e.blockID != block.ID {
			e.closeBlock(usage, emit)
			e.blockKind, e.blockID = block.Type, block.ID
			emitUpdate(emit, usage, object{"type": block.Type + "_start", "contentIndex": e.blockIndex})
		}
		e.block.WriteString(block.Text)
		emitUpdate(emit, usage, object{"type": block.Type + "_delta", "contentIndex": e.blockIndex, "delta": block.Text})
	case "tool_call":
		e.closeBlock(usage, emit)
		e.partial = append(e.partial, block)
		emitUpdate(emit, usage, object{"type": "toolcall_start", "contentIndex": e.blockIndex, "id": block.ID, "toolName": block.Name})
		if len(block.Arguments) > 0 {
			emitUpdate(emit, usage, object{"type": "toolcall_delta", "contentIndex": e.blockIndex, "delta": string(block.Arguments)})
		}
		emitUpdate(emit, usage, object{"type": "toolcall_end", "contentIndex": e.blockIndex, "toolCall": wireBlock(block)})
		e.blockIndex++
	}
}

func (e *eventStream) closeBlock(usage *agent.Usage, emit func(any)) {
	if e.blockKind == "" {
		return
	}
	e.partial = append(e.partial, agent.Block{Type: e.blockKind, Text: e.block.String()})
	emitUpdate(emit, usage, object{"type": e.blockKind + "_end", "contentIndex": e.blockIndex, "content": e.block.String()})
	e.blockKind = ""
	e.block.Reset()
	e.blockIndex++
}

func (e *eventStream) tool(ev agent.Event, record object) {
	id := ev.ToolCallID
	if id == "" && ev.Message != nil {
		id = ev.Message.ToolCallID
	}
	record["toolCallId"], record["toolName"] = id, ev.ToolName
	if e.toolNames == nil {
		e.toolArgs, e.toolNames, e.toolOutput = make(map[string]any), make(map[string]string), make(map[string]*strings.Builder)
	}
	if ev.ToolName != "" {
		e.toolNames[id] = ev.ToolName
	}
	if ev.Block != nil {
		e.toolArgs[id] = wireArguments(ev.Block.Arguments)
	}
	switch ev.Type {
	case agent.EventToolExecutionStart:
		record["args"] = e.toolArgs[id]
	case agent.EventToolExecutionDelta:
		record["type"] = "tool_execution_update"
		record["args"] = e.toolArgs[id]
		if e.toolOutput[id] == nil {
			e.toolOutput[id] = &strings.Builder{}
		}
		e.toolOutput[id].WriteString(ev.Output)
		record["partialResult"] = toolResult(nil, e.toolOutput[id].String())
	case agent.EventToolExecutionEnd:
		output := ev.Output
		if ev.Error != "" && output == "" {
			output = ev.Error
		} else if output == "" && e.toolOutput[id] != nil {
			output = e.toolOutput[id].String()
		}
		record["result"] = toolResult(ev.Message, output)
		record["isError"] = ev.Error != "" || ev.Message != nil && ev.Message.IsError
		delete(e.toolArgs, id)
		delete(e.toolOutput, id)
	}
}

func toolResult(message *agent.Message, output string) object {
	if message != nil {
		return object{"content": wireBlocks(message.Content), "details": object{}}
	}
	var blocks []agent.Block
	if output != "" {
		blocks = []agent.Block{{Type: "text", Text: output}}
	}
	return object{"content": wireBlocks(blocks), "details": object{}}
}

func wireUsage(usage *agent.Usage) object {
	var u agent.Usage
	if usage != nil {
		u = *usage
	}
	return object{
		"input": u.Input, "output": u.Output, "cacheRead": u.CacheRead, "cacheWrite": u.CacheWrite,
		"totalTokens": u.Input + u.Output + u.CacheRead + u.CacheWrite,
		"cost":        object{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0},
	}
}

func wireBlocks(blocks []agent.Block) []object {
	result := make([]object, 0, len(blocks))
	for _, block := range blocks {
		result = append(result, wireBlock(block))
	}
	return result
}

func wireBlock(block agent.Block) object {
	switch block.Type {
	case "tool_call":
		return object{"type": "toolCall", "id": block.ID, "name": block.Name, "arguments": wireArguments(block.Arguments)}
	case "thinking":
		result := object{"type": "thinking", "thinking": block.Text}
		if block.Signature != "" {
			result["thinkingSignature"] = block.Signature
		}
		return result
	case "image":
		return object{"type": "image", "mimeType": block.MIMEType, "data": block.Data}
	default:
		return object{"type": block.Type, "text": block.Text}
	}
}

func wireArguments(args json.RawMessage) any {
	if len(args) > 0 && json.Valid(args) {
		return args
	}
	return object{}
}

func messageText(message agent.Message) string {
	var text strings.Builder
	for _, block := range message.Content {
		if block.Type == "text" {
			text.WriteString(block.Text)
		}
	}
	return text.String()
}

func wireMessage(message agent.Message, stamp int64, usage *agent.Usage, stopReason, err string) object {
	if record, ok := session.DecodeBash(message); ok {
		return object{"role": session.BashRole, "timestamp": stamp, "command": record.Command, "output": record.Output,
			"exitCode": record.ExitCode, "cancelled": record.Cancelled, "truncated": record.Truncated,
			"fullOutputPath": record.FullOutputPath, "excludeFromContext": record.ExcludeFromContext}
	}
	result := object{"role": message.Role, "content": wireBlocks(message.Content), "timestamp": stamp}
	switch message.Role {
	case "assistant":
		result["usage"] = wireUsage(usage)
		switch stopReason {
		case "end_turn", "stop_sequence", "completed", "":
			stopReason = "stop"
		case "max_tokens", "max_output_tokens":
			stopReason = "length"
		case "tool_calls", "tool_use":
			stopReason = "toolUse"
		}
		if err == context.Canceled.Error() {
			stopReason = "aborted"
		}
		result["stopReason"] = stopReason
		if err != "" {
			result["errorMessage"] = err
		}
	case "tool":
		result["role"] = "toolResult"
		result["toolCallId"], result["isError"] = message.ToolCallID, message.IsError
	}
	return result
}

func wireMessages(messages []agent.Message) []object {
	result := make([]object, 0, len(messages))
	names := make(map[string]string)
	for _, message := range messages {
		item := wireMessage(message, 0, nil, "", "")
		if message.Role == "tool" {
			item["toolName"] = names[message.ToolCallID]
		}
		for _, block := range message.Content {
			if block.Type == "tool_call" {
				names[block.ID] = block.Name
			}
		}
		result = append(result, item)
	}
	return result
}

func wireEntry(entry session.Entry) object {
	var parent any
	if entry.ParentID != "" {
		parent = entry.ParentID
	}
	result := object{"type": entry.Type, "id": entry.ID, "parentId": parent, "timestamp": entry.Time.Format(time.RFC3339Nano)}
	if entry.Message != nil {
		result["message"] = wireMessage(*entry.Message, entry.Time.UnixMilli(), entry.Usage, entry.StopReason, "")
	}
	if entry.Compaction != nil {
		result["summary"], result["firstKeptEntryId"] = entry.Compaction.Summary, entry.Compaction.FirstKeptID
	}
	return result
}

type treeNode struct {
	Entry    object      `json:"entry"`
	Children []*treeNode `json:"children"`
}

func wireTree(entries []session.Entry) []*treeNode {
	roots := make([]*treeNode, 0)
	nodes := make(map[string]*treeNode, len(entries))
	for _, entry := range entries {
		node := &treeNode{Entry: wireEntry(entry), Children: []*treeNode{}}
		nodes[entry.ID] = node
		if parent := nodes[entry.ParentID]; parent != nil {
			parent.Children = append(parent.Children, node)
		} else {
			roots = append(roots, node)
		}
	}
	return roots
}

func compactionReason(ev agent.Event) string {
	if ev.Reason != "" {
		return ev.Reason
	}
	return "manual"
}
