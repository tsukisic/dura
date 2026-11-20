package pidurable

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/session"
)

// Pi places the newest head marker first and includes the non-marker entries
// starting at its retained boundary. The last edit in that range wins.
func (tree *transcript) context(visible []*sourceEntry) (*session.BranchContext, error) {
	var marker *sourceEntry
	start := 0
	for i := len(visible) - 1; i >= 0; i-- {
		if visible[i].Head != "" {
			marker = visible[i]
			start = slices.IndexFunc(visible[:i+1], func(entry *sourceEntry) bool { return entry.ID == marker.Head })
			if start < 0 {
				return nil, fmt.Errorf("head marker %s references invisible entry %s", marker.ID, marker.Head)
			}
			break
		}
	}
	window := visible[start:]
	edits := make(map[string]sourceEdit)
	for _, entry := range window {
		for _, edit := range entry.edits {
			edits[strconv.FormatInt(edit.Target, 10)] = edit
		}
	}
	active := make([]*sourceEntry, 0, len(window)+1)
	if marker != nil {
		active = append(active, marker)
	}
	for _, entry := range window {
		if entry.Head == "" {
			active = append(active, entry)
		}
	}
	baseline := baselineEntry(active, marker)
	var messages []session.ContextMessage
	baselineIndex := -1
	for _, entry := range active {
		models := entry.model
		edit := edits[entry.ID]
		switch edit.Action {
		case "omit":
			continue
		case "replace":
			models = edit.Messages
		}
		for i, model := range models {
			if model.Role == "assistant" && (model.StopReason == "aborted" || model.StopReason == "error" || model.StopReason == "deferred") {
				continue
			}
			message, err := model.native()
			if err != nil {
				return nil, fmt.Errorf("entry %s model message: %w", entry.ID, err)
			}
			if message == nil {
				continue
			}
			if entry == baseline && edit.Action == "" && message.Role == "system" && baselineIndex < 0 {
				baselineIndex = len(messages)
			}
			id := tree.tail[entry.ID]
			if edit.Action == "" && entry.Kind != "pi.compaction" {
				id = nativeMessageID(entry.ID, i)
			}
			messages = append(messages, session.ContextMessage{
				EntryID: id, Message: *message, Summary: entry.Kind == "pi.compaction" && entry == marker,
			})
		}
	}
	if first := slices.IndexFunc(messages, func(item session.ContextMessage) bool { return item.Message.Role == "system" }); first > 0 {
		onlyUsers := !slices.ContainsFunc(messages[:first], func(item session.ContextMessage) bool { return item.Message.Role != "user" })
		if first == baselineIndex || onlyUsers {
			system := messages[first]
			copy(messages[1:first+1], messages[:first])
			messages[0] = system
		}
	}
	return &session.BranchContext{Messages: orderToolResults(messages)}, nil
}

func baselineEntry(active []*sourceEntry, marker *sourceEntry) *sourceEntry {
	for _, entry := range active {
		if marker != nil {
			id, _ := strconv.ParseInt(entry.ID, 10, 64)
			markerID, _ := strconv.ParseInt(marker.ID, 10, 64)
			if id <= markerID {
				continue
			}
		}
		if entry.Kind == "pi.system" {
			return entry
		}
		if marker == nil {
			hasSystem := func(message sourceMessage) bool { return message.Role == "system" }
			if slices.ContainsFunc(entry.model, hasSystem) {
				return nil
			}
			for _, edit := range entry.edits {
				if edit.Action == "replace" && slices.ContainsFunc(edit.Messages, hasSystem) {
					return nil
				}
			}
		}
	}
	return nil
}

func nativeMessageID(sourceID string, index int) string {
	id := "pi-entry/" + sourceID
	if index > 0 {
		id += "/" + strconv.Itoa(index+1)
	}
	return id
}

// Pair actual receipts in assistant call order. An unresolved call gets the
// same context-only error as Pi so a future provider sees a complete exchange.
func orderToolResults(messages []session.ContextMessage) []session.ContextMessage {
	ordered := make([]session.ContextMessage, 0, len(messages))
	for i := 0; i < len(messages); {
		current := messages[i]
		i++
		if current.Message.Role == "tool" {
			continue
		}
		ordered = append(ordered, current)
		if current.Message.Role != "assistant" {
			continue
		}
		end := i
		results := make(map[string]session.ContextMessage)
		for ; end < len(messages) && messages[end].Message.Role != "assistant"; end++ {
			candidate := messages[end]
			if candidate.Message.Role == "tool" {
				if _, exists := results[candidate.Message.ToolCallID]; !exists {
					results[candidate.Message.ToolCallID] = candidate
				}
			}
		}
		for _, call := range current.Message.Content {
			if call.Type != "tool_call" {
				continue
			}
			result, exists := results[call.ID]
			if !exists {
				result = session.ContextMessage{EntryID: current.EntryID, Message: agent.Message{
					Role: "tool", ToolCallID: call.ID, IsError: true,
					Content: []agent.Block{{Type: "text", Text: "Tool result unavailable: history ends before this call completed."}},
				}}
			}
			ordered = append(ordered, result)
		}
		for ; i < end; i++ {
			if messages[i].Message.Role != "tool" {
				ordered = append(ordered, messages[i])
			}
		}
	}
	return ordered
}

func systemSections(raw json.RawMessage) ([]agent.Block, error) {
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if start, err := decoder.Token(); err != nil || start != json.Delim('{') {
		return nil, fmt.Errorf("system sections must be a JSON object")
	}
	var sections []agent.Block
	for decoder.More() {
		if _, err := decoder.Token(); err != nil {
			return nil, err
		}
		var section *string
		if err := decoder.Decode(&section); err != nil {
			return nil, err
		}
		if section != nil {
			sections = append(sections, agent.Block{Type: "text", Text: *section})
		}
	}
	return sections, nil
}
