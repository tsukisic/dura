package pisession

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/session"
)

func encodeArchive(writer io.Writer, archive Archive) error {
	h := maps.Clone(archive.Metadata)
	if h == nil {
		h = make(fields)
	}
	if err := setFields(h, map[string]any{
		"type": "session", "version": version, "id": archive.ID, "cwd": archive.CWD, "timestamp": archive.Timestamp,
	}); err != nil {
		return err
	}
	enc := json.NewEncoder(writer)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(h); err != nil {
		return err
	}
	indices := make(map[string]int, len(archive.Entries))
	for i, entry := range archive.Entries {
		if err := validateLink(entry.ID, entry.ParentID, indices); err != nil {
			return err
		}
		obj, err := encodeRecord(entry, archive.Records[entry.ID], archive.Entries[:i], indices)
		if err != nil {
			return fmt.Errorf("encode Pi session entry %q: %w", entry.ID, err)
		}
		if err := enc.Encode(obj); err != nil {
			return err
		}
		indices[entry.ID] = i
	}
	return nil
}

func setFields(obj fields, value map[string]any) error {
	for key, value := range value {
		if err := put(obj, key, value); err != nil {
			return err
		}
	}
	return nil
}

func encodeRecord(entry session.Entry, original json.RawMessage, prior []session.Entry, indices map[string]int) (fields, error) {
	if entry.Time.IsZero() {
		return nil, errors.New("missing timestamp")
	}
	obj := make(fields)
	var base record
	var originalEntry session.Entry
	if len(original) > 0 {
		var err error
		obj, err = parseFields(original)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(original, &base); err != nil {
			return nil, err
		}
		originalEntry, err = project(base, obj)
		if err != nil {
			return nil, err
		}
	}
	var parent any
	if entry.ParentID != "" {
		parent = entry.ParentID
	}
	if err := setFields(obj, map[string]any{"id": entry.ID, "parentId": parent, "timestamp": entry.Time}); err != nil {
		return nil, err
	}

	if len(entry.ToolState) > 0 {
		obj["gopiToolState"] = entry.ToolState
	} else {
		delete(obj, "gopiToolState")
	}
	if len(entry.ToolPreview) > 0 {
		obj["gopiToolPreview"] = entry.ToolPreview
	} else {
		delete(obj, "gopiToolPreview")
	}
	if entry.Model != "" && (len(original) == 0 || originalEntry.Model != "") {
		if err := put(obj, "gopiModel", entry.Model); err != nil {
			return nil, err
		}
	}
	if !reflect.DeepEqual(entry.ModelUsage, originalEntry.ModelUsage) {
		if len(entry.ModelUsage) > 0 {
			if err := put(obj, "gopiModelUsage", entry.ModelUsage); err != nil {
				return nil, err
			}
		} else {
			delete(obj, "gopiModelUsage")
		}
	}

	switch entry.Type {
	case session.EntryMessage:
		if entry.Message == nil {
			return nil, errors.New("entry message is missing")
		}
		if originalEntry.Type == entry.Type && reflect.DeepEqual(originalEntry.Message, entry.Message) &&
			reflect.DeepEqual(originalEntry.Usage, entry.Usage) && originalEntry.StopReason == entry.StopReason &&
			reflect.DeepEqual(originalEntry.ModelUsage, entry.ModelUsage) {
			return obj, nil
		}
		return obj, encodeMessage(obj, entry, originalEntry, prior, indices)
	case session.EntryCompaction:
		if entry.Compaction == nil || entry.Compaction.Summary == "" {
			return nil, errors.New("compaction summary is missing")
		}
		anchor := entry.Compaction.FirstKeptID
		if anchor == "" {
			anchor = entry.ID
		} else if _, err := usableAnchor(entry, prior, indices); err != nil {
			return nil, err
		}
		if originalEntry.Compaction != nil {
			originalEntry.ID, originalEntry.ParentID = entry.ID, entry.ParentID
			originalAnchor, err := usableAnchor(originalEntry, prior, indices)
			if err == nil && originalAnchor == entry.Compaction.FirstKeptID {
				anchor = originalEntry.Compaction.FirstKeptID
			}
		}
		if _, ok := obj["tokensBefore"]; !ok {
			obj["tokensBefore"] = json.RawMessage("0")
		}
		if err := updateUsage(obj, entry, originalEntry); err != nil {
			return nil, err
		}
		return obj, setFields(obj, map[string]any{
			"type": "compaction", "summary": entry.Compaction.Summary, "firstKeptEntryId": anchor,
		})
	case session.EntryBranch:
		if originalEntry.Type == entry.Type {
			return obj, nil
		}
		return obj, setFields(obj, map[string]any{"type": "custom", "customType": "gopi.branch"})
	case session.EntryBranchSummary:
		if entry.BranchSummary == nil || entry.BranchSummary.Summary == "" {
			return nil, errors.New("branch summary is missing")
		}
		if err := setFields(obj, map[string]any{
			"type": "branch_summary", "summary": entry.BranchSummary.Summary, "fromId": entry.BranchSummary.FromID,
		}); err != nil {
			return nil, err
		}
		return obj, updateUsage(obj, entry, originalEntry)
	default:
		return nil, fmt.Errorf("unsupported GoPi entry type %q", entry.Type)
	}
}

func encodeMessage(obj fields, entry, original session.Entry, prior []session.Entry, indices map[string]int) error {
	msg := make(fields)
	if raw := obj["message"]; len(raw) > 0 {
		var err error
		msg, err = parseFields(raw)
		if err != nil {
			return err
		}
	}
	role := entry.Message.Role
	if role == "tool" {
		role = "toolResult"
	}
	if original.Message != nil && original.Message.Role == entry.Message.Role && len(msg["role"]) > 0 {
		if err := json.Unmarshal(msg["role"], &role); err != nil {
			return err
		}
	}
	if _, ok := msg["timestamp"]; !ok {
		if err := put(msg, "timestamp", entry.Time.UnixMilli()); err != nil {
			return err
		}
	}

	if role == session.BashRole {
		record, ok := session.DecodeBash(*entry.Message)
		if !ok {
			return errors.New("invalid bash execution record")
		}
		delete(msg, "content")
		delete(msg, "exitCode")
		delete(msg, "fullOutputPath")
		delete(msg, "excludeFromContext")
		data := map[string]any{"command": record.Command, "output": record.Output, "cancelled": record.Cancelled, "truncated": record.Truncated}
		if record.ExitCode != nil {
			data["exitCode"] = *record.ExitCode
		}
		if record.FullOutputPath != "" {
			data["fullOutputPath"] = record.FullOutputPath
		}
		if record.ExcludeFromContext {
			data["excludeFromContext"] = true
		}
		if err := setFields(msg, data); err != nil {
			return err
		}
	} else if original.Message == nil || !reflect.DeepEqual(original.Message.Content, entry.Message.Content) || len(msg["content"]) == 0 {
		content, err := encodeContent(entry.Message.Content)
		if err != nil {
			return err
		}
		msg["content"] = content
	}
	if err := put(msg, "role", role); err != nil {
		return err
	}
	if role == "toolResult" {
		name := toolName(entry, prior, indices)
		if len(msg["toolName"]) > 0 && original.Message != nil && original.Message.ToolCallID == entry.Message.ToolCallID {
			if err := json.Unmarshal(msg["toolName"], &name); err != nil {
				return err
			}
		}
		if err := setFields(msg, map[string]any{
			"toolCallId": entry.Message.ToolCallID, "isError": entry.Message.IsError, "toolName": name,
		}); err != nil {
			return err
		}
	}
	if role == "assistant" {
		if err := assistantFields(msg, entry, original); err != nil {
			return err
		}
	} else if err := updateUsage(msg, entry, original); err != nil {
		return err
	}
	return setFields(obj, map[string]any{"type": "message", "message": msg})
}

func assistantFields(msg fields, entry, original session.Entry) error {
	for _, key := range []string{"api", "model", "provider"} {
		if len(msg[key]) == 0 {
			msg[key] = json.RawMessage(`"unknown"`)
		}
	}
	if len(entry.ModelUsage) == 1 && !reflect.DeepEqual(entry.ModelUsage, original.ModelUsage) {
		actual := entry.ModelUsage[0]
		if actual.Provider != "" {
			if err := put(msg, "provider", actual.Provider); err != nil {
				return err
			}
		}
		if actual.Model != "" {
			if err := put(msg, "responseModel", actual.Model); err != nil {
				return err
			}
		}
	}
	if entry.StopReason != original.StopReason || len(msg["stopReason"]) == 0 {
		reason := entry.StopReason
		switch strings.ToLower(reason) {
		case "":
			reason = "stop"
		case "tool_use", "tool_calls":
			reason = "toolUse"
		case "max_tokens":
			reason = "length"
		}
		if err := put(msg, "stopReason", reason); err != nil {
			return err
		}
	}
	if len(msg["usage"]) == 0 {
		return encodeUsage(msg, entry.Usage, entry.ModelUsage)
	}
	return updateUsage(msg, entry, original)
}

func updateUsage(obj fields, entry, original session.Entry) error {
	if reflect.DeepEqual(entry.Usage, original.Usage) && reflect.DeepEqual(entry.ModelUsage, original.ModelUsage) {
		return nil
	}
	if entry.Usage == nil && len(entry.ModelUsage) == 0 {
		delete(obj, "usage")
		return nil
	}
	return encodeUsage(obj, entry.Usage, entry.ModelUsage)
}

func encodeUsage(msg fields, counts *agent.Usage, records []agent.ModelUsage) error {
	usage := make(fields)
	if len(msg["usage"]) > 0 {
		var err error
		usage, err = parseFields(msg["usage"])
		if err != nil {
			return err
		}
	}
	if len(usage["cost"]) == 0 {
		var total float64
		for _, record := range records {
			if record.CostUSD != nil {
				total += *record.CostUSD
			}
		}
		if err := put(usage, "cost", map[string]float64{
			"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": total,
		}); err != nil {
			return err
		}
	}
	var counted agent.Usage
	if counts != nil {
		counted = *counts
	} else {
		for _, record := range records {
			counted.Add(record.Tokens)
		}
	}
	if err := setFields(usage, map[string]any{
		"input": counted.Input, "output": counted.Output, "cacheRead": counted.CacheRead, "cacheWrite": counted.CacheWrite,
		"totalTokens": counted.Input + counted.Output + counted.CacheRead + counted.CacheWrite,
	}); err != nil {
		return err
	}
	return put(msg, "usage", usage)
}

func toolName(entry session.Entry, prior []session.Entry, indices map[string]int) string {
	for id := entry.ParentID; id != ""; {
		index, found := indices[id]
		if !found {
			break
		}
		parent := prior[index]
		if parent.Message != nil {
			for _, block := range parent.Message.Content {
				if block.Type == "tool_call" && block.ID == entry.Message.ToolCallID {
					return block.Name
				}
			}
		}
		id = parent.ParentID
	}
	return ""
}

func encodeContent(blocks []agent.Block) (json.RawMessage, error) {
	content := make([]fields, 0, len(blocks))
	for _, block := range blocks {
		obj := make(fields)
		var data map[string]any
		switch block.Type {
		case "text":
			data = map[string]any{"type": "text", "text": block.Text}
			if block.Signature != "" {
				data["textSignature"] = block.Signature
			}
		case "thinking":
			data = map[string]any{"type": "thinking", "thinking": block.Text}
			if block.Signature != "" {
				data["thinkingSignature"] = block.Signature
			}
		case "image":
			data = map[string]any{"type": "image", "data": block.Data, "mimeType": block.MIMEType}
		case "tool_call":
			args := bytes.TrimSpace(block.Arguments)
			if len(args) == 0 {
				args = []byte("{}")
			}
			if args[0] != '{' || !json.Valid(args) {
				return nil, fmt.Errorf("tool call %q must have JSON object arguments", block.ID)
			}
			data = map[string]any{"type": "toolCall", "id": block.ID, "name": block.Name, "arguments": json.RawMessage(args)}
			if block.Signature != "" {
				data["thoughtSignature"] = block.Signature
			}
		default:
			return nil, fmt.Errorf("unsupported GoPi content block %q", block.Type)
		}
		if err := setFields(obj, data); err != nil {
			return nil, err
		}
		content = append(content, obj)
	}
	return json.Marshal(content)
}
