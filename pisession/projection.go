package pisession

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/session"
)

func project(base record, obj fields) (session.Entry, error) {
	e := session.Entry{
		ID: base.ID, ParentID: base.ParentID, Time: base.Timestamp,
		ToolState: obj["gopiToolState"], ToolPreview: obj["gopiToolPreview"],
	}
	switch base.Type {
	case "message":
		var message struct {
			Role       string
			Content    json.RawMessage
			ToolCallID string
			IsError    bool
			Usage      *agent.Usage
			StopReason string
		}
		if err := json.Unmarshal(obj["message"], &message); err != nil {
			return e, err
		}
		switch message.Role {
		case session.BashRole:
			var bash session.BashRecord
			if err := json.Unmarshal(obj["message"], &bash); err != nil {
				return e, err
			}
			recorded := bash.Message()
			e.Type, e.Message = session.EntryMessage, &recorded
			return e, nil
		case "toolResult":
			message.Role = "tool"
		case "custom", "branchSummary", "compactionSummary":
			message.Role = "user"
		case "":
			return e, errors.New("message role is missing")
		}
		content, err := decodeContent(message.Content)
		if err != nil {
			return e, err
		}
		e.Type, e.Usage, e.StopReason = session.EntryMessage, message.Usage, message.StopReason
		e.Message = &agent.Message{
			Role: message.Role, Content: content, ToolCallID: message.ToolCallID, IsError: message.IsError,
		}
	case "compaction":
		e.Type = session.EntryCompaction
		e.Compaction = &session.Compaction{}
		if err := json.Unmarshal(obj["summary"], &e.Compaction.Summary); err != nil {
			return e, err
		}
		if err := json.Unmarshal(obj["firstKeptEntryId"], &e.Compaction.FirstKeptID); err != nil {
			return e, err
		}
		if e.Compaction.Summary == "" || e.Compaction.FirstKeptID == "" {
			return e, errors.New("compaction requires a summary and firstKeptEntryId")
		}
	case "branch_summary":
		summary := new(session.BranchSummary)
		if err := json.Unmarshal(obj["summary"], &summary.Summary); err != nil {
			return e, err
		}
		if summary.Summary == "" {
			return e, errors.New("branch summary is missing")
		}
		if from := obj["fromId"]; len(from) > 0 {
			if err := json.Unmarshal(from, &summary.FromID); err != nil {
				return e, err
			}
		}
		if usage := obj["usage"]; len(usage) > 0 {
			if err := json.Unmarshal(usage, &e.Usage); err != nil {
				return e, err
			}
		}
		e.Type, e.BranchSummary = session.EntryBranchSummary, summary
	case "custom_message":
		blocks, err := decodeContent(obj["content"])
		if err != nil {
			return e, err
		}
		e.Type = session.EntryMessage
		e.Message = &agent.Message{Role: "user", Content: blocks}
	default:
		// Metadata-only records retain their ID, parent and append position.
		e.Type = session.EntryBranch
	}
	return e, nil
}

func decodeContent(raw json.RawMessage) ([]agent.Block, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	if raw[0] == '"' {
		var text string
		err := json.Unmarshal(raw, &text)
		return []agent.Block{{Type: "text", Text: text}}, err
	}
	var content []struct {
		agent.Block
		Thinking          string
		TextSignature     string
		ThinkingSignature string
		ThoughtSignature  string
	}
	if err := json.Unmarshal(raw, &content); err != nil {
		return nil, err
	}
	blocks := make([]agent.Block, 0, len(content))
	for _, item := range content {
		b := item.Block
		switch b.Type {
		case "text":
			b.Signature = item.TextSignature
		case "thinking":
			b.Text, b.Signature = item.Thinking, item.ThinkingSignature
		case "toolCall":
			b.Type, b.Signature = "tool_call", item.ThoughtSignature
		case "image":
		default:
			continue
		}
		blocks = append(blocks, b)
	}
	return blocks, nil
}

// usableAnchor maps Pi's raw ancestry anchor onto a GoPi context entry.
// Pi's retain-none self-reference maps to GoPi's empty anchor.
func usableAnchor(entry session.Entry, prior []session.Entry, indices map[string]int) (string, error) {
	anchor := entry.Compaction.FirstKeptID
	if anchor == "" || anchor == entry.ID {
		return "", nil
	}
	var branch []session.Entry
	target := -1
	for id := entry.ParentID; id != ""; {
		pos, found := indices[id]
		if !found {
			break
		}
		item := prior[pos]
		if id == anchor {
			target = pos
		}
		branch = append(branch, item)
		id = item.ParentID
	}
	if target < 0 {
		return "", fmt.Errorf("compaction anchor %q is outside entry %q's branch", anchor, entry.ID)
	}
	slices.Reverse(branch)
	var visible []string
	for _, item := range branch {
		switch item.Type {
		case session.EntryMessage, session.EntryBranchSummary:
			visible = append(visible, item.ID)
		case session.EntryCompaction:
			cut := len(visible)
			if item.Compaction.FirstKeptID != "" {
				cut = slices.Index(visible, item.Compaction.FirstKeptID)
			}
			projected := []string{item.ID}
			if cut >= 0 {
				projected = append(projected, visible[cut:]...)
			}
			visible = projected
		}
	}
	if slices.Contains(visible, anchor) {
		return anchor, nil
	}
	for _, id := range visible {
		if indices[id] >= target {
			return id, nil
		}
	}
	return "", nil
}
