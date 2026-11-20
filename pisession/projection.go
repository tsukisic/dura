package pisession

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/session"
)

func project(base record, obj fields) (session.Entry, error) {
	e := session.Entry{
		ID: base.ID, ParentID: base.ParentID, Time: base.Timestamp,
		ToolState: obj["gopiToolState"], ToolPreview: obj["gopiToolPreview"],
	}
	if value := obj["gopiModel"]; len(value) > 0 {
		if err := json.Unmarshal(value, &e.Model); err != nil {
			return e, err
		}
	}
	switch base.Type {
	case "message":
		var message struct {
			Role          string
			Content       json.RawMessage
			ToolCallID    string
			IsError       bool
			Provider      string
			Model         string
			ResponseModel string
			Usage         json.RawMessage
			StopReason    string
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
		e.Type, e.StopReason = session.EntryMessage, message.StopReason
		actual := message.ResponseModel
		if actual == "" {
			actual = message.Model
		}
		if err := readUsage(&e, message.Usage, message.Provider, actual); err != nil {
			return e, err
		}
		e.Message = &agent.Message{
			Role: message.Role, Content: content, ToolCallID: message.ToolCallID, IsError: message.IsError,
		}
	case "compaction":
		e.Type = session.EntryCompaction
		if err := readUsage(&e, obj["usage"], "", ""); err != nil {
			return e, err
		}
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
		if err := readUsage(&e, obj["usage"], "", ""); err != nil {
			return e, err
		}
		e.Type, e.BranchSummary = session.EntryBranchSummary, summary
	case "usage":
		e.Type = session.EntryBranch
		if err := readUsage(&e, obj["usage"], stringField(obj, "provider"), stringField(obj, "model")); err != nil {
			return e, err
		}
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
	if raw := obj["gopiModelUsage"]; len(raw) > 0 {
		if err := json.Unmarshal(raw, &e.ModelUsage); err != nil {
			return e, err
		}
	}
	return e, nil
}

func stringField(obj fields, key string) string {
	var value string
	_ = json.Unmarshal(obj[key], &value)
	return value
}

type modelSelection struct {
	model string
	level provider.ThinkingLevel
}

func (m modelSelection) selector() string {
	if m.model == "" || m.level == provider.ThinkingDefault {
		return m.model
	}
	return m.model + ":" + string(m.level)
}

func projectModel(base record, obj fields, selector string, selection modelSelection) (modelSelection, error) {
	if selector != "" {
		if separator := strings.LastIndexByte(selector, ':'); separator >= 0 {
			if level, err := provider.ParseThinkingLevel(selector[separator+1:]); err == nil {
				return modelSelection{model: selector[:separator], level: level}, nil
			}
		}
		return modelSelection{model: selector}, nil
	}
	switch base.Type {
	case "model_change", "message":
		data := obj
		if base.Type == "message" {
			fields, err := parseFields(obj["message"])
			if err != nil {
				return selection, err
			}
			if string(fields["role"]) != `"assistant"` {
				return selection, nil
			}
			data = fields
		}
		var name, vendor string
		model := data["modelId"]
		if base.Type == "message" {
			model = data["model"]
		}
		if len(model) == 0 || len(data["provider"]) == 0 {
			return selection, nil
		}
		if err := errors.Join(json.Unmarshal(model, &name), json.Unmarshal(data["provider"], &vendor)); err != nil {
			return selection, err
		}
		if name != "" && name != "unknown" && vendor != "" && vendor != "unknown" {
			selection.model = vendor + "/" + name
		}
	case "thinking_level_change":
		var value string
		if err := json.Unmarshal(obj["thinkingLevel"], &value); err != nil {
			return selection, err
		}
		if level, err := provider.ParseThinkingLevel(value); err == nil {
			selection.level = level
		}
	}
	return selection, nil
}

func readUsage(entry *session.Entry, raw json.RawMessage, provider, model string) error {
	var usage *struct {
		agent.Usage
		Cost struct {
			Total             *float64
			TotalFromProvider bool
		}
	}
	if len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, &usage); err != nil || usage == nil {
		return err
	}
	entry.Usage = &usage.Usage
	cost := usage.Cost.Total
	// Pi has historically used zero for both unpriced and free requests.
	if cost != nil && (*cost < 0 || (*cost == 0 && !usage.Cost.TotalFromProvider)) {
		cost = nil
	}
	if model == "unknown" {
		model = ""
	}
	if provider == "unknown" {
		provider = ""
	}
	if cost != nil || usage.Usage != (agent.Usage{}) {
		entry.ModelUsage = []agent.ModelUsage{{Provider: provider, Model: model, Tokens: usage.Usage, CostUSD: cost}}
	}
	return nil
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
