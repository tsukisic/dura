package inspect

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

type Report struct {
	Version       int             `json:"version"`
	SchemaVersion int             `json:"schemaVersion"`
	SessionID     string          `json:"sessionId"`
	TraceIDs      []string        `json:"traceIds"`
	Conversations []*Conversation `json:"conversations"`
	Gateway       []GatewayTrace  `json:"gateway,omitempty"`
	Warnings      []string        `json:"warnings,omitempty"`
}

type Conversation struct {
	ID          string             `json:"id"`
	ParentID    string             `json:"parentId,omitempty"`
	OwnerTaskID durable.TaskID     `json:"ownerTaskId,omitempty"`
	Kind        string             `json:"kind"`
	Status      string             `json:"status"`
	HeadEntryID string             `json:"headEntryId"`
	Entries     []transcript.Entry `json:"entries"`
	Turns       []Turn             `json:"turns"`
	Tools       []*Tool            `json:"tools"`
	Events      []trace.Event      `json:"events"`
}

type Turn struct {
	Key           string                   `json:"key"`
	GenerationID  durable.TaskID           `json:"generationId"`
	Status        durable.SubmissionStatus `json:"status"`
	UserEntryID   string                   `json:"userEntryId,omitempty"`
	AnswerEntryID string                   `json:"answerEntryId,omitempty"`
	Error         string                   `json:"error,omitempty"`
	DurationMS    *int64                   `json:"durationMs,omitempty"`
}

type Tool struct {
	durablesession.InspectedTool
	Events []trace.Event `json:"events"`
}

func Build(ctx context.Context, path, tracePath string) (*Report, error) {
	view, err := durablesession.ReadInspectionSnapshot(ctx, path)
	if err != nil {
		return nil, err
	}
	report := &Report{Version: 1, SchemaVersion: view.SchemaVersion, SessionID: view.SessionID}
	conversations := make(map[string]*Conversation, len(view.Conversations))
	times := make(map[string]map[string]time.Time, len(view.Conversations))
	slices.SortStableFunc(view.Conversations, func(a, b durable.Conversation) int {
		return cmp.Compare(a.CreatedAt, b.CreatedAt)
	})
	for _, conv := range view.Conversations {
		node := &Conversation{
			ID: conv.ID, ParentID: conv.ParentID, OwnerTaskID: conv.OwnerTaskID,
			Kind: conv.Kind, Status: conv.Status, HeadEntryID: conv.HeadEntryID, Entries: view.Entries[conv.ID],
		}
		conversations[node.ID] = node
		report.Conversations = append(report.Conversations, node)
		entryTimes := make(map[string]time.Time, len(node.Entries))
		for _, entry := range node.Entries {
			entryTimes[entry.ID] = entry.Time
		}
		times[node.ID] = entryTimes
	}
	for _, sub := range view.Submissions {
		if !sub.IsPrimary {
			continue
		}
		node := conversations[sub.ConversationID]
		if node == nil {
			return nil, fmt.Errorf("submission %d has unknown conversation %q", sub.ID, sub.ConversationID)
		}
		turn := Turn{
			Key: sub.TurnKey, GenerationID: sub.GenerationID, Status: sub.Status,
			UserEntryID: sub.UserEntryID, AnswerEntryID: sub.AnswerEntryID, Error: sub.Error,
		}
		t := times[node.ID]
		start, end := t[sub.UserEntryID], t[sub.AnswerEntryID]
		if !start.IsZero() && !end.IsZero() && !end.Before(start) {
			duration := end.Sub(start).Milliseconds()
			turn.DurationMS = &duration
		}
		node.Turns = append(node.Turns, turn)
	}
	tools := make(map[int64]*Tool, len(view.Tools))
	for _, tool := range view.Tools {
		detail := &Tool{InspectedTool: tool}
		node := conversations[tool.ConversationID]
		if node == nil {
			return nil, fmt.Errorf("tool task %d has unknown conversation %q", tool.TaskID, tool.ConversationID)
		}
		node.Tools = append(node.Tools, detail)
		tools[int64(tool.TaskID)] = detail
	}

	var seen = make(map[string]bool)
	addTraceID := func(id string) {
		if id != "" && !seen[id] {
			report.TraceIDs = append(report.TraceIDs, id)
			seen[id] = true
		}
	}
	addTraceID(view.TraceID)
	if tracePath == "" {
		report.Warnings = append(report.Warnings, "未提供 trace 文件，执行耗时、交互审批和网关请求记录可能缺失。")
		return report, nil
	}
	if view.SessionID == "" {
		return report, nil
	}
	events, err := trace.ReadFileContext(ctx, tracePath, trace.Filter{SessionID: view.SessionID})
	if err != nil {
		return nil, fmt.Errorf("读取执行 trace: %w", err)
	}
	for _, ev := range events {
		node := conversations[ev.ConversationID]
		if node == nil {
			continue
		}
		addTraceID(ev.TraceID)
		if tool := tools[ev.TaskID]; tool != nil && tool.ConversationID == ev.ConversationID && tool.StepID == ev.StepID {
			tool.Events = append(tool.Events, ev)
		} else {
			node.Events = append(node.Events, ev)
		}
	}
	if len(events) == 0 {
		report.Warnings = append(report.Warnings, "trace 文件中没有当前会话的执行记录。")
	}
	return report, nil
}

type GatewayTrace struct {
	TraceID  string           `json:"traceId"`
	Detail   json.RawMessage  `json:"detail,omitempty"`
	Error    string           `json:"error,omitempty"`
	Requests []gatewayRequest `json:"-"`
}

type gatewayRequest struct {
	ID         string `json:"id"`
	Kind       string `json:"kind"`
	Capability string `json:"capability"`
	Status     string `json:"status"`
}
