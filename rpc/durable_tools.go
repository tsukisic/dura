package rpc

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/sdk/durabletool"
)

func (s *server) handleDurableTools(req request, line []byte) bool {
	switch req.Type {
	case "abort", "get_tool_tasks", "get_tool_receipt", "signal_tool", "cancel_tool", "abort_pending":
	default:
		return false
	}
	tools := s.durableTools()
	if req.Type == "abort" {
		pending, ok := s.convo.(interface{ HasPending() bool })
		if tools == nil || !ok || s.activeOrBusy() || !pending.HasPending() {
			return false
		}
	}
	if tools == nil {
		s.unavailable(req)
		return true
	}
	switch req.Type {
	case "get_tool_tasks":
		tasks, err := tools.ToolTasks(s.ctx)
		if tasks == nil {
			tasks = []durabletool.ToolReceipt{}
		}
		s.reply(req, object{"tasks": tasks}, err)
	case "abort", "abort_pending":
		s.start(req, false, func(ctx context.Context) (any, error) { return nil, tools.AbortPending(ctx) })
	default:
		s.handleDurableToolTask(req, line, tools)
	}
	return true
}

func (s *server) durableTools() durabletool.DurableTools {
	if workspace, ok := s.convo.(interface {
		DurableTools() durabletool.DurableTools
	}); ok {
		return workspace.DurableTools()
	}
	tools, _ := s.convo.(durabletool.DurableTools)
	return tools
}

func (s *server) handleDurableToolTask(req request, line []byte, tools durabletool.DurableTools) {
	var params struct {
		TaskID durable.TaskID  `json:"taskId"`
		Key    string          `json:"key"`
		Value  json.RawMessage `json:"value"`
	}
	if err := json.Unmarshal(line, &params); err != nil {
		s.reply(req, nil, err)
		return
	}
	if params.TaskID <= 0 {
		s.reply(req, nil, errors.New("a positive taskId is required"))
		return
	}
	switch req.Type {
	case "get_tool_receipt":
		receipt, err := tools.ToolReceipt(s.ctx, params.TaskID)
		s.reply(req, receipt, err)
	case "signal_tool":
		result, err := tools.SignalTool(s.ctx, params.TaskID, params.Key, params.Value)
		s.reply(req, object{"status": result}, err)
	case "cancel_tool":
		s.reply(req, nil, tools.CancelTool(s.ctx, params.TaskID))
	}
}
