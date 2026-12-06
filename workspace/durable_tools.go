package workspace

import (
	"context"
	"encoding/json"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type workspaceDurableTools struct{ workspace *Workspace }

// DurableTools returns the tool controls for the durable workspace.
// A retained handle follows the workspace across session switches.
func (w *Workspace) DurableTools() durabletool.DurableTools {
	return workspaceDurableTools{workspace: w}
}

func (w workspaceDurableTools) ToolTasks(ctx context.Context) ([]durabletool.ToolReceipt, error) {
	return w.workspace.selected().DurableTools().ToolTasks(ctx)
}

func (w workspaceDurableTools) ToolReceipt(ctx context.Context, id durable.TaskID) (durabletool.ToolReceipt, error) {
	return w.workspace.selected().DurableTools().ToolReceipt(ctx, id)
}

func (w workspaceDurableTools) SignalTool(ctx context.Context, id durable.TaskID, key string, value json.RawMessage) (durable.SignalResult, error) {
	return w.workspace.selected().DurableTools().SignalTool(ctx, id, key, value)
}

func (w workspaceDurableTools) CancelTool(ctx context.Context, id durable.TaskID) error {
	return w.workspace.selected().DurableTools().CancelTool(ctx, id)
}

func (w workspaceDurableTools) AbortPending(ctx context.Context) error {
	return w.workspace.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
		return current.DurableTools().AbortPending(ctx)
	})
}
