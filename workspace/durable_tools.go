package workspace

import (
	"context"
	"encoding/json"

	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/sdk/durabletool"
)

type workspaceDurableTools struct{ workspace *Workspace }

// DurableTools returns the tool controls when the selected session is durable.
// A retained handle follows the workspace across session switches.
func (w *Workspace) DurableTools() durabletool.DurableTools {
	if selectedDurableTools(w.selected()) != nil {
		return workspaceDurableTools{workspace: w}
	}
	return nil
}

func selectedDurableTools(current backend) durabletool.DurableTools {
	if provider, ok := current.(interface {
		DurableTools() durabletool.DurableTools
	}); ok {
		return provider.DurableTools()
	}
	return nil
}

func (w workspaceDurableTools) ToolTasks(ctx context.Context) ([]durabletool.ToolReceipt, error) {
	if current := selectedDurableTools(w.workspace.selected()); current != nil {
		return current.ToolTasks(ctx)
	}
	return nil, durabletool.ErrDurableToolRequiresSession
}

func (w workspaceDurableTools) ToolReceipt(ctx context.Context, id durable.TaskID) (durabletool.ToolReceipt, error) {
	if current := selectedDurableTools(w.workspace.selected()); current != nil {
		return current.ToolReceipt(ctx, id)
	}
	return durabletool.ToolReceipt{}, durabletool.ErrDurableToolRequiresSession
}

func (w workspaceDurableTools) SignalTool(ctx context.Context, id durable.TaskID, key string, value json.RawMessage) (durable.SignalResult, error) {
	if current := selectedDurableTools(w.workspace.selected()); current != nil {
		return current.SignalTool(ctx, id, key, value)
	}
	return "", durabletool.ErrDurableToolRequiresSession
}

func (w workspaceDurableTools) CancelTool(ctx context.Context, id durable.TaskID) error {
	if current := selectedDurableTools(w.workspace.selected()); current != nil {
		return current.CancelTool(ctx, id)
	}
	return durabletool.ErrDurableToolRequiresSession
}

func (w workspaceDurableTools) AbortPending(ctx context.Context) error {
	return w.workspace.perform(ctx, func(ctx context.Context, current backend) error {
		if tools := selectedDurableTools(current); tools != nil {
			return tools.AbortPending(ctx)
		}
		return durabletool.ErrDurableToolRequiresSession
	})
}
