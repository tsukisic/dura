package sandbox

import (
	"context"
	"encoding/json"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/durable"
)

// NewTools builds stage-converged coding tools backed by a DockerBackend.
// Write tools ("bash", "write", "edit") automatically use ReplayContained when
// all four runtime evidences hold, and fall back to ReplayUnsafe otherwise.
func NewTools(backend *DockerBackend, mode codingtools.Mode) ([]agent.Tool, error) {
	names, err := codingtools.ToolNames(mode)
	if err != nil {
		return nil, err
	}
	base, err := codingtools.NewWithBackend(backend, names)
	if err != nil {
		return nil, err
	}
	return WrapContained(base, backend.cfg.Workspace, backend.EnsureStopped, backend.ContainedEligible()), nil
}

// WrapContained wraps write tools with ReplayContained recovery hooks when eligible.
func WrapContained(tools []agent.Tool, ws *WorkspaceHandle, ensureStopped func(context.Context, string) error, eligible bool) []agent.Tool {
	if !eligible || ws == nil {
		return tools
	}
	recovery := &durable.ToolRecovery{
		Prepare: func(ctx context.Context, _ string) (string, error) {
			return ws.Snapshot(ctx)
		},
		Recover: func(ctx context.Context, intent durable.ToolIntent) error {
			if ensureStopped != nil {
				if err := ensureStopped(ctx, intent.ID); err != nil {
					return err
				}
			}
			return ws.Restore(ctx, intent.SnapshotRef)
		},
		Cleanup: func(_ context.Context, snapshotRef string) {
			ws.CleanupSnapshot(snapshotRef)
		},
	}
	wrapped := make([]agent.Tool, len(tools))
	for i, t := range tools {
		switch t.Spec().Name {
		case "bash", "write", "edit":
			wrapped[i] = containedTool{inner: t, recovery: recovery}
		default:
			wrapped[i] = t
		}
	}
	return wrapped
}

type containedTool struct {
	inner    agent.Tool
	recovery *durable.ToolRecovery
}

func (t containedTool) Spec() agent.ToolSpec {
	spec := t.inner.Spec()
	spec.ExecutionMode = agent.ToolExecutionSequential
	return spec
}

func (t containedTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayContained }

func (t containedTool) ToolRecovery() *durable.ToolRecovery { return t.recovery }

func (t containedTool) DurableToolVersion() string {
	if v, ok := t.inner.(interface{ DurableToolVersion() string }); ok {
		return v.DurableToolVersion()
	}
	return "2/contained"
}

func (t containedTool) Execute(ctx context.Context, args json.RawMessage, update func(string)) ([]agent.Block, error) {
	return t.inner.Execute(ctx, args, update)
}
