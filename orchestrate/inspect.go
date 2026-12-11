package orchestrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
)

// AgentInspection combines root tree metadata with lock-free WAL snapshot telemetry
// from the subagent's conversation in the root SQLite database.
type AgentInspection struct {
	ID          string   `json:"id"`
	ParentID    string   `json:"parent_id,omitempty"`
	Depth       int      `json:"depth"`
	Mode        string   `json:"mode"`
	WorkDir     string   `json:"work_dir"`
	Running     bool     `json:"running"`
	Cancelled   bool     `json:"cancelled"`
	ActiveTurn  int      `json:"active_turn"`
	LastTurn    int      `json:"last_turn"`
	LastStatus  string   `json:"last_status,omitempty"`
	LastSummary string   `json:"last_summary,omitempty"`
	LastError   string   `json:"last_error,omitempty"`
	Phase       string   `json:"phase,omitempty"`
	EntryCount  int      `json:"entry_count"`
	ToolCalls   int      `json:"tool_calls"`
	ActiveTools []string `json:"active_tools,omitempty"`
}

// Inspect reads the subagent tree attached to this TreeManager.
func (m *TreeManager) Inspect(ctx context.Context, filterID string) ([]AgentInspection, error) {
	return m.inspectSession(ctx, m.session(), filterID)
}

func (m *TreeManager) inspectSession(ctx context.Context, root *durablesession.Session, filterID string) ([]AgentInspection, error) {
	if root == nil {
		return nil, errors.New("orchestrate: tree manager not attached to a root session")
	}
	if rootPath := root.Path(); rootPath != "" {
		return InspectTree(ctx, rootPath, filterID)
	}
	var state SubagentTreeState
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		state, err = readTreeStateTx(tx)
		return err
	}); err != nil {
		return nil, err
	}
	return inspectState(ctx, "", state, filterID)
}

// InspectTree reads the subagent tree from rootPath and each child conversation's
// live progress purely via read-only WAL snapshots (zero owner lock contention).
func InspectTree(ctx context.Context, rootPath, filterID string) ([]AgentInspection, error) {
	if strings.TrimSpace(rootPath) == "" {
		return nil, errors.New("orchestrate: session database path is required")
	}
	var state SubagentTreeState
	err := durable.ReadSnapshotWithTasks(ctx, rootPath, func(
		document func(durable.DocumentDefinition) (durable.Document, error),
		_ func(durable.TaskID) (durable.Task, error),
	) error {
		var err error
		state, err = readTreeState(document)
		return err
	})
	if err != nil {
		return nil, err
	}
	return inspectState(ctx, rootPath, state, filterID)
}

func inspectState(ctx context.Context, rootPath string, state SubagentTreeState, filterID string) ([]AgentInspection, error) {
	filterID = strings.TrimSpace(filterID)
	var records []SubagentRecord
	if filterID != "" {
		rec, ok := state.Agents[filterID]
		if !ok {
			return nil, fmt.Errorf("orchestrate: subagent %q not found", filterID)
		}
		records = append(records, rec)
	} else {
		for _, rec := range state.Agents {
			records = append(records, rec)
		}
		slices.SortFunc(records, func(a, b SubagentRecord) int {
			if a.Depth != b.Depth {
				return a.Depth - b.Depth
			}
			if !a.CreatedAt.Equal(b.CreatedAt) {
				if a.CreatedAt.Before(b.CreatedAt) {
					return -1
				}
				return 1
			}
			return strings.Compare(a.ID, b.ID)
		})
	}

	out := make([]AgentInspection, 0, len(records))
	for _, rec := range records {
		item := AgentInspection{
			ID:          rec.ID,
			ParentID:    rec.ParentID,
			Depth:       rec.Depth,
			Mode:        rec.Mode,
			WorkDir:     rec.WorkDir,
			Running:     rec.Running,
			Cancelled:   rec.Cancelled,
			ActiveTurn:  rec.ActiveTurn,
			LastTurn:    rec.LastTurn,
			LastStatus:  rec.LastStatus,
			LastSummary: rec.LastSummary,
			LastError:   rec.LastError,
		}
		if rootPath != "" {
			snap, err := durablesession.InspectConversationSnapshot(ctx, rootPath, rec.ID)
			if err == nil {
				item.EntryCount = snap.EntryCount
				item.ToolCalls = snap.ToolCalls
				item.ActiveTools = snap.ActiveTools
				if snap.ActivePhase != "" {
					item.Phase = snap.ActivePhase
				} else if rec.Running {
					item.Phase = "running"
				} else {
					item.Phase = "idle"
				}
			} else if rec.Running {
				item.Phase = "running"
			} else {
				item.Phase = "idle"
			}
		} else if rec.Running {
			item.Phase = "running"
		} else {
			item.Phase = "idle"
		}
		out = append(out, item)
	}
	return out, nil
}

// FormatTree renders a human-readable summary of the subagent tree for CLI /agents and `dura agents`.
func FormatTree(w io.Writer, agents []AgentInspection) error {
	if len(agents) == 0 {
		_, err := fmt.Fprintln(w, "no subagents recorded in this session")
		return err
	}
	for _, a := range agents {
		indent := strings.Repeat("  ", max(0, a.Depth-1))
		state := a.LastStatus
		if a.Running {
			state = "running"
		} else if a.Cancelled && state == "" {
			state = "canceled"
		} else if state == "" {
			state = "idle"
		}
		parent := a.ParentID
		if parent == "" {
			parent = "root"
		}
		parts := []string{
			fmt.Sprintf("%s%s", indent, a.ID),
			fmt.Sprintf("parent=%s", parent),
			fmt.Sprintf("depth=%d", a.Depth),
			fmt.Sprintf("mode=%s", a.Mode),
			fmt.Sprintf("state=%s", state),
			fmt.Sprintf("turn=%d/%d", a.LastTurn, max(a.ActiveTurn, a.LastTurn)),
		}
		if a.Phase != "" {
			parts = append(parts, "phase="+a.Phase)
		}
		parts = append(parts, fmt.Sprintf("tools=%d", a.ToolCalls))
		if len(a.ActiveTools) > 0 {
			parts = append(parts, "active_tools="+strings.Join(a.ActiveTools, ","))
		}
		if a.Cancelled {
			parts = append(parts, "cancelled=true")
		}
		if a.LastError != "" {
			parts = append(parts, fmt.Sprintf("err=%q", truncateSummary(a.LastError, 120)))
		}
		if _, err := fmt.Fprintln(w, strings.Join(parts, " ")); err != nil {
			return err
		}
	}
	return nil
}
