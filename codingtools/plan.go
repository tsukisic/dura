package codingtools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

// UpdatePlanToolName is the shared tool name for reporting task plan updates.
const UpdatePlanToolName = "update_plan"

const updatePlanParameters = `{
  "type": "object",
  "properties": {
    "entries": {
      "type": "array",
      "description": "Ordered plan steps; an empty list clears the plan.",
      "items": {
        "type": "object",
        "properties": {
          "content": {"type": "string", "description": "One-line step description"},
          "priority": {"type": "string", "enum": ["high", "medium", "low"], "description": "Step priority (default: medium)"},
          "status": {"type": "string", "enum": ["pending", "in_progress", "completed"], "description": "Step status"}
        },
        "required": ["content", "status"],
        "additionalProperties": false
      }
    },
    "clear": {"type": "boolean", "description": "Remove the current plan"}
  },
  "additionalProperties": false
}`

var (
	validPlanPriorities = []string{"high", "medium", "low"}
	validPlanStatuses   = []string{"pending", "in_progress", "completed"}
)

type planEntryArg struct {
	Content  string `json:"content"`
	Priority string `json:"priority"`
	Status   string `json:"status"`
}

type updatePlanArgs struct {
	Entries []planEntryArg `json:"entries"`
	Clear   bool           `json:"clear"`
}

// updatePlanTool reports the plan the session is following so hosts can render
// it as a structured plan update instead of plain chat text.
type updatePlanTool struct{}

var _ agent.ReplaySafeTool = updatePlanTool{}

// NewUpdatePlanTool returns the shared, replay-safe update_plan tool.
func NewUpdatePlanTool() agent.Tool {
	return updatePlanTool{}
}

func (updatePlanTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        UpdatePlanToolName,
		Description: "Report the current task plan. Call it whenever the plan changes; send an empty list or clear=true to remove it.",
		Parameters:  json.RawMessage(updatePlanParameters),
	}
}

// ReplaySafe keeps a repeated plan report harmless after an interrupted attempt.
func (updatePlanTool) ReplaySafe() bool { return true }

// DurableToolVersion identifies the update_plan tool contract version.
func (updatePlanTool) DurableToolVersion() string { return "1/update_plan" }

func (updatePlanTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	args, err := validateObjectArgs(ctx, args)
	if err != nil {
		return nil, fmt.Errorf("update_plan: invalid arguments: %w", err)
	}
	var in updatePlanArgs
	decoder := json.NewDecoder(bytes.NewReader(args))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&in); err != nil {
		return nil, fmt.Errorf("update_plan: invalid arguments: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return nil, errors.New("update_plan: invalid arguments: unexpected trailing data")
	}
	if in.Clear || len(in.Entries) == 0 {
		return NewPlanToolResult("Plan cleared.", PlanPreview{Clear: true}), nil
	}
	entries := make([]PlanEntry, 0, len(in.Entries))
	var summary strings.Builder
	summary.WriteString("Plan updated:")
	for i, raw := range in.Entries {
		content := strings.TrimSpace(raw.Content)
		if content == "" {
			return nil, fmt.Errorf("update_plan: entries[%d].content is required", i)
		}
		priority := strings.ToLower(strings.TrimSpace(raw.Priority))
		if priority == "" {
			priority = "medium"
		}
		if !slices.Contains(validPlanPriorities, priority) {
			return nil, fmt.Errorf("update_plan: entries[%d].priority %q must be one of high, medium, low", i, raw.Priority)
		}
		status := strings.ToLower(strings.TrimSpace(raw.Status))
		if status == "" {
			status = "pending"
		}
		if !slices.Contains(validPlanStatuses, status) {
			return nil, fmt.Errorf("update_plan: entries[%d].status %q must be one of pending, in_progress, completed", i, raw.Status)
		}
		entries = append(entries, PlanEntry{Content: content, Priority: priority, Status: status})
		fmt.Fprintf(&summary, "\n- [%s] %s (%s)", status, content, priority)
	}
	return NewPlanToolResult(summary.String(), PlanPreview{Entries: entries}), nil
}

// ExtractPlanPreview reads the update_plan preview from tool result blocks.
func ExtractPlanPreview(blocks []agent.Block) (PlanPreview, bool) {
	return sdk.ExtractPlanPreview(blocks)
}

// DecodePlanPreview decodes a raw update_plan ToolPreview payload.
func DecodePlanPreview(raw json.RawMessage) (PlanPreview, bool) {
	return sdk.DecodePlanPreview(raw)
}
