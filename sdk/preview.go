package sdk

import (
	"encoding/json"
	"slices"
	"time"

	"github.com/tsukisic/dura/agent"
)

// ToolPreview carries presentation data that cannot be recovered from the
// model-facing result text alone. OldText/NewText hold whole-file pre/post
// images for a diff view; OldText stays nil for a newly created file.
type ToolPreview struct {
	Name       string        `json:"name"`
	Path       string        `json:"path,omitempty"`
	StartLine  int           `json:"startLine,omitempty"`
	Diff       string        `json:"diff,omitempty"`
	OldText    *string       `json:"oldText,omitempty"`
	NewText    *string       `json:"newText,omitempty"`
	TotalLines int           `json:"totalLines,omitempty"`
	Notice     string        `json:"notice,omitempty"`
	Elapsed    time.Duration `json:"elapsed,omitempty"`
	Plan       *PlanPreview  `json:"plan,omitempty"`
}

// PlanEntry is one item of a plan preview.
type PlanEntry struct {
	Content  string `json:"content"`
	Priority string `json:"priority"`
	Status   string `json:"status"`
}

// PlanPreview is the plan a tool result wants the client to display. Clear
// reports an emptying update that carries no entries.
type PlanPreview struct {
	Entries []PlanEntry `json:"entries,omitempty"`
	Clear   bool        `json:"clear,omitempty"`
}

// NewPlanToolResult attaches a plan preview to a tool result so hosts can
// render it as a plan update instead of plain text.
func NewPlanToolResult(text string, preview PlanPreview) []agent.Block {
	plan := preview
	encoded, _ := json.Marshal(ToolPreview{Name: "update_plan", Plan: &plan})
	return []agent.Block{{Type: "text", Text: text, ToolPreview: encoded}}
}

// DecodeToolPreview reads metadata emitted by a built-in tool. Older
// sessions and other tools can supply plain result text.
func DecodeToolPreview(raw json.RawMessage, name string) (ToolPreview, bool) {
	if len(raw) == 0 {
		return ToolPreview{}, false
	}
	var preview ToolPreview
	if json.Unmarshal(raw, &preview) != nil || preview.Name != name {
		return ToolPreview{}, false
	}
	return preview, true
}

// DecodePlanPreview decodes a raw update_plan ToolPreview payload.
func DecodePlanPreview(raw json.RawMessage) (PlanPreview, bool) {
	preview, ok := DecodeToolPreview(raw, "update_plan")
	if !ok || preview.Plan == nil {
		return PlanPreview{}, false
	}
	plan := *preview.Plan
	plan.Entries = slices.Clone(plan.Entries)
	return plan, true
}

// ExtractPlanPreview reads the update_plan preview from tool result blocks.
func ExtractPlanPreview(blocks []agent.Block) (PlanPreview, bool) {
	for _, block := range blocks {
		if plan, ok := DecodePlanPreview(block.ToolPreview); ok {
			return plan, true
		}
	}
	return PlanPreview{}, false
}
