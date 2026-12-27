package codingtools

import (
	"encoding/json"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

// maxPreviewDiffBytes bounds the pre/post images one preview may carry so a
// bulk edit or write cannot inflate the transcript.
const maxPreviewDiffBytes = 256 * 1024

// ToolPreview carries presentation data that cannot be recovered from the
// model-facing result text alone. OldText/NewText hold whole-file pre/post
// images for a diff view; OldText stays nil for a newly created file.
type ToolPreview = sdk.ToolPreview

// PlanEntry is one item of a plan preview.
type PlanEntry = sdk.PlanEntry

// PlanPreview is the plan a tool result wants the client to display. Clear
// reports an emptying update that carries no entries.
type PlanPreview = sdk.PlanPreview

// NewPlanToolResult attaches a plan preview to a tool result so hosts can
// render it as a plan update instead of plain text.
func NewPlanToolResult(text string, preview PlanPreview) []agent.Block {
	return sdk.NewPlanToolResult(text, preview)
}

// previewTextFits reports whether a whole-file pre/post pair may be embedded in
// a preview without exceeding the byte budget.
func previewTextFits(before, after string) bool {
	return len(before)+len(after) <= maxPreviewDiffBytes &&
		utf8.ValidString(before) && utf8.ValidString(after)
}

func previewResult(text string, preview ToolPreview) []agent.Block {
	result := textResult(text)
	encoded, _ := json.Marshal(preview)
	result[0].ToolPreview = encoded
	return result
}

// DecodeToolPreview reads metadata emitted by a built-in tool. Older
// sessions and other tools can supply plain result text.
func DecodeToolPreview(raw json.RawMessage, name string) (ToolPreview, bool) {
	return sdk.DecodeToolPreview(raw, name)
}
