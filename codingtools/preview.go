package codingtools

import (
	"encoding/json"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
)

// maxPreviewDiffBytes bounds the pre/post images one preview may carry so a
// bulk edit or write cannot inflate the transcript.
const maxPreviewDiffBytes = 256 * 1024

// ToolPreview carries presentation data that cannot be recovered from the
// model-facing result text alone. OldText/NewText hold whole-file pre/post
// images for a diff view; OldText stays nil for a newly created file.
type ToolPreview struct {
	Name       string        `json:"name"`
	Path       string        `json:"path,omitempty"`
	StartLine  int           `json:"startLine,omitempty"`
	Content    string        `json:"content,omitempty"`
	Diff       string        `json:"diff,omitempty"`
	OldText    *string       `json:"oldText,omitempty"`
	NewText    *string       `json:"newText,omitempty"`
	TotalLines int           `json:"totalLines,omitempty"`
	Notice     string        `json:"notice,omitempty"`
	Elapsed    time.Duration `json:"elapsed,omitempty"`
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
	if len(raw) == 0 {
		return ToolPreview{}, false
	}
	var preview ToolPreview
	if json.Unmarshal(raw, &preview) != nil || preview.Name != name {
		return ToolPreview{}, false
	}
	return preview, true
}
