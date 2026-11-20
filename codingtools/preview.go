package codingtools

import (
	"encoding/json"
	"time"

	"github.com/tsukisic/gopi/agent"
)

// ToolPreview carries presentation data that cannot be recovered from the
// model-facing result text alone.
type ToolPreview struct {
	Name       string        `json:"name"`
	Path       string        `json:"path,omitempty"`
	StartLine  int           `json:"startLine,omitempty"`
	Content    string        `json:"content,omitempty"`
	Diff       string        `json:"diff,omitempty"`
	TotalLines int           `json:"totalLines,omitempty"`
	Notice     string        `json:"notice,omitempty"`
	Elapsed    time.Duration `json:"elapsed,omitempty"`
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
