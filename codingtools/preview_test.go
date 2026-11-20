package codingtools

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEditPreviewUsesActualFileLines(t *testing.T) {
	tests := []struct {
		name, before, after, diff string
		edits                     []map[string]string
	}{
		{
			name:   "fuzzy CRLF and disjoint replacements",
			before: "title\r\n\tprint(‘old’)  \r\nkeep\r\nkeep again\r\nlast",
			after:  "title\r\n\tprint('new')\r\ninserted\r\nkeep\r\nkeep again\r\nend",
			diff:   "- 2 \tprint(‘old’)  \n+ 2 \tprint('new')\n+ 3 inserted\n- 5 last\n+ 6 end",
			edits: []map[string]string{
				{"oldText": "\tprint('old')", "newText": "\tprint('new')\ninserted"},
				{"oldText": "last", "newText": "end"},
			},
		},
		{
			name:   "delete whole line",
			before: "one\nremove\nthree",
			after:  "one\nthree",
			diff:   "- 2 remove",
			edits:  []map[string]string{{"oldText": "remove\n", "newText": ""}},
		},
		{
			name:   "insert whole line via existing line",
			before: "one\nkeep\nthree",
			after:  "one\ninsert\nkeep\nthree",
			diff:   "+ 2 insert",
			edits:  []map[string]string{{"oldText": "keep\n", "newText": "insert\nkeep\n"}},
		},
		{
			name:   "two replacements on one line",
			before: "one\nleft middle right\nthree",
			after:  "one\nfirst middle last\nthree",
			diff:   "- 2 left middle right\n+ 2 first middle last",
			edits:  []map[string]string{{"oldText": "left", "newText": "first"}, {"oldText": "right", "newText": "last"}},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "file")
			if err := os.WriteFile(path, []byte(test.before), 0o600); err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(map[string]any{"path": "file", "edits": test.edits})
			if err != nil {
				t.Fatal(err)
			}
			blocks, err := editTool(t.Context(), dir, raw, nil)
			if err != nil {
				t.Fatal(err)
			}
			file, err := os.ReadFile(path)
			if err != nil || string(file) != test.after {
				t.Fatalf("file = %q, err = %v", file, err)
			}
			preview, ok := DecodeToolPreview(blocks[0].ToolPreview, "edit")
			if !ok || preview.Diff != test.diff {
				t.Fatalf("diff = %q, want %q", preview.Diff, test.diff)
			}
			if strings.Contains(blocks[0].Text, preview.Diff) {
				t.Fatalf("model output contains preview: %q", blocks[0].Text)
			}
		})
	}
}
