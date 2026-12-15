package codingtools

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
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

func TestEditPreviewCarriesStartLineAndPrePostImages(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "file.go")
	if err := os.WriteFile(path, []byte("a\nb\nc\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(map[string]any{
		"path":  "file.go",
		"edits": []map[string]string{{"oldText": "b", "newText": "B"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	blocks, err := editTool(t.Context(), dir, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	preview, ok := DecodeToolPreview(blocks[0].ToolPreview, "edit")
	if !ok {
		t.Fatalf("edit result carries no preview: %q", blocks[0].Text)
	}
	if preview.StartLine != 2 {
		t.Fatalf("startLine = %d, want 2", preview.StartLine)
	}
	if preview.OldText == nil || *preview.OldText != "a\nb\nc\n" {
		t.Fatalf("oldText = %v, want the pre-edit file", preview.OldText)
	}
	if preview.NewText == nil || *preview.NewText != "a\nB\nc\n" {
		t.Fatalf("newText = %v, want the post-edit file", preview.NewText)
	}
}

func TestEditPreviewOmitsOversizedPrePostImages(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "big.txt")
	// Two lines larger than the preview budget keep the file above the cap.
	line := strings.Repeat("x", maxPreviewDiffBytes/2+16)
	if err := os.WriteFile(path, []byte(line+"\nsecond\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(map[string]any{
		"path":  "big.txt",
		"edits": []map[string]string{{"oldText": "second", "newText": "changed"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	blocks, err := editTool(t.Context(), dir, raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	preview, ok := DecodeToolPreview(blocks[0].ToolPreview, "edit")
	if !ok {
		t.Fatalf("edit result carries no preview: %q", blocks[0].Text)
	}
	if preview.StartLine != 2 {
		t.Fatalf("startLine = %d, want 2", preview.StartLine)
	}
	if preview.OldText != nil || preview.NewText != nil {
		t.Fatalf("oversized pre/post images must be omitted, got old=%v new=%v", preview.OldText, preview.NewText)
	}
}

func TestEditContentPreviewCarriesPrePostImages(t *testing.T) {
	tests := []struct {
		name       string
		existing   *string
		content    string
		wantOld    *string
		wantNewNil bool
	}{
		{name: "new file", content: "fresh\n"},
		{name: "new empty file", content: ""},
		{name: "overwrite existing", existing: ptr("old\n"), content: "new\n", wantOld: ptr("old\n")},
		{
			name:       "oversized new content",
			content:    strings.Repeat("y", maxPreviewDiffBytes+1),
			wantNewNil: true,
		},
		{
			name:     "oversized existing file",
			existing: ptr(strings.Repeat("z", maxPreviewDiffBytes+1)),
			content:  "small",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "target.txt")
			if test.existing != nil {
				if err := os.WriteFile(path, []byte(*test.existing), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			raw, err := json.Marshal(map[string]any{"path": "target.txt", "content": test.content})
			if err != nil {
				t.Fatal(err)
			}
			blocks, err := editTool(t.Context(), dir, raw, nil)
			if err != nil {
				t.Fatal(err)
			}
			preview, ok := DecodeToolPreview(blocks[0].ToolPreview, "edit")
			if !ok {
				t.Fatalf("write result carries no preview: %q", blocks[0].Text)
			}
			switch {
			case test.wantOld != nil:
				if preview.OldText == nil || *preview.OldText != *test.wantOld {
					t.Fatalf("oldText = %v, want %v", preview.OldText, *test.wantOld)
				}
			case test.existing != nil:
				// An existing target that cannot be previewed must not look new.
				if preview.OldText != nil || preview.NewText != nil {
					t.Fatalf("unexpected pre/post images for an unpreviewable overwrite: old=%v new=%v", preview.OldText, preview.NewText)
				}
				return
			default:
				if preview.OldText != nil {
					t.Fatalf("a new file must not carry oldText, got %q", *preview.OldText)
				}
			}
			if test.wantNewNil {
				if preview.NewText != nil {
					t.Fatalf("oversized newText must be omitted, got %d bytes", len(*preview.NewText))
				}
				return
			}
			if preview.NewText == nil || *preview.NewText != test.content {
				t.Fatalf("newText = %v, want %q", preview.NewText, test.content)
			}
		})
	}
}

func ptr(value string) *string { return &value }

func TestEditXORAndAtomicReplacement(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, confined := range []bool{false, true} {
		dir := t.TempDir()
		tools, err := New(dir, []string{"edit"})
		if confined {
			b, backendErr := NewRestrictedHostBackend(dir, false)
			if backendErr != nil {
				t.Fatal(backendErr)
			}
			tools, err = NewWithBackend(b, []string{"edit"})
		}
		if err != nil {
			t.Fatal(err)
		}
		run := func(raw string) ([]agent.Block, error) {
			return tools[0].Execute(t.Context(), json.RawMessage(raw), nil)
		}
		target := filepath.Join(dir, "sub", "file.txt")
		if _, err := run(`{"path":"sub/file.txt","content":"line1\nline2\n"}`); err != nil {
			t.Fatal(err)
		}
		for _, input := range []string{
			`{"path":"sub/file.txt"}`,
			`{"path":"sub/file.txt","edits":[]}`,
			`{"path":"sub/file.txt","content":null}`,
			`{"path":"sub/file.txt","content":"","edits":null}`,
			`{"path":"sub/file.txt","content":"bad","edits":[{"oldText":"line1","newText":"bad"}]}`,
			`{"path":"sub/file.txt","edits":[{"oldText":"line1","newText":"bad"},{"oldText":"missing","newText":"bad"}]}`,
		} {
			if _, err := run(input); err == nil {
				t.Errorf("accepted invalid edit: %s", input)
			}
		}
		original, err := os.Stat(target)
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(target)
		if err != nil || string(data) != "line1\nline2\n" {
			t.Fatalf("invalid edits mutated file: %q, err = %v", data, err)
		}
		if _, err := run(`{"path":"sub/file.txt","edits":[{"oldText":"line1","newText":"new1"},{"oldText":"line2","newText":"new2"}]}`); err != nil {
			t.Fatal(err)
		}
		edited, err := os.Stat(target)
		if err != nil || os.SameFile(original, edited) {
			t.Fatalf("targeted edit did not atomically replace the inode: %v", err)
		}
		blocks, err := run(`{"path":"sub/file.txt","content":"last\n"}`)
		if err != nil {
			t.Fatal(err)
		}
		preview, ok := DecodeToolPreview(blocks[0].ToolPreview, "edit")
		if !ok || !strings.Contains(preview.Diff, "- 1 new1") || !strings.Contains(preview.Diff, "+ 1 last") {
			t.Fatalf("overwrite diff = %+v", preview)
		}
		overwritten, err := os.Stat(target)
		if err != nil || os.SameFile(edited, overwritten) {
			t.Fatalf("content edit did not atomically replace the inode: %v", err)
		}
	}
}
