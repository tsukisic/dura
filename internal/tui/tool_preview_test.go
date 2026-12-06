package tui

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
)

func TestToolPreviewReadAndFailureExpand(t *testing.T) {
	colors := terminalPalette(false)
	tool := toolRun{name: "read", args: toolArguments{Path: "README.md"}}
	source := "# Gateway\n\n" + strings.Repeat("description\n", 47) + "last detail"
	message := agent.ToolResultMessage("read", []agent.Block{{Type: "text", Text: source}}, nil)
	preview, err := json.Marshal(codingtools.ToolPreview{Name: "read", StartLine: 1})
	if err != nil {
		t.Fatal(err)
	}
	tool.setResult(&message, "", preview)
	title := tool.render(62, false, false, colors)[0]
	wantTitle := colors.success.Render("✓") + " " + colors.muted.Render("read ") + colors.toolTitle.Render("README.md")
	if title != wantTitle {
		t.Fatalf("styled read heading: %q, want %q", title, wantTitle)
	}
	render := func(expanded bool) string {
		return ansi.Strip(strings.Join(tool.render(62, false, expanded, colors), "\n"))
	}
	if got := render(false); got != "✓ read README.md\n  └ Read 50 lines" {
		t.Fatalf("collapsed read: %q", got)
	}
	if got := render(true); !strings.Contains(got, "1  # Gateway") || !strings.Contains(got, "50  last detail") {
		t.Fatalf("expanded read: %q", got)
	}
	message.Content[0].Text = "first\nsecond\nthird\nlast"
	message.IsError = true
	tool.setResult(&message, message.Content[0].Text, nil)
	if got := render(false); !strings.Contains(got, "× Failed read README.md") || strings.Contains(got, "second") {
		t.Fatalf("collapsed failure: %q", got)
	}
	if got := render(true); !strings.Contains(got, "    second\n    third") || strings.Count(got, "last") != 1 {
		t.Fatalf("expanded failure: %q", got)
	}
}
