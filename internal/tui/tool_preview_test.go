package tui

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/charmbracelet/x/ansi"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/sdk"
)

func TestToolPreviewKeepsExtensionPresentationsInTheCallGroup(t *testing.T) {
	transcript := newTranscript()
	transcript.rows = append(transcript.rows, transcriptRow{extensionEntry: &sdk.UITranscriptEntry{}})
	call := agent.Block{Type: "tool_call", ID: "edit-1", Name: "edit", Arguments: json.RawMessage(`{"path":"file"}`)}
	transcript.complete("assistant", agent.Message{Role: "assistant", Content: []agent.Block{call}})
	message := agent.ToolResultMessage(call.ID, []agent.Block{{Type: "text", Text: "raw fallback"}}, nil)
	transcript.toolEvent(agent.ToolEndEvent("result", call.Name, message))
	transcript.rows = transcript.rows[1:]
	scope := &extensionScope{}
	renders := map[extensionRenderKey]extensionRenderResult{
		{row: 0, block: 0, kind: "toolCall"}: {
			scope: scope, view: &sdk.UIPresentation{Title: "Extension call", Lines: []string{"extension input"}},
		},
		{row: 1, kind: "toolResult"}: {
			scope: scope, view: &sdk.UIPresentation{Title: "Extension result", Lines: []string{"extension output"}},
		},
	}
	render := func() string {
		return strings.Join(transcript.renderRange(0, len(transcript.rows), true, 80, false, false, palette{}, renders, ""), "\n")
	}
	got := render()
	if !strings.Contains(got, "✓ Extension result\n  └ extension input\n    extension output") ||
		strings.Contains(got, "raw fallback") || strings.Contains(got, "edit file") {
		t.Fatalf("extension group: %q", got)
	}
	if separate := strings.Join(transcript.renderRange(1, 2, false, 80, false, false, palette{}, renders, ""), "\n"); !strings.Contains(separate, "extension input") {
		t.Fatalf("extension call lost across scrollback batches: %q", separate)
	}
	delete(renders, extensionRenderKey{row: 1, kind: "toolResult"})
	got = render()
	if !strings.Contains(got, "✓ Extension call\n  └ extension input\n    raw fallback") {
		t.Fatalf("extension call with built-in result: %q", got)
	}
}

func TestToolPreviewReadAndFailureExpand(t *testing.T) {
	colors := themePalette(map[string]string{"muted": "245", "toolTitle": "180", "success": "77", "error": "167"})
	tool := toolRun{name: "read", args: toolArguments{Path: "README.md"}}
	source := "# Gateway\n\n" + strings.Repeat("description\n", 47) + "last detail"
	message := agent.ToolResultMessage("read", []agent.Block{{Type: "text", Text: source}}, nil)
	preview, err := json.Marshal(codingtools.ToolPreview{Name: "read", StartLine: 1})
	if err != nil {
		t.Fatal(err)
	}
	tool.setResult(&message, "", preview)
	title := tool.render(62, false, false, colors, nil, nil)[0]
	wantTitle := colors.success.Render("✓") + " " + colors.muted.Render("read ") + colors.toolTitle.Render("README.md")
	if title != wantTitle {
		t.Fatalf("styled read heading: %q, want %q", title, wantTitle)
	}
	render := func(expanded bool) string {
		return ansi.Strip(strings.Join(tool.render(62, false, expanded, colors, nil, nil), "\n"))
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
