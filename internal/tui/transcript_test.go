package tui

import (
	"testing"

	"github.com/tsukisic/gopi/agent"
)

func TestToolTranscriptShowsLiveEndsInAnnouncedRows(t *testing.T) {
	transcript := newTranscript()
	for _, id := range []string{"first", "second"} {
		transcript.toolEvent(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: id, ToolName: id})
	}
	first := agent.ToolResultMessage("first", []agent.Block{{Type: "text", Text: "first result"}}, nil)
	second := agent.ToolResultMessage("second", []agent.Block{{Type: "text", Text: "second result"}}, nil)
	transcript.toolEvent(agent.ToolEndEvent("second-entry", "second", second))
	if transcript.rows[0].tool.status != "Running" || transcript.rows[1].tool.status != "Done" {
		t.Fatal("the second tool should display its result while the first is still running")
	}
	transcript.toolEvent(agent.ToolEndEvent("first-entry", "first", first))
	if transcript.complete("first-entry", first) || transcript.complete("second-entry", second) || len(transcript.rows) != 2 {
		t.Fatal("ordered message events should reuse the tool rows with matching entry IDs")
	}
	for i, name := range []string{"first", "second"} {
		tool := transcript.rows[i].tool
		if tool.name != name || tool.message.Content[0].Text != name+" result" {
			t.Fatalf("row %d contains %+v", i, tool)
		}
	}
}
