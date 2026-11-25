package workspace

import (
	"encoding/json"
	"testing"

	"github.com/tsukisic/gopi/agent"
)

func TestPublishIsolatesToolPreviewAcrossListeners(t *testing.T) {
	var w Workspace
	const preview = `{"output":"before"}`
	event := agent.Event{Type: agent.EventToolExecutionEnd, ToolPreview: json.RawMessage(preview)}
	w.Subscribe(func(received agent.Event) {
		received.ToolPreview[0] = '!'
	})
	w.Subscribe(func(received agent.Event) {
		if got := string(received.ToolPreview); got != preview {
			t.Errorf("second listener received preview %q, want %q", got, preview)
		}
	})

	w.publish(event)
	if got := string(event.ToolPreview); got != preview {
		t.Errorf("publishing changed the original preview to %q", got)
	}
}
