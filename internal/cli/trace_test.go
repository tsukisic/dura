package cli

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/trace"
)

func TestTraceCommandFilteringAndRendering(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	rec, err := trace.OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	_ = rec.Record(trace.Event{Kind: "tool", TraceID: "tr-a", AgentID: "root", ToolCallID: "tc-1", IntentID: "in-1", ToolName: "bash", Disposition: "fresh"})
	_ = rec.Record(trace.Event{Kind: "agent_end", TraceID: "tr-a", AgentID: "sub-1", ParentAgentID: "root", Status: "completed", DurationMS: 30})
	_ = rec.Record(trace.Event{Kind: "tool", TraceID: "tr-b", AgentID: "root", ToolName: "read"})
	_ = rec.Close()

	var out, errBuf bytes.Buffer
	if err := traceCommand([]string{"--file", path, "--trace-id", "tr-a"}, &out, &errBuf); err != nil {
		t.Fatalf("traceCommand: %v", err)
	}
	rendered := out.String()
	if !strings.Contains(rendered, "intent=in-1") || !strings.Contains(rendered, "root -> sub-1") || strings.Contains(rendered, "tr-b") {
		t.Fatalf("unexpected trace output:\n%s", rendered)
	}
}
