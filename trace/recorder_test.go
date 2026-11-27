package trace

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRecorderWhitelistCrashTailToleranceAndDAGFormat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	rec, err := OpenRecorder(path)
	if err != nil {
		t.Fatal(err)
	}
	exit0 := 0
	if err := rec.Record(Event{
		Kind:        "container",
		TraceID:     "tr-1",
		AgentID:     "root",
		ToolCallID:  "tc-1",
		IntentID:    "int-1",
		ToolName:    "bash",
		Disposition: "rolled_back_contained",
		Container:   "gopi-sbx-abc",
		ExitCode:    &exit0,
		DurationMS:  120,
	}); err != nil {
		t.Fatal(err)
	}
	if err := rec.Record(Event{
		Kind:          "agent_spawn",
		TraceID:       "tr-1",
		AgentID:       "worker-1",
		ParentAgentID: "root",
		Engine:        "session",
		Status:        "completed",
		DurationMS:    45,
	}); err != nil {
		t.Fatal(err)
	}
	if err := rec.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate SIGKILL truncating a partial third line.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(`{"kind":"tool","trace_id":"tr-1"`) // truncated
	_ = f.Close()

	events, err := ReadFile(path, Filter{TraceID: "tr-1"})
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 valid events skipping corrupt tail, got %d", len(events))
	}
	filtered, err := ReadFile(path, Filter{IntentID: "int-1"})
	if err != nil || len(filtered) != 1 || filtered[0].Disposition != "rolled_back_contained" {
		t.Fatalf("unexpected intent filter result: %+v err=%v", filtered, err)
	}

	var buf bytes.Buffer
	if err := Format(&buf, events); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "disp=rolled_back_contained") || !strings.Contains(out, "root -> worker-1") {
		t.Fatalf("unexpected formatted output:\n%s", out)
	}
}
