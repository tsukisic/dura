package transcript_test

import (
	"context"
	"errors"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/transcript"
)

func TestBuildCompactionHonorsCheckpointAndRetainsToolExchange(t *testing.T) {
	items := []transcript.ContextMessage{
		{EntryID: "question", Message: agent.Message{Role: "user"}},
		{EntryID: "call", Message: agent.Message{Role: "assistant", Content: []agent.Block{{Type: "tool_call", ID: "1"}}}},
		{EntryID: "result", Message: agent.Message{Role: "tool", ToolCallID: "1"}},
	}
	plan, err := transcript.PlanCompaction(items, 1)
	if err != nil {
		t.Fatal(err)
	}
	checkpointErr := errors.New("selection recorded")
	errCheckpoint := func(_ context.Context, firstKept string) error {
		if firstKept != "call" {
			t.Errorf("checkpoint cut at %q, want call", firstKept)
		}
		return checkpointErr
	}
	stream := func(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
		t.Fatal("streamed despite the checkpoint stopping this attempt")
		return agent.Reply{}, nil
	}
	if _, err := transcript.BuildCompaction(t.Context(), plan, "test", stream, errCheckpoint); !errors.Is(err, checkpointErr) {
		t.Fatalf("BuildCompaction returned %v, want %v", err, checkpointErr)
	}

	stream = func(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		if len(req.Messages) != 2 || req.Messages[0].Role != "user" || len(req.Tools) != 0 {
			t.Errorf("unexpected summary request: %+v", req)
		}
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: "summary"}}, Usage: agent.Usage{Output: 7}}, nil
	}
	entry, err := transcript.BuildCompaction(t.Context(), plan, "test", stream, nil)
	if err != nil {
		t.Fatal(err)
	}
	if entry.Type != transcript.EntryCompaction || entry.Compaction.FirstKeptID != "call" || entry.Compaction.Summary != "summary" || entry.Usage.Output != 7 {
		t.Fatalf("unexpected compaction entry: %+v", entry)
	}
}
