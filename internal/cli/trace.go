package cli

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"path/filepath"

	"github.com/tsukisic/gopi/trace"
)

func traceCommand(args []string, out, stderr io.Writer) error {
	fs := flag.NewFlagSet("gopi trace", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		filePath   string
		traceID    string
		agentID    string
		toolCallID string
		intentID   string
		kind       string
		asJSON     bool
	)
	fs.StringVar(&filePath, "file", "", "path to execution trace JSONL file")
	fs.StringVar(&traceID, "trace-id", "", "filter by trace_id")
	fs.StringVar(&agentID, "agent-id", "", "filter by agent_id")
	fs.StringVar(&toolCallID, "tool-call-id", "", "filter by tool_call_id")
	fs.StringVar(&intentID, "intent-id", "", "filter by intent_id")
	fs.StringVar(&kind, "kind", "", "filter by event kind")
	fs.BoolVar(&asJSON, "json", false, "output matching events as JSONL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if filePath == "" {
		home, err := agentHome()
		if err != nil {
			return err
		}
		filePath = filepath.Join(home, "trace.jsonl")
	}
	events, err := trace.ReadFile(filePath, trace.Filter{
		TraceID:    traceID,
		AgentID:    agentID,
		ToolCallID: toolCallID,
		IntentID:   intentID,
		Kind:       kind,
	})
	if err != nil {
		return err
	}
	if asJSON {
		enc := json.NewEncoder(out)
		for _, e := range events {
			if err := enc.Encode(e); err != nil {
				return err
			}
		}
		return nil
	}
	if err := trace.Format(out, events); err != nil {
		return fmt.Errorf("format trace: %w", err)
	}
	return nil
}
