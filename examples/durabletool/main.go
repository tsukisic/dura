// Command durabletool demonstrates parking a tool across process restarts.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
)

type model struct{}

func (model) Stream(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	for _, message := range req.Messages {
		if message.Role == "tool" {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "Approval checked."}}}, nil
		}
	}
	return agent.Reply{StopReason: "tool_use", Content: []agent.Block{
		{Type: "tool_call", ID: "approval-1", Name: "approval", Arguments: json.RawMessage("{}")},
	}}, nil
}

func approvalTool() durabletool.ToolRegistration {
	return durabletool.ToolRegistration{
		Definition: agent.ToolSpec{Name: "approval", Description: "Wait for the host's approval signal"},
		Version:    "approval-v1",
		OutputSchema: json.RawMessage(`{
			"type":"object","required":["approved"],
			"properties":{"approved":{"type":"boolean"}}
		}`),
		Run: func(_ context.Context, call durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
			if call.Wake == nil {
				return durabletool.ToolExecution{Park: &durabletool.ToolPark{
					Checkpoint: json.RawMessage(`"requested"`), Signals: []string{"decision"},
				}}, nil
			}
			var approved bool
			if err := json.Unmarshal(call.Wake.Value, &approved); err != nil {
				return durabletool.ToolExecution{}, err
			}
			value, err := json.Marshal(map[string]bool{"approved": approved})
			return durabletool.ToolExecution{Result: &durabletool.ToolResult{
				Output:           []agent.Block{{Type: "text", Text: fmt.Sprintf("Approved: %t", approved)}},
				StructuredOutput: value,
			}}, err
		},
		Cancel: func(_ context.Context, call durabletool.ToolInvocation) error {
			fmt.Fprintf(os.Stderr, "Canceled approval at checkpoint %s\n", call.Checkpoint)
			return nil
		},
	}
}

func run(ctx context.Context, path, command string) (err error) {
	s, err := durablesession.Open(ctx, path, sdk.Config{
		Provider: model{}, Model: "fixture", Tools: []agent.Tool{approvalTool()},
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.Close()) }()
	out := json.NewEncoder(os.Stdout)
	if command == "start" {
		if err := s.Prompt(ctx, "Check approval."); !errors.Is(err, durabletool.ErrSessionParked) {
			return fmt.Errorf("expected a parked tool, got %v", err)
		}
		tasks, err := s.ToolTasks(ctx)
		if err != nil {
			return err
		}
		return out.Encode(tasks)
	}
	tasks, err := s.ToolTasks(ctx)
	if err != nil {
		return err
	}
	if len(tasks) != 1 {
		return errors.New("expected one pending approval")
	}
	id := tasks[0].TaskID
	if command == "approve" {
		if _, err := s.SignalTool(ctx, id, "decision", json.RawMessage("true")); err != nil {
			return err
		}
		if err := s.Resume(ctx); err != nil {
			return err
		}
	} else if err := s.DurableTools().AbortPending(ctx); err != nil {
		return err
	}
	receipt, err := s.ToolReceipt(ctx, id)
	if err != nil {
		return err
	}
	return out.Encode(receipt)
}

func main() {
	if len(os.Args) != 3 || (os.Args[2] != "start" && os.Args[2] != "approve" && os.Args[2] != "abort") {
		fmt.Fprintln(os.Stderr, "Usage: durabletool <session.sqlite> <start|approve|abort>")
		os.Exit(2)
	}
	if err := run(context.Background(), os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
