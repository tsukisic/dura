package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
)

// ToolExecutionMode selects the scheduling policy for an assistant tool batch.
type ToolExecutionMode string

const (
	ToolExecutionParallel   ToolExecutionMode = "parallel"
	ToolExecutionSequential ToolExecutionMode = "sequential"
)

func (mode ToolExecutionMode) Validate() error {
	switch mode {
	case "", ToolExecutionParallel, ToolExecutionSequential:
		return nil
	default:
		return fmt.Errorf("invalid tool execution mode %q (use parallel or sequential)", mode)
	}
}

// ToolBatchMode makes the whole batch sequential if any called tool requires it.
func ToolBatchMode(mode ToolExecutionMode, calls []ModelToolCall, declared func(string) ToolExecutionMode) ToolExecutionMode {
	if mode == ToolExecutionSequential {
		return mode
	}
	for _, call := range calls {
		if declared(call.Block.Name) == ToolExecutionSequential {
			return ToolExecutionSequential
		}
	}
	return ToolExecutionParallel
}

// ModelToolCall is a complete model call or the validation error to feed back.
type ModelToolCall struct {
	// PreparedArguments preserves the effect arguments saved by older tasks.
	PreparedArguments json.RawMessage `json:"preparedArguments,omitempty"`
	Block             Block           `json:"block"`
	Error             string          `json:"error,omitempty"`
}

// PrepareToolCalls validates tool identities and makes every committed call
// serializable, including invalid arguments that will receive error feedback.
func PrepareToolCalls(reply *Reply) ([]ModelToolCall, error) {
	reply.Content = slices.Clone(reply.Content)
	var calls []ModelToolCall
	seen := make(map[string]bool)
	for i, block := range reply.Content {
		block.Arguments = slices.Clone(block.Arguments)
		if block.Type != "tool_call" {
			reply.Content[i] = block
			continue
		}
		if block.ID == "" || block.Name == "" {
			return nil, errors.New("assistant returned a tool call without an ID or name")
		}
		if seen[block.ID] {
			return nil, fmt.Errorf("assistant returned duplicate tool call ID %q", block.ID)
		}
		seen[block.ID] = true
		call := ModelToolCall{}
		args := bytes.TrimSpace(block.Arguments)
		switch {
		case len(args) == 0:
			block.Arguments = json.RawMessage(`{}`)
		case args[0] != '{' || !json.Valid(args):
			block.Arguments = json.RawMessage(`{}`)
			call.Error = "tool arguments must be a complete JSON object"
		}
		switch reply.StopReason {
		case "length", "max_tokens", "max_output_tokens":
			call.Error = "tool arguments may be truncated at the output limit"
		case "content_filter":
			call.Error = "model output was stopped by content filtering"
		}
		call.Block = block
		reply.Content[i] = block
		calls = append(calls, call)
	}
	return calls, nil
}

// RunToolBatch announces calls and collects their results in assistant order.
// Parallel batches announce every call before executing. The executor owns
// cancellation and must return a result for each call skipped before execution.
func RunToolBatch[T any](mode ToolExecutionMode, count int, announce func(int), execute func(int) (T, error), collect func(int, T) error) error {
	if mode != ToolExecutionParallel || count < 2 {
		for i := range count {
			announce(i)
			value, err := execute(i)
			if err != nil {
				return err
			}
			if err := collect(i, value); err != nil {
				return err
			}
		}
		return nil
	}

	type result struct {
		value T
		err   error
	}
	results := make([]result, count)
	for i := range count {
		announce(i)
	}
	var group sync.WaitGroup
	for i := range count {
		group.Go(func() {
			value, err := execute(i)
			results[i] = result{value, err}
		})
	}
	group.Wait()
	for i, result := range results {
		if result.err != nil {
			return result.err
		}
		if err := collect(i, result.value); err != nil {
			return err
		}
	}
	return nil
}

// SkippedToolCall is the result for a call that never entered its executor.
const SkippedToolCall = "tool call skipped before execution because the session was canceled"

// ToolResultMessage pairs an assistant call with its model-facing result.
// ToolResultError marks a completed tool call whose returned blocks describe
// the failure. Execution errors instead use their error text as the result.
type ToolResultError struct {
	Message string
}

func (e *ToolResultError) Error() string { return e.Message }

func ToolResultMessage(callID string, content []Block, err error) Message {
	message := Message{Role: "tool", ToolCallID: callID, Content: content}
	if err != nil {
		message.IsError = true
		var resultErr *ToolResultError
		if len(content) == 0 || !errors.As(err, &resultErr) {
			message.Content = []Block{{Type: "text", Text: err.Error()}}
		}
	}
	return message
}
