package session

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/tsukisic/gopi/agent"
)

// BashResult is the bounded output of a foreground shell command.
type BashResult struct {
	Output         string `json:"output"`
	ExitCode       *int   `json:"exitCode"`
	Cancelled      bool   `json:"cancelled"`
	Truncated      bool   `json:"truncated"`
	FullOutputPath string `json:"fullOutputPath,omitempty"`
}

// BashRecord keeps command results in the transcript independently of model context.
type BashRecord struct {
	BashResult
	Command            string `json:"command"`
	ExcludeFromContext bool   `json:"excludeFromContext,omitempty"`
}

const BashRole = "bashExecution"

// Message encodes the execution as a transcript message.
func (b BashRecord) Message() agent.Message {
	encoded, _ := json.Marshal(b)
	return agent.Message{Role: BashRole, Content: []agent.Block{{Type: "bash_execution", Arguments: encoded}}}
}

func DecodeBash(message agent.Message) (BashRecord, bool) {
	var record BashRecord
	if message.Role != BashRole || len(message.Content) != 1 {
		return record, false
	}
	err := json.Unmarshal(message.Content[0].Arguments, &record)
	return record, err == nil
}

func projectBashMessage(message agent.Message) (agent.Message, bool) {
	if message.Role != BashRole {
		return message, true
	}
	record, ok := DecodeBash(message)
	if !ok || record.ExcludeFromContext {
		return agent.Message{}, false
	}
	return textMessage("user", fmt.Sprintf("Ran `%s`\n%s", record.Command, record.Output)), true
}

func (s *Session) RecordBash(ctx context.Context, record BashRecord) (err error) {
	op, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	event := agent.Event{}
	defer func() { s.finish(op, event, err) }()
	message := record.Message()
	id, err := s.append(op.ctx, Entry{Type: EntryMessage, Message: &message})
	if err == nil {
		event = agent.Event{Type: agent.EventMessageEnd, EntryID: id, Message: &message}
	}
	return err
}

type compactionInstructionsKey struct{}

func (s *Session) CompactWithInstructions(ctx context.Context, keepLast int, instructions string) error {
	return s.Compact(WithCompactionInstructions(ctx, instructions), keepLast)
}

func WithCompactionInstructions(ctx context.Context, instructions string) context.Context {
	return context.WithValue(ctx, compactionInstructionsKey{}, instructions)
}

func compactionInstructions(ctx context.Context) string {
	instructions, _ := ctx.Value(compactionInstructionsKey{}).(string)
	return instructions
}
