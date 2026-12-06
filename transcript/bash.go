package transcript

import (
	"encoding/json"
	"fmt"

	"github.com/tsukisic/dura/agent"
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

// BashEntry encodes an execution for the transcript.
func BashEntry(record BashRecord) Entry { return MessageEntry(record.Message()) }
