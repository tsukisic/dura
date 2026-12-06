package transcript

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/tsukisic/dura/agent"
)

// ValidateToolName checks the name before a catalog indexes the declaration.
func ValidateToolName(name string) error {
	if strings.TrimSpace(name) == "" {
		return errors.New("tool name is empty")
	}
	return nil
}

// NormalizeToolSpec validates parameters and execution mode, adds the default
// object schema when omitted, and copies schema bytes from the declaration.
func NormalizeToolSpec(spec agent.ToolSpec) (agent.ToolSpec, error) {
	if len(spec.Parameters) == 0 {
		spec.Parameters = json.RawMessage(`{"type":"object"}`)
	}
	if !json.Valid(spec.Parameters) {
		return agent.ToolSpec{}, fmt.Errorf("tool %q has invalid parameters JSON", spec.Name)
	}
	if err := spec.ExecutionMode.Validate(); err != nil {
		return agent.ToolSpec{}, fmt.Errorf("tool %q: %w", spec.Name, err)
	}
	return spec.Clone(), nil
}

// PendingToolCalls returns calls missing results from the last assistant turn.
func PendingToolCalls(messages []agent.Message) []agent.Block {
	resolved := make(map[string]bool)
	i := len(messages) - 1
	for ; i >= 0 && messages[i].Role == "tool"; i-- {
		resolved[messages[i].ToolCallID] = true
	}
	if i < 0 || messages[i].Role != "assistant" {
		return nil
	}
	var pending []agent.Block
	for _, block := range messages[i].Content {
		if block.Type == "tool_call" && !resolved[block.ID] {
			pending = append(pending, block)
		}
	}
	return pending
}
