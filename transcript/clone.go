package transcript

import (
	"slices"

	"github.com/tsukisic/gopi/agent"
)

func cloneBlock(block agent.Block) agent.Block {
	block.Arguments = slices.Clone(block.Arguments)
	block.ToolState = slices.Clone(block.ToolState)
	block.ToolPreview = slices.Clone(block.ToolPreview)
	return block
}

// CloneMessage returns an independent copy of a message and its content.
func CloneMessage(message agent.Message) agent.Message {
	message.Content = slices.Clone(message.Content)
	for i := range message.Content {
		message.Content[i] = cloneBlock(message.Content[i])
	}
	return message
}

// CloneEvent returns an independent copy of an event and its payloads.
func CloneEvent(event agent.Event) agent.Event {
	event.ToolPreview = slices.Clone(event.ToolPreview)
	if event.Message != nil {
		message := CloneMessage(*event.Message)
		event.Message = &message
	}
	if event.Block != nil {
		block := cloneBlock(*event.Block)
		event.Block = &block
	}
	if event.Usage != nil {
		usage := *event.Usage
		event.Usage = &usage
	}
	return event
}
