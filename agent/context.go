package agent

import (
	"errors"
	"strings"
)

// EstimateInputTokens estimates the model request's input size.
func EstimateInputTokens(request Request) int {
	size := len(request.System)
	for _, tool := range request.Tools {
		size += len(tool.Name) + len(tool.Description) + len(tool.Parameters)
	}
	for _, message := range request.Messages {
		size += 16
		for _, block := range message.Content {
			size += len(block.Text) + len(block.Name) + len(block.Arguments)
			if block.Type == "image" {
				size += 1024
			}
		}
	}
	return (size + 3) / 4
}

// ErrContextOverflow can be returned by custom providers to enable recovery.
var ErrContextOverflow = errors.New("model context window exceeded")

// IsContextOverflow recognizes explicit context limit errors from model providers.
func IsContextOverflow(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrContextOverflow) || ContextOverflowReason(err.Error())
}

// ContextOverflowReason recognizes context limit stop reasons and error messages.
func ContextOverflowReason(reason string) bool {
	text := strings.ToLower(reason)
	for _, fragment := range []string{
		"context_length_exceeded", "context_window_exceeded", "context_limit_exceeded",
		"maximum context length", "context window exceeded", "exceeds the context window",
		"exceeds the model's context window", "input is too long", "prompt is too long",
		"request exceeds the maximum context", "input token count exceeds",
	} {
		if strings.Contains(text, fragment) {
			return true
		}
	}
	return false
}
