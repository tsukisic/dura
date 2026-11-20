package extensions

import (
	"context"
	"errors"
	"fmt"

	"github.com/tsukisic/gopi/agent"
)

// StreamModel dispatches to a model callback owned by this declaration.
func (r ResourceDeclarations) StreamModel(
	ctx context.Context, provider, callback, thinking string, maxTokens int,
	request agent.Request, emit func(agent.Block) error,
) (agent.Reply, error) {
	if err := r.host.begin(); err != nil {
		return agent.Reply{}, err
	}
	defer r.host.end()
	var result struct {
		Content    []agent.Block `json:"content"`
		StopReason string        `json:"stopReason"`
		Usage      struct {
			Input      int64 `json:"input"`
			Output     int64 `json:"output"`
			CacheRead  int64 `json:"cacheRead"`
			CacheWrite int64 `json:"cacheWrite"`
		} `json:"usage"`
	}
	params := struct {
		requestParams
		Provider  string `json:"provider"`
		Callback  string `json:"callback"`
		Thinking  string `json:"thinking,omitempty"`
		MaxTokens int    `json:"maxTokens,omitempty"`
		Revision  uint64 `json:"resourceRevision,omitempty"`
	}{
		requestParams{request.Model, request.System, request.Messages, request.Tools},
		provider, callback, thinking, maxTokens, r.binding.revision,
	}
	if emit == nil {
		emit = func(agent.Block) error { return nil }
	}
	if err := r.binding.process.callWithDeltas(ctx, "model/stream", params, &result, nil, emit); err != nil {
		return agent.Reply{}, err
	}
	if result.StopReason == "" {
		return agent.Reply{}, fmt.Errorf("extension %s model/stream: missing stopReason", r.Source)
	}
	for _, block := range result.Content {
		if err := validateModelBlock(block); err != nil {
			return agent.Reply{}, fmt.Errorf("extension %s model/stream result: %w", r.Source, err)
		}
	}
	return agent.Reply{Content: result.Content, StopReason: result.StopReason, Usage: agent.Usage(result.Usage)}, nil
}

func validateModelBlock(block agent.Block) error {
	switch block.Type {
	case "text", "thinking":
		return nil
	case "image":
		if block.MIMEType == "" || block.Data == "" {
			return errors.New("image block requires mimeType and data")
		}
	case "tool_call":
		if block.ID == "" || block.Name == "" {
			return errors.New("tool call requires id and name")
		}
	default:
		return fmt.Errorf("invalid model block type %q", block.Type)
	}
	return nil
}
