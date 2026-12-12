package memoryhost

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/memory"
)

type readOnlyMemoryTool struct {
	spec agent.ToolSpec
	run  func(ctx context.Context, args json.RawMessage) (any, error)
}

func (t *readOnlyMemoryTool) Spec() agent.ToolSpec { return t.spec }

func (t *readOnlyMemoryTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if trimmed := bytes.TrimSpace(args); len(trimmed) == 0 || string(trimmed) == "null" {
		args = json.RawMessage(`{}`)
	}
	res, err := t.run(ctx, args)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return nil, err
	}
	return []agent.Block{{Type: "text", Text: string(data)}}, nil
}

// buildReadOnlyMemoryTools constructs the two read-only in-process memory
// tools for /recall.
func buildReadOnlyMemoryTools(eng *memory.Engine, defaultCWD string) []agent.Tool {
	return []agent.Tool{
		&readOnlyMemoryTool{
			spec: agent.ToolSpec{
				Name:        "memory_recall",
				Description: "Search topic cards, session summaries, and daily notes, or read a full document by target.",
				Parameters: json.RawMessage(`{
					"type":"object",
					"properties":{
						"query":{"type":"string","description":"Topic, symptom, error, or keywords to recall"},
						"target":{"type":"string","description":"Read key from a search result"},
						"useJev":{"type":"boolean","description":"Optionally rerank search hits with Jev"},
						"files":{"type":"array","items":{"type":"string"},"description":"Optional related file paths"},
						"scope":{"type":"string","description":"Optional explicit scope"},
						"cwd":{"type":"string","description":"Optional working directory"},
						"limit":{"type":"integer","description":"Maximum hits (default 5)"}
					},
					"oneOf":[{"required":["query"]},{"required":["target"]}]
				}`),
			},
			run: func(ctx context.Context, raw json.RawMessage) (any, error) {
				var in memory.MemoryRecallInput
				if err := json.Unmarshal(raw, &in); err != nil {
					return nil, fmt.Errorf("invalid memory_recall arguments: %w", err)
				}
				if strings.TrimSpace(in.Cwd) == "" {
					in.Cwd = defaultCWD
				}
				return eng.Recall(ctx, in)
			},
		},
		&readOnlyMemoryTool{
			spec: agent.ToolSpec{
				Name:        "memory_context",
				Description: "Read-only view of the global memory summary, and matched topic cards.",
				Parameters: json.RawMessage(`{
					"type":"object",
					"properties":{
						"cwd":{"type":"string","description":"Optional working directory"},
						"scope":{"type":"string","description":"Optional explicit scope"}
					}
				}`),
			},
			run: func(ctx context.Context, raw json.RawMessage) (any, error) {
				var in struct {
					Cwd   string `json:"cwd"`
					Scope string `json:"scope"`
				}
				if err := json.Unmarshal(raw, &in); err != nil {
					return nil, fmt.Errorf("invalid memory_context arguments: %w", err)
				}
				if strings.TrimSpace(in.Cwd) == "" {
					in.Cwd = defaultCWD
				}
				return eng.ContextWithContext(ctx, in.Cwd, in.Scope)
			},
		},
	}
}
