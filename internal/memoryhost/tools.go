package memoryhost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

// buildReadOnlyMemoryTools constructs STRICTLY the 3 read-only in-process memory
// tools (memory_recall, memory_trace, memory_context) for /recall.
func buildReadOnlyMemoryTools(eng *memory.Engine, defaultCWD string) []agent.Tool {
	return []agent.Tool{
		&readOnlyMemoryTool{
			spec: agent.ToolSpec{
				Name:        "memory_recall",
				Description: "Read-only search across active memories, topic cards, session summaries, and failure anchors.",
				Parameters: json.RawMessage(`{
					"type":"object",
					"properties":{
						"query":{"type":"string","description":"Topic, symptom, error, or keywords to recall"},
						"files":{"type":"array","items":{"type":"string"},"description":"Optional related file paths"},
						"scope":{"type":"string","description":"Optional explicit scope"},
						"cwd":{"type":"string","description":"Optional working directory"},
						"mode":{"type":"string","enum":["all","anchor"],"description":"all (default) or anchor"},
						"limit":{"type":"integer","description":"Maximum hits (default 5)"}
					},
					"required":["query"]
				}`),
			},
			run: func(ctx context.Context, raw json.RawMessage) (any, error) {
				var in memory.MemoryRecallInput
				if err := json.Unmarshal(raw, &in); err != nil {
					return nil, fmt.Errorf("invalid memory_recall arguments: %w", err)
				}
				if strings.TrimSpace(in.Mode) == "" {
					in.Mode = "all"
				}
				if strings.TrimSpace(in.Cwd) == "" {
					in.Cwd = defaultCWD
				}
				return eng.Recall(ctx, in)
			},
		},
		&readOnlyMemoryTool{
			spec: agent.ToolSpec{
				Name:        "memory_trace",
				Description: "Read-only revision trace for a memory_id or whitelisted memory document read via target (summary, topics, topics/<slug>.md, summaries/<file>.md, profile, index, head, daily/YYYY-MM-DD.md).",
				Parameters: json.RawMessage(`{
					"type":"object",
					"properties":{
						"memory_id":{"type":"string","description":"Memory ID to trace"},
						"target":{"type":"string","description":"Whitelisted memory target to read"}
					}
				}`),
			},
			run: func(ctx context.Context, raw json.RawMessage) (any, error) {
				var in struct {
					MemoryID string `json:"memory_id"`
					Target   string `json:"target"`
				}
				if err := json.Unmarshal(raw, &in); err != nil {
					return nil, fmt.Errorf("invalid memory_trace arguments: %w", err)
				}
				memID := strings.TrimSpace(in.MemoryID)
				target := strings.TrimSpace(in.Target)
				if memID == "" && strings.HasPrefix(target, "m_") {
					memID, target = target, ""
				}
				switch {
				case memID != "" && target != "":
					return nil, errors.New("memory_trace accepts either memory_id or target, not both")
				case memID != "":
					return eng.Trace(ctx, memID)
				case target != "":
					return eng.ReadWithContext(ctx, target)
				default:
					return nil, errors.New("memory_trace requires memory_id or target")
				}
			},
		},
		&readOnlyMemoryTool{
			spec: agent.ToolSpec{
				Name:        "memory_context",
				Description: "Read-only view of the global memory summary, matched topic cards, and current workspace memory head.",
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
