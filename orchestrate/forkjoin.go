package orchestrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/durable"
)

const forkJoinToolName = "spawn_subagents"

// NewForkJoinTool creates a depth-1, read-only, ReplayUnsafe Fork-Join tool
// built on top of Pool. Children never receive spawn_subagents and never inherit
// the parent's IntentID.
func NewForkJoinTool(pool *Pool, base AgentSpec) agent.Tool {
	base.Mode = codingtools.ModeReadOnly
	filtered := make([]agent.Tool, 0, len(base.ExtraTools))
	for _, t := range base.ExtraTools {
		if t != nil && t.Spec().Name != forkJoinToolName {
			filtered = append(filtered, t)
		}
	}
	base.ExtraTools = filtered
	return forkJoinTool{pool: pool, base: base}
}

type forkJoinTool struct {
	pool *Pool
	base AgentSpec
}

func (t forkJoinTool) Spec() agent.ToolSpec {
	return agent.ToolSpec{
		Name:        forkJoinToolName,
		Description: "Run one or more isolated read-only subagents concurrently and return structured summaries.",
		Parameters: json.RawMessage(`{
			"type":"object",
			"properties":{
				"tasks":{
					"type":"array",
					"items":{
						"type":"object",
						"properties":{
							"id":{"type":"string"},
							"prompt":{"type":"string"}
						},
						"required":["prompt"]
					}
				}
			},
			"required":["tasks"]
		}`),
	}
}

func (t forkJoinTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayUnsafe }

func (t forkJoinTool) DurableToolVersion() string {
	return "1/forkjoin/" + string(t.base.Engine)
}

func (t forkJoinTool) Execute(ctx context.Context, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	if t.pool == nil {
		return nil, errors.New("orchestrate: fork-join pool is nil")
	}
	var args struct {
		Tasks []struct {
			ID     string `json:"id"`
			Prompt string `json:"prompt"`
		} `json:"tasks"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, fmt.Errorf("orchestrate: decode fork-join args: %w", err)
	}
	if len(args.Tasks) == 0 {
		return nil, errors.New("orchestrate: tasks must not be empty")
	}

	results := make([]Result, len(args.Tasks))
	var wg sync.WaitGroup
	for i, task := range args.Tasks {
		spec := t.base
		if task.ID != "" {
			spec.AgentID = task.ID
		} else {
			spec.AgentID = fmt.Sprintf("sub-%d", i+1)
		}
		prompt := task.Prompt
		idx := i
		wg.Go(func() {
			res, _ := t.pool.RunAgent(ctx, spec, prompt)
			results[idx] = res
		})
	}
	wg.Wait()

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(results)
	if err != nil {
		return nil, err
	}
	return []agent.Block{{Type: "text", Text: string(encoded)}}, nil
}
