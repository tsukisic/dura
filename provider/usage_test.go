package provider

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
)

func TestResponseAccounting(t *testing.T) {
	for _, test := range []struct {
		name   string
		read   func() (agent.Reply, error)
		tokens agent.Usage
		cost   *float64
	}{
		{
			name: "responses",
			read: func() (agent.Reply, error) {
				return readResponses(strings.NewReader("data: "+`{"type":"response.created","response":{"model":"actual"}}`+"\n\n"+
					"data: "+`{"type":"response.completed","response":{"usage":{"input_tokens":20,"output_tokens":2,"input_tokens_details":{"cached_tokens":8},"cost":0.25,"is_byok":true,"cost_details":{"upstream_inference_cost":0.5}}}}`+"\n\n"), emitter{ctx: t.Context()}, nil)
			},
			tokens: agent.Usage{Input: 12, Output: 2, CacheRead: 8},
			cost:   new(0.75),
		},
		{
			name: "anthropic",
			read: func() (agent.Reply, error) {
				return readAnthropic(strings.NewReader("data: "+`{"type":"message_start","message":{"model":"actual","usage":{"input_tokens":20,"cache_read_input_tokens":8,"cache_creation_input_tokens":3}}}`+"\n\n"+
					"data: "+`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}`+"\n\n"+
					"data: "+`{"type":"message_stop"}`+"\n\n"), emitter{ctx: t.Context()})
			},
			tokens: agent.Usage{Input: 20, Output: 2, CacheRead: 8, CacheWrite: 3},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			reply, err := test.read()
			if err != nil || reply.Model != "actual" || reply.Usage != test.tokens {
				t.Fatalf("usage reply = %+v, err = %v", reply, err)
			}
			if test.cost == nil {
				if reply.CostUSD != nil {
					t.Fatalf("unexpected cost %g", *reply.CostUSD)
				}
			} else if reply.CostUSD == nil || *reply.CostUSD != *test.cost {
				t.Fatalf("cost = %v, want %g", reply.CostUSD, *test.cost)
			}
		})
	}
}

func TestTokenCostRequiresRatesForUsedCategories(t *testing.T) {
	var rates TokenCost
	if err := json.Unmarshal([]byte(`{"input":2,"output":0}`), &rates); err != nil {
		t.Fatal(err)
	}
	if cost := rates.estimate(agent.Usage{Input: 500, Output: 10}); cost == nil || *cost != 0.001 {
		t.Fatalf("known rates with explicit free output: %v", cost)
	}
	if cost := rates.estimate(agent.Usage{Input: 500, CacheRead: 1}); cost != nil {
		t.Fatalf("missing cache rate produced $%g", *cost)
	}
	encoded, err := json.Marshal(rates)
	if err != nil || string(encoded) != `{"input":2,"output":0}` {
		t.Fatalf("rate round trip = %s, %v", encoded, err)
	}
}
