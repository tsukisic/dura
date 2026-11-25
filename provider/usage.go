package provider

import (
	"encoding/json"
	"math"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

// TokenCost contains prices per million tokens, in USD. A rate omitted from a
// JSON configuration is unknown. An explicit zero is a free token category.
type TokenCost struct {
	Input, Output, CacheRead, CacheWrite float64
	missing                              [4]bool
}

type tokenCostJSON struct {
	Input      *float64 `json:"input,omitempty"`
	Output     *float64 `json:"output,omitempty"`
	CacheRead  *float64 `json:"cacheRead,omitempty"`
	CacheWrite *float64 `json:"cacheWrite,omitempty"`
}

func (c *TokenCost) UnmarshalJSON(data []byte) error {
	var wire tokenCostJSON
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	*c = TokenCost{}
	rates := [4]*float64{&c.Input, &c.Output, &c.CacheRead, &c.CacheWrite}
	for i, rate := range [4]*float64{wire.Input, wire.Output, wire.CacheRead, wire.CacheWrite} {
		c.missing[i] = rate == nil
		if rate != nil {
			*rates[i] = *rate
		}
	}
	return nil
}

func (c TokenCost) MarshalJSON() ([]byte, error) {
	rates := [4]*float64{&c.Input, &c.Output, &c.CacheRead, &c.CacheWrite}
	for i, missing := range c.missing {
		if missing {
			rates[i] = nil
		}
	}
	return json.Marshal(tokenCostJSON{Input: rates[0], Output: rates[1], CacheRead: rates[2], CacheWrite: rates[3]})
}

func (c TokenCost) estimate(u agent.Usage) *float64 {
	counts := [4]int64{u.Input, u.Output, u.CacheRead, u.CacheWrite}
	rates := [4]float64{c.Input, c.Output, c.CacheRead, c.CacheWrite}
	var cost float64
	for i, count := range counts {
		if count < 0 || (count != 0 && c.missing[i]) {
			return nil
		}
		cost += float64(count) * rates[i] / 1e6
	}
	if !validCost(&cost) {
		return nil
	}
	return &cost
}

// Some OpenAI-compatible gateways include the billed amount alongside token
// usage. With BYOK, the gateway's charge covers only part of the request.
type reportedCost struct {
	Cost    *float64 `json:"cost"`
	IsBYOK  bool     `json:"is_byok"`
	Details struct {
		Total  *float64 `json:"upstream_inference_cost"`
		Prompt *float64 `json:"upstream_inference_prompt_cost"`
		Output *float64 `json:"upstream_inference_completions_cost"`
	} `json:"cost_details"`
}

func validCost(cost *float64) bool {
	return cost != nil && *cost >= 0 && !math.IsInf(*cost, 0)
}

func (c reportedCost) usd() *float64 {
	if !validCost(c.Cost) {
		return nil
	}
	if !c.IsBYOK {
		return c.Cost
	}
	var upstream float64
	switch {
	case validCost(c.Details.Total):
		upstream = *c.Details.Total
	case validCost(c.Details.Prompt) && validCost(c.Details.Output):
		upstream = *c.Details.Prompt + *c.Details.Output
	default:
		return nil
	}
	total := *c.Cost + upstream
	if !validCost(&total) {
		return nil
	}
	return &total
}

// AccountReply fills in route attribution and snapshots a USD estimate when
// the provider supplied no amount. A response model can use a different price
// only when it has an exact registration on the same route. A nil registry
// denotes a direct endpoint.
func (r *Registry) AccountReply(requested Model, reply agent.Reply) agent.Reply {
	if reply.ContextWindow == 0 {
		reply.ContextWindow = int64(requested.ContextWindow)
	}
	if reply.MaxOutputTokens == 0 {
		reply.MaxOutputTokens = int64(requested.MaxTokens)
	}
	if reply.Provider == "" {
		reply.Provider = requested.Provider
	}
	if reply.Model == "" {
		reply.Model = requested.ID
	}
	if validCost(reply.CostUSD) {
		return reply
	}
	reply.CostUSD = nil
	price := requested.Cost
	if reply.Provider != requested.Provider || reply.Model != requested.ID {
		price = nil
		if r != nil && reply.Provider == requested.Provider {
			if i := r.index(reply.Provider, reply.Model); i >= 0 {
				actual := r.models[i]
				sameEndpoint := strings.TrimRight(actual.BaseURL, "/") == strings.TrimRight(requested.BaseURL, "/")
				if sameEndpoint && actual.API == requested.API {
					price = actual.Cost
				}
			}
		}
	}
	if price != nil && reply.Usage != (agent.Usage{}) {
		reply.CostUSD = price.estimate(reply.Usage)
	}
	return reply
}
