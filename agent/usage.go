package agent

import "slices"

// ModelUsage is the accounting for one model request. A nil amount means the
// cost is unknown. A present zero is a known free request.
type ModelUsage struct {
	Provider string   `json:"provider,omitempty"`
	Model    string   `json:"model,omitempty"`
	Tokens   Usage    `json:"tokens"`
	CostUSD  *float64 `json:"costUsd,omitempty"`
}

func (r Reply) AccountedUsage(requestedModel string) ModelUsage {
	model := r.Model
	if model == "" {
		model = requestedModel
	}
	return ModelUsage{Provider: r.Provider, Model: model, Tokens: r.Usage, CostUSD: r.CostUSD}
}

func CloneModelUsage(records []ModelUsage) []ModelUsage {
	records = slices.Clone(records)
	for i := range records {
		if records[i].CostUSD != nil {
			cost := *records[i].CostUSD
			records[i].CostUSD = &cost
		}
	}
	return records
}

func (u Usage) PromptTokens() int64 { return u.Input + u.CacheRead + u.CacheWrite }
func (u Usage) TotalTokens() int64  { return u.PromptTokens() + u.Output }

func (u *Usage) Add(other Usage) {
	u.Input += other.Input
	u.Output += other.Output
	u.CacheRead += other.CacheRead
	u.CacheWrite += other.CacheWrite
}
