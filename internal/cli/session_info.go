package cli

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/transcript"
)

type usageTotal struct {
	tokens   agent.Usage
	usd      float64
	priced   int
	unpriced int
}

func (t *usageTotal) add(usage agent.ModelUsage) {
	t.tokens.Add(usage.Tokens)
	if usage.CostUSD == nil {
		t.unpriced++
	} else {
		t.priced++
		t.usd += *usage.CostUSD
	}
}

func (t usageTotal) cost() string {
	switch {
	case t.unpriced == 0:
		return fmt.Sprintf("$%.6f", t.usd)
	case t.priced == 0:
		return "unknown"
	default:
		return fmt.Sprintf("unknown (known subtotal $%.6f)", t.usd)
	}
}

func (c *commandSet) sessionInfo() (string, error) {
	name, err := c.SessionName()
	if err != nil {
		return "", err
	}
	return formatSessionInfo(c.session.Path(), name, c.session.Entries()), nil
}

func formatSessionInfo(path, name string, entries []transcript.Entry) string {
	var messages, users, assistants, calls, results int
	total := usageTotal{}
	models := make(map[string]usageTotal)
	for _, entry := range entries {
		if msg := entry.Message; entry.Type == transcript.EntryMessage && msg != nil {
			messages++
			switch msg.Role {
			case "user":
				users++
			case "assistant":
				assistants++
				for _, block := range msg.Content {
					if block.Type == "tool_call" {
						calls++
					}
				}
			case "tool":
				results++
			}
		}
		usage := entry.ModelUsage
		if len(usage) == 0 {
			var tokens agent.Usage
			if entry.Usage != nil {
				tokens = *entry.Usage
			}
			if tokens != (agent.Usage{}) || entry.Message != nil && entry.Message.Role == "assistant" {
				usage = []agent.ModelUsage{{Tokens: tokens}}
			}
		}
		for _, record := range usage {
			key := record.Model
			if key == "" {
				key = "unknown model"
			} else if record.Provider != "" {
				key = record.Provider + "/" + key
			}
			model := models[key]
			model.add(record)
			models[key] = model
			total.add(record)
		}
	}
	var out strings.Builder
	out.WriteString("Session Info\n")
	if name != "" {
		fmt.Fprintf(&out, "Name: %s\n", name)
	}
	if path == "" {
		path = "In-memory"
	}
	fmt.Fprintf(&out, "File: %s\n\n", path)
	fmt.Fprintf(&out, "Messages: %d total, %d user, %d assistant\n", messages, users, assistants)
	fmt.Fprintf(&out, "Tools: %d calls, %d results\n\n", calls, results)
	u := total.tokens
	fmt.Fprintf(&out, "Tokens: %d total, %d input, %d output\n", u.TotalTokens(), u.PromptTokens(), u.Output)
	fmt.Fprintf(&out, "Cache: %d read, %d written", u.CacheRead, u.CacheWrite)
	if input := u.PromptTokens(); input > 0 {
		fmt.Fprintf(&out, " (%.1f%% hit rate)", 100*float64(u.CacheRead)/float64(input))
	}
	fmt.Fprintf(&out, "\nCost: %s", total.cost())
	for _, model := range slices.Sorted(maps.Keys(models)) {
		usage := models[model]
		fmt.Fprintf(&out, "\n  %s: %s (%d tokens)", model, usage.cost(), usage.tokens.TotalTokens())
	}
	return out.String()
}
