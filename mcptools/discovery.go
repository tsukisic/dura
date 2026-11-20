package mcptools

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

// Discover finds deferred tools by name, description or server. A nonpositive
// limit returns up to ten matches. An empty query lists the first matches.
func (m *Manager) Discover(query string, limit int) []ToolInfo {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current == nil {
		return nil
	}
	return m.current.search(query, limit)
}

type rankedTool struct {
	info  ToolInfo
	score int
}

func (g *generation) search(query string, limit int) []ToolInfo {
	if limit <= 0 {
		limit = 10
	}
	words := strings.Fields(strings.ToLower(query))
	var matches []rankedTool
	for _, name := range g.names {
		info := g.tools[name].info
		if info.Exposure != Deferred {
			continue
		}
		names := strings.ToLower(info.Name + " " + info.RemoteName)
		context := strings.ToLower(info.Description + " " + info.Title + " " + info.Server + " " + info.ServerDescription)
		score := 0
		for _, word := range words {
			switch {
			case strings.EqualFold(info.RemoteName, word) || strings.EqualFold(info.Name, word):
				score += 6
			case strings.Contains(names, word):
				score += 3
			case strings.Contains(context, word):
				score++
			}
		}
		if score > 0 || len(words) == 0 {
			matches = append(matches, rankedTool{info, score})
		}
	}
	slices.SortStableFunc(matches, func(a, b rankedTool) int {
		return b.score - a.score
	})
	found := make([]ToolInfo, 0, min(limit, len(matches)))
	for _, match := range matches[:cap(found)] {
		found = append(found, cloneInfo(match.info))
	}
	return found
}

type localTool struct {
	spec agent.ToolSpec
	run  func(context.Context, json.RawMessage) ([]agent.Block, error)
}

func (t localTool) Spec() agent.ToolSpec {
	spec := t.spec
	spec.Parameters = slices.Clone(spec.Parameters)
	return spec
}

func (t localTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	if len(args) == 0 {
		args = json.RawMessage("{}")
	}
	return t.run(ctx, args)
}

// DiscoveryTool returns the current tool_search entry point, or nil when
// there are no deferred tools. onSelect receives the ranked names so the
// host can declare those tools for a subsequent model request.
func (m *Manager) DiscoveryTool(onSelect func([]string) error) agent.Tool {
	m.mu.Lock()
	defer m.mu.Unlock()
	g := m.catalogLocked()
	if g != nil && len(g.search("", 1)) != 0 {
		return m.searchTool(m.current, nil, onSelect)
	}
	return nil
}

// DiscoveryTool waits for deferred servers before searching the live catalog.
func (s *Startup) DiscoveryTool(onSelect func([]string) error) agent.Tool {
	s.Manager.mu.Lock()
	defer s.Manager.mu.Unlock()
	return s.Manager.searchTool(s.Manager.current, func(ctx context.Context) error {
		return s.Wait(ctx, Deferred, "", nil)
	}, onSelect)
}

func (m *Manager) searchTool(expected *generation, wait func(context.Context) error, onSelect func([]string) error) agent.Tool {
	return localTool{
		spec: agent.ToolSpec{
			Name: "tool_search", Description: "Find deferred MCP tools and their input schemas.",
			Parameters: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":50}},"required":["query"],"additionalProperties":false}`),
		},
		run: func(ctx context.Context, args json.RawMessage) ([]agent.Block, error) {
			var input struct {
				Query string
				Limit int
			}
			if err := json.Unmarshal(args, &input); err != nil {
				return nil, err
			}
			if wait != nil {
				if err := wait(ctx); err != nil {
					return nil, err
				}
			}
			m.mu.Lock()
			g, err := m.generationLocked(expected)
			if err != nil {
				m.mu.Unlock()
				return nil, err
			}
			matches := g.search(input.Query, min(input.Limit, 50))
			m.mu.Unlock()
			if onSelect != nil && len(matches) != 0 {
				names := make([]string, 0, len(matches))
				for _, match := range matches {
					names = append(names, match.Name)
				}
				if err := onSelect(names); err != nil {
					return nil, err
				}
			}
			return jsonBlocks(matches)
		},
	}
}
