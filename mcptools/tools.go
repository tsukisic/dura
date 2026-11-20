package mcptools

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/gopi/agent"
)

// ToolInfo describes a discovered MCP tool and how it is exposed.
type ToolInfo struct {
	agent.ToolSpec
	Server            string   `json:"server"`
	RemoteName        string   `json:"remoteName"`
	Title             string   `json:"title,omitempty"`
	ServerDescription string   `json:"serverDescription,omitempty"`
	Exposure          Exposure `json:"exposure"`
}

type toolDefinition struct {
	info ToolInfo
}

type remoteTool struct {
	info       ToolInfo
	manager    *Manager
	generation *generation
	server     *server
}

func namespace(server string) string {
	return "mcp__" + strings.ReplaceAll(server, "-", "_")
}

func toolBase(server, name string) string {
	valid := func(r rune) rune {
		if ('a' <= r && r <= 'z') || ('A' <= r && r <= 'Z') || ('0' <= r && r <= '9') || r == '_' {
			return r
		}
		return '_'
	}
	return namespace(server) + "__" + strings.Map(valid, name)
}

func discover(ctx context.Context, name string, s *server) ([]toolDefinition, error) {
	info := s.session.InitializeResult()
	if info.Capabilities == nil || info.Capabilities.Tools == nil {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, s.config.timeout())
	defer cancel()
	if s.config.URL != "" {
		ctx = mcpSetupContext(ctx)
	}
	var tools []toolDefinition
	seen := make(map[string]bool)
	for definition, err := range s.session.Tools(ctx, nil) {
		if err != nil {
			return nil, err
		}
		if seen[definition.Name] {
			return nil, fmt.Errorf("duplicate remote tool %q", definition.Name)
		}
		seen[definition.Name] = true
		schema, err := json.Marshal(definition.InputSchema)
		if err != nil {
			return nil, fmt.Errorf("input schema for %q: %w", definition.Name, err)
		}
		if len(schema) == 0 || schema[0] != '{' {
			return nil, fmt.Errorf("input schema for %q must be an object", definition.Name)
		}
		outputSchema, err := resultSchema(definition.OutputSchema)
		if err != nil {
			return nil, fmt.Errorf("output schema for %q: %w", definition.Name, err)
		}
		exposure := s.config.toolExposure(definition.Name)
		description := strings.TrimSpace(definition.Description)
		if description == "" {
			description = definition.Title
		}
		if description == "" && definition.Annotations != nil {
			description = definition.Annotations.Title
		}
		if description == "" {
			description = fmt.Sprintf("MCP tool %s from server %s", definition.Name, name)
		}
		tools = append(tools, toolDefinition{info: ToolInfo{
			ToolSpec: agent.ToolSpec{
				Name: toolBase(name, definition.Name), Description: description, Parameters: schema, OutputSchema: outputSchema,
				Namespace: name, NamespaceDescription: s.description, CodemodeDeferred: exposure != Direct,
			},
			Server: name, RemoteName: definition.Name, Title: definition.Title,
			ServerDescription: s.description, Exposure: exposure,
		}})
	}
	slices.SortFunc(tools, func(a, b toolDefinition) int {
		return strings.Compare(a.info.RemoteName, b.info.RemoteName)
	})
	return tools, nil
}

func (g *generation) installTools(m *Manager, owner *generation, defs []toolDefinition) error {
	const nameLimit = 64
	tools := make(map[string]*remoteTool, len(g.tools)+len(defs))
	maps.Copy(tools, g.tools)
	names := slices.Clone(g.names)
	used := make(map[string]bool, len(tools)+len(defs))
	for name := range tools {
		used[name] = true
	}
	counts := make(map[string]int, len(defs))
	for _, def := range defs {
		counts[def.info.Name]++
	}
	for base, count := range counts {
		if len(base) <= nameLimit && count == 1 && !used[base] {
			used[base] = true
		}
	}
	for _, def := range defs {
		info := def.info
		if len(info.Name) > nameLimit || counts[info.Name] > 1 || g.tools[info.Name] != nil {
			raw := sha256.Sum256([]byte(info.Server + "\x00" + info.RemoteName))
			hash := hex.EncodeToString(raw[:])
			for length := 8; ; length += 8 {
				if length >= nameLimit {
					return fmt.Errorf("cannot allocate MCP tool name for %q on %q", info.RemoteName, info.Server)
				}
				prefix := info.Name[:min(len(info.Name), nameLimit-length-1)]
				name := prefix + "_" + hash[:length]
				if !used[name] {
					info.Name = name
					used[name] = true
					break
				}
			}
		}
		names = append(names, info.Name)
		tools[info.Name] = &remoteTool{info: info, manager: m, generation: owner, server: g.servers[info.Server]}
	}
	slices.Sort(names)
	g.tools, g.names = tools, names
	return nil
}

func cloneInfo(info ToolInfo) ToolInfo {
	info.ToolSpec = info.ToolSpec.Clone()
	return info
}

func (t *remoteTool) Spec() agent.ToolSpec { return cloneInfo(t.info).ToolSpec }

// DurableToolVersion identifies the configured backend for recovered calls.
func (t *remoteTool) DurableToolVersion() string {
	cfg := t.server.config
	key := struct {
		CWD, Command, URL, RemoteName string
		Args                          []string
	}{cfg.CWD, cfg.Command, cfg.URL, t.info.RemoteName, cfg.Args}
	data, _ := json.Marshal(key)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (t *remoteTool) Execute(ctx context.Context, args json.RawMessage, _ func(string)) ([]agent.Block, error) {
	result, err := t.manager.call(ctx, t, t.info.Name, args)
	if err != nil {
		return nil, err
	}
	readable := t.server.resources
	blocks, err := contentBlocks(result, t.info.Server, readable)
	if err != nil {
		return nil, err
	}
	if result.IsError && resultText(blocks) == "" {
		blocks = append(blocks, agent.Block{Type: "text", Text: fmt.Sprintf("MCP tool %s/%s returned an error", t.info.Server, t.info.RemoteName)})
	}
	blocks = limitResultText(blocks)
	if result.IsError {
		return blocks, &agent.ToolResultError{Message: resultText(blocks)}
	}
	return blocks, nil
}

func (t *remoteTool) ExecuteStructured(ctx context.Context, args json.RawMessage) (json.RawMessage, error) {
	result, err := t.manager.call(ctx, t, t.info.Name, args)
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, errors.New("MCP returned an empty tool result")
	}
	result.Meta = nil
	if result.Content == nil {
		result.Content = []mcp.Content{}
	}
	return json.Marshal(result)
}

// Tools returns the direct and resource tools for the current model request.
func (m *Manager) Tools() []agent.Tool {
	return m.tools(nil)
}

// Tools includes resource tools that wait for pending connections when called.
func (s *Startup) Tools() []agent.Tool {
	return s.Manager.tools(s)
}

func (m *Manager) tools(startup *Startup) []agent.Tool {
	m.mu.Lock()
	defer m.mu.Unlock()
	g := m.catalogLocked()
	if g == nil {
		return nil
	}
	var tools []agent.Tool
	hasDeferred := false
	for _, name := range g.names {
		t := g.tools[name]
		switch t.info.Exposure {
		case Direct:
			tools = append(tools, t)
		case Deferred:
			hasDeferred = true
		}
	}
	if hasDeferred {
		tools = append(tools, m.searchTool(m.current, nil, nil))
	}
	for _, server := range g.servers {
		if server.resources {
			tools = append(tools, m.resourceTools(m.current, startup)...)
			break
		}
	}
	return tools
}

// DirectTools returns remote tools configured for direct model exposure.
func (m *Manager) DirectTools() []agent.Tool {
	m.mu.Lock()
	defer m.mu.Unlock()
	g := m.catalogLocked()
	if g == nil {
		return nil
	}
	var tools []agent.Tool
	for _, name := range g.names {
		if t := g.tools[name]; t.info.Exposure == Direct {
			tools = append(tools, t)
		}
	}
	return tools
}

// ResourceTools returns the model-callable resource entry points.
func (m *Manager) ResourceTools() []agent.Tool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if g := m.catalogLocked(); g != nil {
		for _, s := range g.servers {
			if s.resources {
				return m.resourceTools(m.current, nil)
			}
		}
	}
	return nil
}

// Catalog returns all visible tools for host inspection in name order.
func (m *Manager) Catalog() []ToolInfo {
	m.mu.Lock()
	defer m.mu.Unlock()
	g := m.catalogLocked()
	if g == nil {
		return nil
	}
	var tools []ToolInfo
	for _, name := range g.names {
		info := g.tools[name].info
		if info.Exposure != Hidden {
			tools = append(tools, cloneInfo(info))
		}
	}
	return tools
}

// DeferredTools resolves discovered tool names to model-callable handles.
func (m *Manager) DeferredTools(names ...string) []agent.Tool {
	m.mu.Lock()
	defer m.mu.Unlock()
	g := m.catalogLocked()
	if g == nil {
		return nil
	}
	var tools []agent.Tool
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if t := g.tools[name]; t != nil && t.info.Exposure == Deferred && !seen[name] {
			tools = append(tools, t)
			seen[name] = true
		}
	}
	return tools
}

// CodemodeEnabled reports whether the host should automatically mount its
// Codemode entry point.
func (m *Manager) CodemodeEnabled() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	g := m.catalogLocked()
	if g == nil || !g.autoCode {
		return false
	}
	for _, t := range g.tools {
		if t.info.Exposure == Codemode {
			return true
		}
	}
	return false
}

// CodemodeTools returns script-callable handles with their agent tool schemas.
// Call provides a full protocol result for scripts that need structured data.
func (m *Manager) CodemodeTools() []agent.Tool {
	m.mu.Lock()
	defer m.mu.Unlock()
	g := m.catalogLocked()
	if g == nil {
		return nil
	}
	var tools []agent.Tool
	for _, name := range g.names {
		if t := g.tools[name]; t.info.Exposure != Hidden {
			tools = append(tools, t)
		}
	}
	return tools
}

// Call executes a visible MCP tool by its discovered name and returns the raw
// result, including structured content and the MCP error flag.
func (m *Manager) Call(ctx context.Context, name string, args json.RawMessage) (*mcp.CallToolResult, error) {
	return m.call(ctx, nil, name, args)
}

func (m *Manager) acquireTool(ctx context.Context, expected *remoteTool, name string) (*remoteTool, error) {
	for {
		m.mu.Lock()
		var owner *generation
		if expected != nil {
			owner = expected.generation
		}
		g, err := m.generationLocked(owner)
		if err != nil {
			m.mu.Unlock()
			return nil, err
		}
		t := g.tools[name]
		if expected != nil && t != expected {
			var published <-chan struct{}
			if m.proposed != nil && m.proposed.tools[name] == expected {
				published = m.published
			}
			m.mu.Unlock()
			if published == nil {
				return nil, ErrRetired
			}
			// The host can start a turn as soon as it installs the proposed
			// tools. Wait until the proposal has been committed.
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-published:
				continue
			}
		}
		if t == nil || t.info.Exposure == Hidden {
			m.mu.Unlock()
			return nil, fmt.Errorf("%w: tool %q", ErrUnknown, name)
		}
		t.server.calls.Add(1)
		m.mu.Unlock()
		return t, nil
	}
}

func (m *Manager) call(ctx context.Context, expected *remoteTool, name string, args json.RawMessage) (*mcp.CallToolResult, error) {
	t, err := m.acquireTool(ctx, expected, name)
	if err != nil {
		return nil, err
	}
	s := t.server
	defer s.calls.Done()
	args = bytes.TrimSpace(args)
	if len(args) == 0 {
		args = json.RawMessage("{}")
	}
	if args[0] != '{' || !json.Valid(args) {
		return nil, errors.New("MCP tool arguments must be a JSON object")
	}
	ctx, cancel := context.WithTimeout(ctx, s.config.timeout())
	defer cancel()
	return s.session.CallTool(ctx, &mcp.CallToolParams{Name: t.info.RemoteName, Arguments: args})
}
