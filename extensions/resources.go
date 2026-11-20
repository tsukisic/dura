package extensions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/tsukisic/gopi/agent"
)

// ResourcePaths names files contributed by the extension.
type ResourcePaths struct {
	SkillPaths  []string `json:"skillPaths"`
	PromptPaths []string `json:"promptPaths"`
	ThemePaths  []string `json:"themePaths"`
}

// declarations is the complete set of resources owned by one process.
type declarations struct {
	Tools      []agent.ToolSpec           `json:"tools"`
	Commands   []command                  `json:"commands"`
	MCPServers map[string]json.RawMessage `json:"mcpServers"`
	Providers  map[string]json.RawMessage `json:"providers"`
	ResourcePaths
}

// ResourceDeclarations supplies configuration and model callbacks from one child.
type ResourceDeclarations struct {
	Source     string
	MCPServers map[string]json.RawMessage
	Providers  map[string]json.RawMessage
	ResourcePaths

	host    *Host
	binding resourceBinding
}

type resourceBinding struct {
	process      *process
	revision     uint64
	declarations declarations
}

// Catalog pins a snapshot of the registrations to their owning processes.
type Catalog struct {
	host     *Host
	bindings []resourceBinding
	tools    []agent.Tool
	commands map[string]resourceBinding
}

func (h *Host) buildCatalog(bindings []resourceBinding) (*Catalog, error) {
	catalog := &Catalog{host: h, bindings: bindings, commands: make(map[string]resourceBinding)}
	toolNames := make(map[string]bool)
	for _, binding := range bindings {
		for _, spec := range binding.declarations.Tools {
			if !toolName.MatchString(spec.Name) || toolNames[spec.Name] {
				return nil, fmt.Errorf("extension %s: invalid or duplicate tool %q", binding.process.path, spec.Name)
			}
			if err := spec.ExecutionMode.Validate(); err != nil {
				return nil, fmt.Errorf("extension %s: tool %q: %w", binding.process.path, spec.Name, err)
			}
			if len(spec.Parameters) == 0 || string(spec.Parameters) == "null" {
				spec.Parameters = json.RawMessage(`{"type":"object"}`)
			}
			var schema map[string]json.RawMessage
			if json.Unmarshal(spec.Parameters, &schema) != nil || schema == nil {
				return nil, fmt.Errorf("extension %s: tool %q parameters must be a JSON object", binding.process.path, spec.Name)
			}
			toolNames[spec.Name] = true
			catalog.tools = append(catalog.tools, &tool{host: h, process: binding.process, spec: spec, revision: binding.revision})
		}
		for _, command := range binding.declarations.Commands {
			if !commandName.MatchString(command.Name) || catalog.commands[command.Name].process != nil {
				return nil, fmt.Errorf("extension %s: invalid or duplicate command %q", binding.process.path, command.Name)
			}
			catalog.commands[command.Name] = binding
		}
	}
	return catalog, nil
}

// Discover asks subscribed processes for additional startup or reload paths.
func (c *Catalog) Discover(ctx context.Context, cwd, reason string) (*Catalog, error) {
	targets := c.host.hooks[hookResourcesDiscover]
	if len(targets) == 0 {
		return c, nil
	}
	bindings := slices.Clone(c.bindings)
	for i, binding := range bindings {
		if !slices.Contains(targets, binding.process) {
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, startupTimeout)
		var paths ResourcePaths
		err := binding.process.call(callCtx, "hook/resources_discover", struct {
			CWD    string `json:"cwd"`
			Reason string `json:"reason"`
		}{cwd, reason}, &paths, nil)
		cancel()
		if err != nil {
			return nil, err
		}
		res := &bindings[i].declarations.ResourcePaths
		res.SkillPaths = slices.Concat(res.SkillPaths, paths.SkillPaths)
		res.PromptPaths = slices.Concat(res.PromptPaths, paths.PromptPaths)
		res.ThemePaths = slices.Concat(res.ThemePaths, paths.ThemePaths)
	}
	return c.host.buildCatalog(bindings)
}

func (c *Catalog) Tools() []agent.Tool { return slices.Clone(c.tools) }

func (c *Catalog) Names() []string {
	names := make([]string, 0, len(c.commands))
	for name := range c.commands {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func (c *Catalog) Run(ctx context.Context, name, args string) (string, error) {
	binding := c.commands[name]
	if binding.process == nil {
		return "", fmt.Errorf("%w %q", ErrCommand, name)
	}
	if err := c.host.begin(); err != nil {
		return "", err
	}
	defer c.host.end()
	var result struct {
		Text string `json:"text"`
	}
	err := binding.process.call(ctx, "command/run", struct {
		Name     string `json:"name"`
		Args     string `json:"args"`
		Revision uint64 `json:"resourceRevision,omitempty"`
	}{name, args, binding.revision}, &result, nil)
	return result.Text, err
}

// Resources returns independent copies of definitions for native catalog validation.
func (c *Catalog) Resources() []ResourceDeclarations {
	var resources []ResourceDeclarations
	for _, binding := range c.bindings {
		d := binding.declarations
		if len(d.Providers)+len(d.MCPServers)+len(d.SkillPaths)+len(d.PromptPaths)+len(d.ThemePaths) == 0 {
			continue
		}
		resources = append(resources, ResourceDeclarations{
			Source: binding.process.path, host: c.host, binding: binding,
			MCPServers: cloneDefinitions(d.MCPServers), Providers: cloneDefinitions(d.Providers),
			ResourcePaths: ResourcePaths{slices.Clone(d.SkillPaths), slices.Clone(d.PromptPaths), slices.Clone(d.ThemePaths)},
		})
	}
	return resources
}

// NotifyMCPServersChanged reports committed changes to extension-owned MCP
// registrations. Only server names cross the process boundary.
func (c *Catalog) NotifyMCPServersChanged(previous *Catalog) {
	if len(c.host.hooks[hookMCPServersChange]) == 0 {
		return
	}
	current, old := c.mcpServers(), previous.mcpServers()
	if maps.EqualFunc(current, old, bytes.Equal) {
		return
	}
	names := slices.Sorted(maps.Keys(current))
	if names == nil {
		names = []string{}
	}
	c.host.notifyHook(hookMCPServersChange, struct {
		Servers []string `json:"servers"`
	}{names})
}

func (c *Catalog) mcpServers() map[string][]byte {
	servers := make(map[string][]byte)
	for _, binding := range c.bindings {
		for name, definition := range binding.declarations.MCPServers {
			servers[name] = definition
		}
	}
	return servers
}

func (h *Host) Resources() []ResourceDeclarations { return h.catalog.Resources() }

func cloneDefinitions(definitions map[string]json.RawMessage) map[string]json.RawMessage {
	if definitions == nil {
		return nil
	}
	cloned := make(map[string]json.RawMessage, len(definitions))
	for name, definition := range definitions {
		cloned[name] = slices.Clone(definition)
	}
	return cloned
}

// ResourceUpdate is a proposed replacement for the sending process's declarations.
type ResourceUpdate struct {
	binding resourceBinding
}

// Apply validates names and returns a new catalog while the current one stays usable.
func (c *Catalog) Apply(update ResourceUpdate) (*Catalog, error) {
	for i, binding := range c.bindings {
		if binding.process == update.binding.process {
			bindings := slices.Clone(c.bindings)
			bindings[i] = update.binding
			return c.host.buildCatalog(bindings)
		}
	}
	return nil, errors.New("resource update belongs to a retired extension")
}

// SetResourceUpdater enables updates after the owning application publishes its catalog.
func (h *Host) SetResourceUpdater(update func(context.Context, ResourceUpdate) error) {
	for _, p := range h.processes {
		p.mu.Lock()
		if p.cancelResources != nil {
			p.cancelResources()
			p.cancelResources, p.resourceCtx = nil, nil
		}
		if update != nil {
			p.resourceCtx, p.cancelResources = context.WithCancel(p.lifetime)
		}
		p.updateResources = update
		p.mu.Unlock()
	}
}

// handleResourceUpdate keeps the reader available for replies to in-flight calls.
func (p *process) handleResourceUpdate(message wireMessage) {
	if message.ID == 0 {
		return
	}
	var next *declarations
	if err := json.Unmarshal(message.Params, &next); err != nil || next == nil {
		p.respond(message.ID, nil, &rpcError{Code: -32602, Message: "expected a resource declaration object"})
		return
	}
	p.mu.Lock()
	update := p.updateResources
	ctx := p.resourceCtx
	busy := p.updatingResources
	// Update IDs identify revisions dispatched to the process after publication.
	validID := message.ID > p.resourceRevision
	if update != nil && !busy && validID {
		p.updatingResources = true
		p.resourceRevision = message.ID
	}
	p.mu.Unlock()
	if !validID || busy || update == nil {
		p.respond(message.ID, nil, &rpcError{Code: -32000, Message: "resource updates require an active catalog, increasing IDs and one request at a time"})
		return
	}
	go func() {
		err := update(ctx, ResourceUpdate{resourceBinding{p, message.ID, *next}})
		p.mu.Lock()
		p.updatingResources = false
		p.mu.Unlock()
		if err != nil {
			p.respond(message.ID, nil, &rpcError{Code: -32000, Message: err.Error()})
		} else {
			p.respond(message.ID, struct{}{}, nil)
		}
	}()
}
