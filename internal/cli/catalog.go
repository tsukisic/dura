package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codemode"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/mcptools"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
)

type toolSession interface {
	SetTools([]agent.Tool) (<-chan struct{}, error)
}

// extensionGeneration is shared by catalog snapshots from the same processes.
type extensionGeneration struct {
	host *extensions.Host
	refs atomic.Int32
}

// toolGroup owns the external connections referenced by one execution catalog.
type toolGroup struct {
	generation       *extensionGeneration
	warming          *cacheWarmer
	detachCache      func()
	catalog          *extensions.Catalog
	base             *resources.Resources
	modelBase        *provider.Registry
	hooks            extensions.Hooks
	mcp              *mcptools.Manager
	startup          *mcptools.Startup
	stopMCP          context.CancelFunc
	mcpDone          chan struct{}
	startupWaited    bool
	startupNames     []string
	codeVersion      string
	discoveryHint    string
	discoveryWarning string
	refreshMCP       func(bool) error
	promoted         map[string]bool
	deferred         map[string]agent.Tool
	tools            []agent.Tool
	mu               sync.Mutex
	mounted          map[string]bool
	active           bool
}

func (g *toolGroup) close() error {
	if g.stopMCP != nil {
		g.stopMCP()
		<-g.mcpDone
	}
	if g.warming != nil {
		g.warming.stop()
		if g.detachCache != nil {
			g.detachCache()
		}
		g.warming.jobs.Wait()
	}
	var err error
	if g.mcp != nil {
		err = g.mcp.Close()
	}
	if gen := g.generation; gen != nil && gen.refs.Add(-1) == 0 {
		err = errors.Join(err, gen.host.Close())
	}
	return err
}

func splitSelection(text string) []string {
	var names []string
	for _, name := range strings.Split(text, ",") {
		if name = strings.TrimSpace(name); name != "" {
			names = append(names, name)
		}
	}
	return names
}

func (g *toolGroup) prepareTools(ctx context.Context, opts options, res *resources.Resources, target toolSession, scriptStore codemode.Store, declarations []extensions.ResourceDeclarations, mcpOptions mcptools.OpenOptions, startup bool, updateExecution func([]agent.Tool, string) error) error {
	g.promoted = make(map[string]bool)
	if opts.noTools {
		return nil
	}
	builtins, err := codingtools.New(res.CWD, []string{"read", "bash", "edit", "write", "grep", "find", "ls"})
	if err != nil {
		return err
	}
	if opts.noBuiltins {
		builtins = nil
	}
	var declaredServers []mcptools.ServerDeclarations
	for _, resource := range declarations {
		if len(resource.MCPServers) > 0 {
			declaredServers = append(declaredServers, mcptools.ServerDeclarations{Source: resource.Source, Servers: resource.MCPServers})
		}
	}
	if !opts.skipMCP() && (len(res.MCPPaths) > 0 || len(declaredServers) > 0) {
		if startup {
			g.startup, err = mcptools.PrepareStartup(res.CWD, res.Home, res.MCPPaths, declaredServers, mcpOptions)
			if err == nil {
				g.mcp = g.startup.Manager
			}
		} else {
			g.mcp, err = mcptools.OpenConfigured(ctx, res.CWD, res.Home, res.MCPPaths, declaredServers, mcpOptions)
		}
		if err != nil {
			return err
		}
	}
	build := func(updatePrompt bool) error {
		tools, mounted, deferred, err := g.buildTools(opts, res, target, scriptStore, builtins)
		if err != nil {
			return err
		}
		if g.active {
			if updatePrompt {
				hint, _ := g.describeMCPDiscovery(mounted, g.mcp.Catalog())
				err = updateExecution(tools, hint)
			} else {
				_, err = target.SetTools(tools)
			}
			if err != nil {
				return err
			}
		}
		g.tools, g.mounted, g.deferred = tools, mounted, deferred
		return nil
	}
	if err := build(false); err != nil {
		return err
	}
	if g.mcp != nil {
		g.refreshMCP = func(updatePrompt bool) error {
			g.mu.Lock()
			defer g.mu.Unlock()
			if !g.active {
				return nil
			}
			return build(updatePrompt)
		}
	}
	return nil
}

func (g *toolGroup) buildTools(opts options, res *resources.Resources, target toolSession, scriptStore codemode.Store, builtins []agent.Tool) ([]agent.Tool, map[string]bool, map[string]agent.Tool, error) {
	var mcpDirect []agent.Tool
	var indirect []mcptools.ToolInfo
	if g.mcp != nil {
		if g.startup != nil {
			mcpDirect = g.startup.Tools()
		} else {
			mcpDirect = g.mcp.Tools()
		}
		indirect = g.mcp.Catalog()
	}
	if g.startup != nil && g.startup.HasExposure(mcptools.Deferred) && !slices.ContainsFunc(mcpDirect, func(t agent.Tool) bool { return t.Spec().Name == "tool_search" }) {
		mcpDirect = append(mcpDirect, g.startup.DiscoveryTool(nil))
	}
	candidates := append(slices.Clone(builtins), mcpDirect...)
	var deferredNames []string
	for _, info := range indirect {
		if info.Exposure == mcptools.Deferred {
			deferredNames = append(deferredNames, info.Name)
		}
	}
	deferred := make(map[string]agent.Tool, len(deferredNames))
	if g.mcp != nil {
		for _, tool := range g.mcp.DeferredTools(deferredNames...) {
			deferred[tool.Spec().Name] = tool
			candidates = append(candidates, tool)
		}
	}
	defaults := []string{"read", "bash", "edit", "write"}
	if opts.noBuiltins {
		defaults = nil
	}
	selection, err := toolSelection(opts, res)
	if err != nil {
		return nil, nil, nil, err
	}
	if g.catalog != nil {
		for _, t := range g.catalog.Tools() {
			candidates = append(candidates, t)
			defaults = append(defaults, t.Spec().Name)
		}
	}
	codeAuto := g.mcp != nil && g.mcp.CodemodeEnabled()
	if slices.ContainsFunc(mcpDirect, func(t agent.Tool) bool { return t.Spec().Name == "tool_search" }) {
		defaults = append(defaults, "tool_search")
	}
	if codeAuto || g.startup != nil && g.startup.AutoCodemode() {
		defaults = append(defaults, "codemode")
	}
	if selection == nil && !opts.toolsExplicit {
		selection = defaults
	}
	// Reserve the codemode name for selection. Its final catalog contains
	// only enabled ordinary tools and permitted MCP script tools.
	code, err := codemode.New(nil)
	if err != nil {
		return nil, nil, nil, err
	}
	candidates = append(candidates, code)
	seen := make(map[string]bool, len(candidates))
	for _, candidate := range candidates {
		name := candidate.Spec().Name
		if seen[name] {
			return nil, nil, nil, fmt.Errorf("duplicate tool %q", name)
		}
		seen[name] = true
	}
	names, err := selectNames(candidates, defaults, selection, splitSelection(opts.excludeTools), g.active || g.startup != nil)
	if err != nil {
		return nil, nil, nil, err
	}
	var tools []agent.Tool
	mounted := make(map[string]bool)
	for _, t := range candidates {
		name := t.Spec().Name
		selected := names[name] || g.promoted[name]
		if slices.ContainsFunc(mcpDirect, func(other agent.Tool) bool { return other.Spec().Name == name }) && !matchesAny(opts.excludeTools, name) && name != "tool_search" && allowedMCP(selection, name) {
			selected = true
		}
		if !allowedMCP(selection, name) {
			selected = false
		}
		if name == "codemode" || !selected {
			continue
		}
		if name == "tool_search" && g.mcp != nil {
			promote := func(names []string) error { return g.promote(target, names, selection, opts.excludeTools) }
			if g.startup != nil {
				t = g.startup.DiscoveryTool(promote)
			} else {
				t = g.mcp.DiscoveryTool(promote)
			}
		}
		tools = append(tools, t)
		mounted[name] = true
	}
	if names["codemode"] {
		nested := slices.Clone(tools)
		nestedMounted := maps.Clone(mounted)
		buildCode := func() (agent.Tool, error) {
			callable := slices.Clone(nested)
			if g.mcp != nil {
				for _, t := range g.mcp.CodemodeTools() {
					name := t.Spec().Name
					if !nestedMounted[name] && !matchesAny(opts.excludeTools, name) && allowedMCP(selection, name) {
						callable = append(callable, t)
					}
				}
			}
			callable, err := g.hooks.WrapTools(callable)
			if err != nil {
				return nil, err
			}
			return newScriptTool(callable, scriptStore, res)
		}
		code, err := buildCode()
		if err != nil {
			return nil, nil, nil, err
		}
		if g.startup != nil {
			if !g.active {
				g.codeVersion = code.(interface{ DurableToolVersion() string }).DurableToolVersion()
			}
			code = waitingCodemode{Tool: code, startup: g.startup, build: buildCode, version: g.codeVersion}
		}
		tools = append(tools, code)
		mounted["codemode"] = true
	}
	if !g.active {
		for _, p := range selection {
			if p = strings.TrimPrefix(p, "+"); strings.HasPrefix(p, "mcp__") && !matchesAny(opts.excludeTools, p) {
				g.startupNames = append(g.startupNames, p)
			}
		}
		g.discoveryHint, g.discoveryWarning = g.describeMCPDiscovery(mounted, indirect)
	}
	tools, err = g.hooks.WrapTools(tools)
	return tools, mounted, deferred, err
}

func toolSelection(opts options, res *resources.Resources) ([]string, error) {
	if !opts.toolsExplicit {
		if raw, ok := res.Settings["defaultTools"]; ok {
			var configured []string
			if err := json.Unmarshal(raw, &configured); err != nil {
				return nil, fmt.Errorf("defaultTools: %w", err)
			}
			if configured != nil {
				return configured, nil
			}
		}
		return nil, nil
	}
	return splitSelection(opts.tools), nil
}

func hasMCPFilter(patterns []string) bool {
	return slices.ContainsFunc(patterns, func(p string) bool { return strings.HasPrefix(strings.TrimLeft(p, "+-"), "mcp__") })
}

func matchesAny(csv, name string) bool {
	for _, p := range splitSelection(csv) {
		if ok, _ := path.Match(p, name); ok {
			return true
		}
	}
	return false
}

func selectNames(tools []agent.Tool, defaults, selection, exclusions []string, pendingMCP bool) (map[string]bool, error) {
	selected := make(map[string]bool)
	changes := len(selection) > 0 && (strings.HasPrefix(selection[0], "+") || strings.HasPrefix(selection[0], "-"))
	if changes {
		for _, name := range defaults {
			selected[name] = true
		}
	}
	for _, p := range selection {
		change := strings.HasPrefix(p, "+") || strings.HasPrefix(p, "-")
		if change != changes {
			return nil, errors.New("use either a tool allowlist or +/- changes")
		}
		enable := !strings.HasPrefix(p, "-")
		if change {
			p = p[1:]
		}
		matched := false
		for _, tool := range tools {
			name := tool.Spec().Name
			ok, err := path.Match(p, name)
			if err != nil {
				return nil, fmt.Errorf("invalid tool pattern %q: %w", p, err)
			}
			if ok {
				selected[name] = enable
				matched = true
			}
		}
		if !matched && !strings.ContainsAny(p, "*?[") && !(pendingMCP && strings.HasPrefix(p, "mcp__")) {
			return nil, fmt.Errorf("unknown tool %q", p)
		}
	}
	for name := range selected {
		for _, p := range exclusions {
			if ok, _ := path.Match(p, name); ok {
				delete(selected, name)
				break
			}
		}
	}
	return selected, nil
}

func (g *toolGroup) promote(target toolSession, names, selection []string, exclude string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.active {
		return errors.New("tool catalog was replaced; search again")
	}
	var added []agent.Tool
	for _, name := range names {
		if tool := g.deferred[name]; tool != nil && !g.mounted[name] && !matchesAny(exclude, name) && allowedMCP(selection, name) {
			added = append(added, tool)
		}
	}
	if len(added) > 0 {
		added, err := g.hooks.WrapTools(added)
		if err != nil {
			return err
		}
		tools := append(slices.Clone(g.tools), added...)
		if _, err := target.SetTools(tools); err != nil {
			return err
		}
		g.tools = tools
		for _, tool := range added {
			name := tool.Spec().Name
			g.mounted[name] = true
			g.promoted[name] = true
		}
	}
	return nil
}

func allowedMCP(selection []string, name string) bool {
	if !strings.HasPrefix(name, "mcp__") || !hasMCPFilter(selection) {
		return true
	}
	enabled := strings.HasPrefix(selection[0], "+") || strings.HasPrefix(selection[0], "-")
	for _, p := range selection {
		if matched, _ := path.Match(strings.TrimLeft(p, "+-"), name); matched {
			enabled = !strings.HasPrefix(p, "-")
		}
	}
	return enabled
}
