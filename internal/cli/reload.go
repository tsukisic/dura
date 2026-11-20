package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codemode"
	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/internal/preferences"
	"github.com/tsukisic/gopi/mcptools"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

type toolHost struct {
	options   options
	cwd, home string
	stderr    io.Writer
	provider  agent.Provider
	target    interface {
		sdk.Conversation
		toolSession
		SetExecution(agent.Provider, string, []agent.Tool) (<-chan struct{}, error)
		Controls() *session.Controls
	}
	commands    *commandSet
	scriptStore codemode.Store
	cacheClock  cacheClock
	ui          *sdk.UI
	updateCtx   context.Context
	stopUpdates context.CancelFunc

	mu           sync.Mutex
	current      *toolGroup
	retired      sync.WaitGroup
	closed       bool
	pendingTrust bool

	eventMu         sync.Mutex
	eventGeneration *extensionGeneration
	turnGeneration  *extensionGeneration
	turnDone        chan struct{}
	detachEvents    func()
}

func (h *toolHost) reload(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return errors.New("tool host is closed")
	}
	options := h.options
	if h.pendingTrust || options.sessionTrust == trustEmpty {
		options.sessionTrust = trustUnresolved
	}
	trust, _, err := options.resolveProjectTrust(h.cwd, h.home)
	if err != nil {
		return err
	}
	options.sessionTrust = trust
	base, err := options.loadResources(h.cwd, h.home)
	if err != nil {
		return err
	}
	reason := "startup"
	if h.current != nil {
		reason = "reload"
	}
	if err := errors.Join(base.Diagnostics...); err != nil {
		if h.current != nil {
			return err
		}
		fmt.Fprintln(h.stderr, err)
	}
	if err := refreshModelEndpoints(ctx, h.options, base.Home, h.stderr); err != nil {
		return err
	}
	modelBase, err := loadModelRegistry(base.CWD, base.Home, base.Trusted)
	if err != nil {
		return err
	}
	generation, err := startExtensionGeneration(ctx, base, h.ui)
	if err != nil {
		return err
	}
	catalog, err := generation.discover(ctx, base.CWD, reason, h.options.flagOverrides)
	if err != nil {
		return errors.Join(err, generation.host.Close())
	}
	if err := h.install(ctx, base, generation, catalog, modelBase, nil, trust); err != nil {
		return err
	}
	h.pendingTrust = false
	return nil
}

func startExtensionGeneration(ctx context.Context, base *resources.Resources, ui *sdk.UI) (*extensionGeneration, error) {
	if len(base.Extensions) == 0 {
		return nil, nil
	}
	host, err := extensions.OpenWithStagedUI(ctx, base.CWD, base.Extensions, ui)
	if err != nil {
		return nil, err
	}
	return &extensionGeneration{host: host}, nil
}

func (g *extensionGeneration) discover(ctx context.Context, cwd, reason string, values extensions.FlagOverrides) (*extensions.Catalog, error) {
	if g == nil {
		return nil, nil
	}
	var opts options
	if err := checkExtensionFlags(newOptionsFlagSet(&opts, io.Discard), g.host.Flags()); err != nil {
		return nil, err
	}
	if err := g.host.SetFlags(ctx, values); err != nil {
		return nil, err
	}
	return g.host.Catalog().Discover(ctx, cwd, reason)
}

func (h *toolHost) update(ctx context.Context, generation *extensionGeneration, update extensions.ResourceUpdate) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(h.updateCtx, cancel)
	defer stop()

	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.updateCtx.Err(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if h.closed || h.current == nil || h.current.generation != generation {
		return errors.New("extension generation has been replaced")
	}
	catalog, err := h.current.catalog.Apply(update)
	if err != nil {
		return err
	}
	return h.install(ctx, h.current.base, generation, catalog, h.current.modelBase, nil, h.options.sessionTrust)
}

// install prepares the replacement before publishing it through the workspace.
func (h *toolHost) install(ctx context.Context, base *resources.Resources, generation *extensionGeneration, catalog *extensions.Catalog, modelBase, registry *provider.Registry, trust projectTrust) error {
	return h.installExecution(ctx, base, generation, catalog, modelBase, registry, trust, "", nil)
}

func (h *toolHost) installExecution(ctx context.Context, base *resources.Resources, generation *extensionGeneration, catalog *extensions.Catalog, modelBase, registry *provider.Registry, trust projectTrust, model string, switchSession workspace.SwitchExecution) (err error) {
	g := &toolGroup{generation: generation, catalog: catalog, base: base, modelBase: modelBase}
	if generation != nil {
		generation.refs.Add(1)
		g.hooks = generation.host.Hooks()
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, g.close())
		}
	}()
	var declarations []extensions.ResourceDeclarations
	if catalog != nil {
		declarations = catalog.Resources()
	}
	res, err := h.options.extensionResources(base, declarations)
	if err != nil {
		return err
	}
	if catalog != nil {
		reserved := h.commands.builtinCommandNames()
		for _, prompt := range res.Prompts[len(base.Prompts):] {
			if slices.Contains(reserved, prompt.Name) {
				return fmt.Errorf("extension prompt /%s conflicts with a built-in command", prompt.Name)
			}
		}
		for _, name := range catalog.Names() {
			if slices.Contains(reserved, name) || slices.ContainsFunc(res.Prompts, func(p resources.Prompt) bool { return p.Name == name }) {
				return fmt.Errorf("extension command /%s conflicts with another command", name)
			}
		}
	}
	if h.options.verbose {
		fmt.Fprintf(h.stderr, "%d context files, %d skills, %d prompt templates, %d extensions, %d MCP configs\n", len(res.Context), len(res.Skills), len(res.Prompts), len(res.Extensions), len(res.MCPPaths))
	}
	mode := agent.ToolExecutionMode(h.options.toolExecution)
	if mode == "" {
		if raw := res.Settings["toolExecution"]; raw != nil {
			if err := json.Unmarshal(raw, &mode); err != nil {
				return fmt.Errorf("toolExecution: %w", err)
			}
		}
	}
	if err := mode.Validate(); err != nil {
		return err
	}
	cacheMode, err := cacheWarmingMode(res, h.options.offline)
	if err != nil {
		return err
	}
	keys, err := loadKeybindings(res)
	if err != nil {
		return err
	}
	if h.scriptStore == nil {
		h.scriptStore = newSessionScriptStore(h.target)
	}
	replacement := h.provider
	routes, hasRoutes := h.provider.(*modelRoutes)
	if hasRoutes {
		if registry == nil {
			registry, err = withExtensionModels(modelBase, declarations)
			if err != nil {
				return err
			}
		}
		if cacheMode != "off" && routes.direct == nil && slices.ContainsFunc(registry.List(), func(m provider.Model) bool {
			return m.PromptCache != nil && m.PromptCache.Short > 10 && (m.API == provider.OpenAIResponses || m.API == provider.OpenAIChatCompletions)
		}) {
			clock := h.cacheClock
			if clock.now == nil {
				clock = realCacheClock
			}
			g.warming = &cacheWarmer{clock: clock, mode: cacheMode, model: h.commands.session.Model}
			if generation != nil {
				g.warming.host = generation.host
			}
		}
		replacement = modelExecution{routes: routes, registry: registry, warming: g.warming}
	}
	executionProvider := g.hooks.WrapProvider(replacement)
	updateExecution := func(tools []agent.Tool, hint string) error {
		system := res.SystemPromptWithReader(defaultCodingPrompt(tools), skillReader(tools)) + hint
		_, err := h.target.SetExecution(executionProvider, system, tools)
		return err
	}
	mcpOptions := mcptools.OpenOptions{LocalOnly: h.options.offline}
	startup := h.current == nil || switchSession != nil
	if startup {
		mcpOptions.OnServerError = func(err error) { h.reportMCP(err.Error(), "warning") }
	}
	if err := g.prepareTools(ctx, h.options, res, h.target, h.scriptStore, declarations, mcpOptions, startup, updateExecution); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	h.commands.modelControlMu.Lock()
	defer h.commands.modelControlMu.Unlock()
	if h.current != nil && switchSession == nil && hasRoutes && routes.direct == nil && (!h.current.base.Trusted || base.Trusted) {
		selector := h.commands.session.Model()
		if selected, err := routes.registry.Resolve(selector); err == nil && (selected.FromExtension() || selected.UsesEndpointProfile()) {
			if _, err := registry.Resolve(selector); err != nil {
				return fmt.Errorf("reload would remove the selected model %q, select another model before reloading or updating resources: %w", selector, err)
			}
		}
	}
	old := h.current
	if old != nil {
		old.mu.Lock()
		defer old.mu.Unlock()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	h.commands.mu.Lock()
	defer h.commands.mu.Unlock()
	settings := h.commands.preferences
	if old == nil || old.base != base {
		settings, err = h.options.configuredPreferences(res)
		if err != nil {
			return err
		}
	}
	theme := h.commands.theme
	if switchSession != nil || h.options.themeExplicit || res.ProjectSetting(preferences.Theme) {
		theme = ""
	}
	selectedTheme := theme
	if h.options.themeExplicit {
		selectedTheme = settings.Theme
	}
	if selectedTheme != "" && selectedTheme != preferences.DefaultTheme {
		if _, ok := res.Theme(selectedTheme); !ok {
			if old == nil || !old.base.Trusted || base.Trusted {
				return fmt.Errorf("unknown theme %q", selectedTheme)
			}
			theme = ""
			if h.options.themeExplicit {
				settings.Theme = preferences.DefaultTheme
			}
		}
	}
	if g.warming != nil {
		g.detachCache = h.target.Subscribe(g.warming.onEvent)
	}
	system := res.SystemPromptWithReader(defaultCodingPrompt(g.tools), skillReader(g.tools)) + g.discoveryHint
	h.eventMu.Lock()
	var done <-chan struct{}
	if switchSession != nil {
		done, err = switchSession(model, executionProvider, system, g.tools)
	} else {
		done, err = h.target.SetExecution(executionProvider, system, g.tools)
	}
	var turnDone <-chan struct{}
	if err == nil {
		if old != nil && old.generation != generation && h.turnGeneration == old.generation {
			turnDone = h.turnDone
		}
		h.eventGeneration = generation
	}
	h.eventMu.Unlock()
	if err != nil {
		return err
	}
	if h.detachEvents == nil {
		h.detachEvents = h.target.Subscribe(h.onEvent)
	}
	if old != nil {
		old.warming.stop()
	}
	// mode was validated before publication.
	_ = h.target.Controls().SetToolExecution(mode)
	applyGenerationPreferences(h.target.Controls(), &h.commands.preferences, settings)
	h.commands.preferences = settings
	if hasRoutes {
		routes.registry.live.Store(registry)
		routes.warming.Store(g.warming)
		if routes.direct == nil {
			var scoped []provider.Model
			for _, entry := range h.commands.scopedModels {
				if resolved, err := registry.Resolve(entry.Selector()); err == nil {
					scoped = append(scoped, resolved)
				}
			}
			h.commands.scopedModels = scoped
		}
	}
	replacedProcesses := old == nil || old.generation != generation
	if old != nil {
		old.active = false
		if replacedProcesses && old.generation != nil {
			old.generation.host.RetireAutocomplete()
			old.generation.host.SetResourceUpdater(nil)
		}
		h.retired.Go(func() {
			<-done
			if turnDone != nil {
				<-turnDone
			}
			if err := old.close(); err != nil {
				fmt.Fprintln(h.stderr, err)
			}
		})
	}
	g.active = true
	h.current = g
	if replacedProcesses && generation != nil {
		generation.host.PublishUI()
		generation.host.SetResourceUpdater(func(ctx context.Context, update extensions.ResourceUpdate) error {
			return h.update(ctx, generation, update)
		})
	}
	if switchSession != nil {
		h.cwd = res.CWD
		h.pendingTrust = false
		if h.options.sessionDir == "" {
			h.commands.dir = sessionDirectory(h.home, res.CWD)
		}
	}
	h.commands.keys = keys
	h.commands.res = res
	h.commands.theme = theme
	h.commands.projectTrusted = trust == trustAllowed || trust == trustEmpty
	h.options.sessionTrust = trust
	h.commands.external = nil
	if catalog != nil {
		h.commands.external = catalog
		if !replacedProcesses && !h.options.skipMCP() && !h.options.noTools {
			catalog.NotifyMCPServersChanged(old.catalog)
		}
	}
	if g.discoveryWarning != "" {
		h.reportMCP(g.discoveryWarning, "warning")
	}
	g.startMCP(h.updateCtx)
	return nil
}

// Route a turn's events to its owner through settlement, even if the engine
// releases the turn's tool catalog before publishing the final event.
func (h *toolHost) onEvent(event agent.Event) {
	h.eventMu.Lock()
	defer h.eventMu.Unlock()
	if event.Type == agent.EventTurnStart && h.turnDone == nil {
		h.turnGeneration = h.eventGeneration
		h.turnDone = make(chan struct{})
	}
	generation := h.eventGeneration
	if h.turnDone != nil {
		generation = h.turnGeneration
	}
	if generation != nil {
		generation.host.OnEvent(event)
	}
	if h.turnDone != nil && (event.Type == agent.EventTurnEnd || event.Type == agent.EventAgentEnd) {
		h.finishEventTurn()
	}
}

func (h *toolHost) finishEventTurn() {
	close(h.turnDone)
	h.turnDone, h.turnGeneration = nil, nil
}

func (h *toolHost) close() error {
	h.stopUpdates()
	h.mu.Lock()
	h.closed = true
	g := h.current
	if h.detachEvents != nil {
		h.detachEvents()
	}
	h.eventMu.Lock()
	h.eventGeneration = nil
	if h.turnDone != nil {
		h.finishEventTurn()
	}
	h.eventMu.Unlock()
	h.mu.Unlock()
	var err error
	if g != nil {
		err = g.close()
	}
	h.retired.Wait()
	return err
}

func (h *toolHost) prepareMCP(ctx context.Context) error {
	h.mu.Lock()
	g := h.current
	h.mu.Unlock()
	if g == nil {
		return nil
	}
	return g.waitForMCP(ctx, h.reportMCP, mcpStartupWait)
}
