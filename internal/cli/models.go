package cli

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/internal/providercap"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
)

type modelRoutes struct {
	registry       *modelCatalog
	direct         *provider.Config
	directProvider string
	home           string
	newProvider    func(provider.Config) (agent.Provider, error)
	llama          atomic.Pointer[llamaCatalog]
	warming        atomic.Pointer[cacheWarmer]
}

type modelCatalog struct {
	base *provider.Registry
	live atomic.Pointer[provider.Registry]
}

func (c *modelCatalog) current() *provider.Registry {
	if registry := c.live.Load(); registry != nil {
		return registry
	}
	return c.base
}

func (c *modelCatalog) List() []provider.Model { return c.current().List() }

func (c *modelCatalog) Resolve(selector string) (provider.Model, error) {
	return c.current().Resolve(selector)
}

func withExtensionModels(registry *provider.Registry, resources []extensions.ResourceDeclarations) (*provider.Registry, error) {
	for _, resource := range resources {
		for name := range resource.Providers {
			if !authProviderName.MatchString(name) {
				return nil, fmt.Errorf("extension %s: invalid provider name %q", resource.Source, name)
			}
			if name == llamaProvider {
				return nil, fmt.Errorf("extension %s: provider %q is reserved for the llama.cpp router", resource.Source, name)
			}
		}
		var err error
		registry, err = registry.WithExtensionCallbacks(resource.Providers, resource.StreamModel)
		if err != nil {
			return nil, fmt.Errorf("extension %s: %w", resource.Source, err)
		}
	}
	return registry, nil
}

func modelSetup(o options, cwd, home string) (*modelRoutes, string, error) {
	trusted, err := o.effectiveTrust(cwd, home)
	if err != nil {
		return nil, "", err
	}
	reg, err := loadModelRegistry(cwd, home, trusted)
	if err != nil {
		return nil, "", err
	}
	r := &modelRoutes{registry: &modelCatalog{base: reg}, home: home}
	if o.listModels {
		return r, "", nil
	}
	cfg, model, err := o.providerConfig()
	if err != nil {
		return nil, "", err
	}
	if o.explicitEndpoint() {
		if o.apiKey != "" {
			cfg.APIKey = o.apiKey
		}
		if _, err := provider.New(cfg); err != nil {
			return nil, "", err
		}
		r.direct = &cfg
		r.directProvider = o.providerName
		if r.directProvider == "" {
			r.directProvider = directAuthProvider(cfg)
		}
		if _, err := authScopeForConfig(r.directProvider, cfg); err != nil {
			return nil, "", err
		}
		if o.thinking != "" {
			if _, err := provider.ParseThinkingLevel(o.thinking); err != nil {
				return nil, "", err
			}
			id, _ := splitLevel(model)
			model = id + ":" + o.thinking
		}
		return r, model, nil
	}
	return r, model, nil
}

func (o options) initialRegistryModel(reg *provider.Registry, fallback string) (string, error) {
	if o.model != "" && o.providerName != "" {
		return o.providerName + "/" + o.model, nil
	}
	if o.model != "" {
		return o.model, nil
	}
	if o.providerName != "" {
		if preferred := reg.PreferredEndpointModel(o.providerName); preferred != "" {
			return preferred, nil
		}
		return o.providerName + "/" + fallback, nil
	}
	if o.modelsExplicit {
		if scoped := splitSelection(o.models); len(scoped) != 0 {
			return scoped[0], nil
		}
	}
	if o.modelPreferences.DefaultModel != "" {
		return o.modelPreferences.DefaultModel, nil
	}
	if !o.modelsExplicit && len(o.modelPreferences.ScopedModels) != 0 {
		return o.modelPreferences.ScopedModels[0], nil
	}
	if preferred := reg.PreferredEndpointModel(""); preferred != "" {
		return preferred, nil
	}
	if name := reg.DefaultEndpoint(); name != "" {
		return "", fmt.Errorf("no discovered or configured models for endpoint %q; run gopi connect URL or specify --model", name)
	}
	return fallback, nil
}

func usableModelPreferences(saved modelPreferences, routes *modelRoutes, registry *provider.Registry, stderr io.Writer) modelPreferences {
	var usable modelPreferences
	if saved.DefaultModel != "" {
		selector, err := routes.resolveIn(saved.DefaultModel, registry)
		if err != nil {
			fmt.Fprintf(stderr, "Saved default model %q is unavailable: %v\n", saved.DefaultModel, err)
		} else {
			usable.DefaultModel = selector
		}
	}
	for _, savedSelector := range saved.ScopedModels {
		selector, err := routes.resolveIn(savedSelector, registry)
		if err != nil {
			fmt.Fprintf(stderr, "Saved rotation model %q is unavailable: %v\n", savedSelector, err)
			continue
		}
		usable.ScopedModels = append(usable.ScopedModels, selector)
	}
	return usable
}

func (r *modelRoutes) availableModels(current provider.Model) []provider.Model {
	models := r.list()
	if !r.registry.current().HasEndpointProfiles() {
		return models
	}
	stored := make(map[apiKeyScope]bool)
	return slices.DeleteFunc(models, func(model provider.Model) bool {
		if sameModel(model, current) || model.BaseURL != "" || model.FromExtension() ||
			defaultAuthEndpoint(model.Provider) == "" {
			return false
		}
		config := model.Config()
		if config.APIKey != "" {
			return false
		}
		scope, err := authScopeForConfig(model.Provider, config)
		if err != nil {
			return true
		}
		if configured, checked := stored[scope]; checked {
			return !configured
		}
		key, _ := scope.storedKey(r.home)
		stored[scope] = key != ""
		return key == ""
	})
}

func modelConfigPaths(cwd, home string, trusted bool) []string {
	paths := []string{provider.ModelConfigPath(home)}
	if trusted {
		paths = append(paths, provider.ModelConfigPath(filepath.Join(cwd, resources.ProjectDir)))
	}
	return paths
}

func loadModelRegistry(cwd, home string, trusted bool) (*provider.Registry, error) {
	return provider.LoadCachedRegistry(home, modelConfigPaths(cwd, home, trusted)...)
}

func (r *modelRoutes) resolve(selector string) (string, error) {
	return r.resolveIn(selector, r.registry.current())
}

func (r *modelRoutes) resolveIn(selector string, registry *provider.Registry) (string, error) {
	llama := strings.HasPrefix(selector, llamaProvider+"/")
	if r.direct == nil || llama {
		resolve := registry.Resolve
		if llama {
			resolve = r.lookup
		}
		model, err := resolve(selector)
		if err != nil {
			return "", err
		}
		return model.Selector(), nil
	}
	id, _ := splitLevel(selector)
	if id == "" {
		return "", fmt.Errorf("model ID required")
	}
	return selector, nil
}

func splitLevel(selector string) (string, provider.ThinkingLevel) {
	i := strings.LastIndexByte(selector, ':')
	if i < 0 {
		return selector, provider.ThinkingDefault
	}
	level, err := provider.ParseThinkingLevel(selector[i+1:])
	if err != nil {
		return selector, provider.ThinkingDefault
	} // Local model IDs can contain a colon.
	return selector[:i], level
}

func (r *modelRoutes) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return r.stream(ctx, req, emit, r.registry.current(), nil)
}

// modelExecution holds the model registry published with a tool generation.
type modelExecution struct {
	routes   *modelRoutes
	registry *provider.Registry
	warming  *cacheWarmer
}

func (e modelExecution) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return e.routes.stream(ctx, req, emit, e.registry, e.warming)
}

func (e modelExecution) ModelContextWindow(selector string) int {
	if e.routes.direct != nil {
		return 0
	}
	model, err := e.registry.Resolve(selector)
	if err != nil {
		return 0
	}
	return model.ContextWindow
}

func (r *modelRoutes) DeferredProviderFor(selector string) agent.DeferredProvider {
	return r.deferredProvider(selector, r.registry.current())
}

func (e modelExecution) DeferredProviderFor(selector string) agent.DeferredProvider {
	return e.routes.deferredProvider(selector, e.registry)
}

func (r *modelRoutes) deferredProvider(selector string, registry *provider.Registry) agent.DeferredProvider {
	route, err := r.route(selector, registry)
	if err != nil {
		return nil
	}
	if deferred := providercap.Deferred[agent.DeferredProvider](route.client, route.modelID); deferred != nil {
		return deferredModelRoute{route: route, deferred: deferred}
	}
	return nil
}

type deferredModelRoute struct {
	route    modelRoute
	deferred agent.DeferredProvider
}

func (r deferredModelRoute) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return r.route.stream(ctx, req, emit)
}

func (r deferredModelRoute) PollDeferred(ctx context.Context, _ string, token string, emit func(agent.Block) error) (agent.Reply, error) {
	reply, err := r.deferred.PollDeferred(ctx, r.route.modelID, token, emit)
	return reply, redactAPIKeyError(err, r.route.apiKey)
}

func (r deferredModelRoute) CancelDeferred(ctx context.Context, _ string, token string) error {
	return redactAPIKeyError(r.deferred.CancelDeferred(ctx, r.route.modelID, token), r.route.apiKey)
}

type modelRoute struct {
	model   provider.Model
	modelID string
	client  agent.Provider
	apiKey  string
}

func (r modelRoute) stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	req.Model = r.modelID
	if r.model.IsCallback() {
		return r.model.StreamCallback(ctx, req, emit)
	}
	reply, err := r.client.Stream(ctx, req, emit)
	return reply, redactAPIKeyError(err, r.apiKey)
}

func (r *modelRoutes) stream(ctx context.Context, req agent.Request, emit func(agent.Block) error, registry *provider.Registry, warming *cacheWarmer) (agent.Reply, error) {
	run := warming.begin(req.Model)
	route, err := r.route(req.Model, registry)
	if err != nil {
		return agent.Reply{}, err
	}
	reply, err := route.stream(ctx, req, emit)
	if client, ok := route.client.(*provider.Client); ok && err == nil && ctx.Err() == nil {
		req.Model = route.modelID
		warming.record(run, client, req, route.model, reply)
	}
	return reply, err
}

func (r *modelRoutes) route(selector string, registry *provider.Registry) (modelRoute, error) {
	var cfg provider.Config
	var name string
	var endpointKeyOnly bool
	var route modelRoute
	llama := strings.HasPrefix(selector, llamaProvider+"/")
	if r.direct != nil && !llama {
		cfg = *r.direct
		name = r.directProvider
		route.modelID, cfg.Thinking = splitLevel(selector)
	} else {
		resolve := registry.Resolve
		if llama {
			resolve = r.lookup
		}
		model, err := resolve(selector)
		if err != nil {
			return modelRoute{}, err
		}
		route.model, route.modelID = model, model.ID
		if model.IsCallback() {
			return route, nil
		}
		cfg, name = model.Config(), model.Provider
		endpointKeyOnly = model.FromExtension() || model.UsesEndpointProfile()
		if llama {
			var router llamaRouter
			if catalog := r.llama.Load(); catalog != nil {
				router = catalog.router
			} else if cfg.APIKey == "" {
				router, err = r.llamaRouter()
				if err != nil {
					return modelRoute{}, err
				}
			}
			if cfg.BaseURL == router.baseURL+"/v1" {
				if cfg.APIKey == "" {
					cfg.APIKey = router.apiKey
				}
				cfg.HTTPClient = &llamaHTTPClient
			}
		}
	}
	if cfg.APIKey == "" {
		scope, err := authScopeForConfig(name, cfg)
		if err != nil {
			return modelRoute{}, err
		}
		if endpointKeyOnly {
			// A provider-wide key does not name an endpoint the user approved.
			cfg.APIKey, err = readStoredAPIKey(scope.path(r.home))
		} else {
			cfg.APIKey, err = scope.storedKey(r.home)
		}
		if err != nil {
			return modelRoute{}, err
		}
	}
	var err error
	if r.newProvider != nil {
		route.client, err = r.newProvider(cfg)
	} else {
		route.client, err = provider.New(cfg)
	}
	route.apiKey = cfg.APIKey
	return route, err
}

type redactedCredentialError struct {
	message string
	cause   error
}

func (e redactedCredentialError) Error() string { return e.message }
func (e redactedCredentialError) Unwrap() error { return e.cause }

func redactAPIKeyError(err error, key string) error {
	if err == nil || key == "" || !strings.Contains(err.Error(), key) {
		return err
	}
	var apiErr *provider.APIError
	if errors.As(err, &apiErr) {
		safe := *apiErr
		safe.Code = strings.ReplaceAll(safe.Code, key, "[redacted]")
		safe.Message = strings.ReplaceAll(safe.Message, key, "[redacted]")
		return &safe
	}
	return redactedCredentialError{message: strings.ReplaceAll(err.Error(), key, "[redacted]"), cause: err}
}

// SelectModel validates extension overrides using this execution snapshot.
func (e modelExecution) SelectModel(current string, selector, thinking *string) (string, error) {
	if e.routes.direct == nil {
		return e.registry.SelectModel(current, selector, thinking)
	}
	if selector != nil {
		return "", errors.New("provider: model override requires a registered model route")
	}
	if thinking == nil {
		return current, nil
	}
	level, err := provider.ParseThinkingLevel(*thinking)
	if err != nil {
		return "", err
	}
	if level == provider.ThinkingDefault {
		return "", errors.New("provider: thinking override must name a level")
	}
	id, _ := splitLevel(current)
	return id + ":" + string(level), nil
}

func (e modelExecution) ModelRouteVersion(selector string) string {
	if e.routes.direct != nil && !strings.HasPrefix(selector, llamaProvider+"/") {
		cfg := *e.routes.direct
		cfg.APIKey, cfg.HTTPClient = "", nil
		identity, _ := json.Marshal(cfg)
		return fmt.Sprintf("%x", sha256.Sum256(identity))
	}
	return e.registry.ModelRouteVersion(selector)
}
