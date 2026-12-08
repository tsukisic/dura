package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/internal/providercap"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/resources"
	"github.com/tsukisic/dura/workspace"
)

type modelRoutes struct {
	registry    atomic.Pointer[provider.Registry]
	newProvider func(provider.Config) (agent.Provider, error)
}

func newModelRoutes(registry *provider.Registry) *modelRoutes {
	routes := &modelRoutes{}
	routes.registry.Store(registry)
	return routes
}

const defaultModel = "openai/gpt-6.2-sol"

func modelSetup(ctx context.Context, o options, cwd, home string, stderr io.Writer) (*modelRoutes, string, error) {
	trusted, err := o.effectiveTrust(cwd, home)
	if err != nil {
		return nil, "", err
	}
	paths := modelConfigPaths(cwd, home, trusted)
	var reg *provider.Registry
	if o.offline {
		reg, err = provider.LoadRegistry(paths...)
	} else {
		var discoveryErr error
		reg, discoveryErr, err = provider.LoadDiscoveredRegistry(ctx, paths...)
		if discoveryErr != nil && ctx.Err() == nil {
			_, _ = fmt.Fprintln(stderr, discoveryErr)
		}
	}
	if err != nil {
		return nil, "", err
	}
	key := o.apiKey
	if o.endpoint != "" {
		api := provider.API(o.api)
		if api == "" {
			api = provider.OpenAIResponses
			if o.deepSeekThinking {
				api = provider.OpenAIChatCompletions
			}
		}
		if o.providerName == "" {
			o.providerName = "custom"
		}
		discoveryErr, err := reg.ConfigureCLI(ctx, o.providerName, provider.Config{
			API: api, BaseURL: o.endpoint, APIKey: key, DeepSeekThinking: o.deepSeekThinking,
		}, !o.offline, o.api != "" || o.deepSeekThinking)
		if err != nil {
			return nil, "", redactAPIKeyError(err, key)
		}
		if discoveryErr != nil && ctx.Err() == nil {
			_, _ = fmt.Fprintf(stderr, "model discovery for %s: %v\n", o.providerName, discoveryErr)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	routes := newModelRoutes(reg)
	if o.listModels {
		return routes, "", nil
	}
	if o.providerName != "" && !reg.HasProvider(o.providerName) {
		return nil, "", fmt.Errorf("provider: unknown endpoint %q", o.providerName)
	}
	selector := o.initialModel(reg, key != "")
	if selector == "" {
		return routes, "", nil
	}
	model, err := reg.Resolve(selector)
	if err != nil {
		return nil, "", err
	}
	if o.endpoint == "" && (o.api != "" || key != "" || o.deepSeekThinking) {
		api := provider.API(o.api)
		if api == "" && o.deepSeekThinking {
			api = provider.OpenAIChatCompletions
		}
		if err := reg.OverrideModel(model, api, key, o.deepSeekThinking); err != nil {
			return nil, "", redactAPIKeyError(err, key)
		}
	}
	var thinking *string
	if o.thinking != "" {
		thinking = &o.thinking
	}
	selector, err = reg.SelectModel(selector, nil, thinking)
	return routes, selector, err
}

func savedModelOrError(ctx context.Context, path string, recoverPending bool, o options, registry *provider.Registry) (string, error) {
	model, err := workspace.ReadSavedModel(ctx, path, recoverPending)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if model != "" {
		return model, nil
	}
	endpointName := o.providerName
	if endpointName == "" {
		endpointName = registry.DefaultEndpoint()
	}
	return "", fmt.Errorf("no discovered or configured models for endpoint %q; specify --model", endpointName)
}

func (o options) initialModel(reg *provider.Registry, keyOverride bool) string {
	name := o.providerName
	if o.model != "" {
		if name != "" {
			return qualifyModel(name, o.model)
		}
		if reg.DefaultEndpoint() != "" {
			return reg.DefaultSelector(o.model)
		}
		if _, err := reg.Resolve(o.model); !errors.Is(err, provider.ErrUnknownModel) {
			return o.model
		}
		if endpoint, _, qualified := strings.Cut(o.model, "/"); qualified && reg.HasProvider(endpoint) {
			return o.model
		}
		if o.deepSeekThinking {
			return qualifyModel("deepseek", o.model)
		}
		if o.api != "" || keyOverride {
			return qualifyModel("openai", o.model)
		}
		return o.model
	}
	if name == "deepseek" || o.deepSeekThinking && name == "" && reg.DefaultEndpoint() == "" {
		return "deepseek/deepseek-flash"
	}
	if name == "openai" {
		return defaultModel
	}
	if name != "" || reg.DefaultEndpoint() != "" {
		return reg.PreferredEndpointModel(name)
	}
	if os.Getenv("OPENAI_API_KEY") == "" && os.Getenv("DEEPSEEK_API_KEY") != "" {
		return "deepseek/deepseek-flash"
	}
	return defaultModel
}

func qualifyModel(endpoint, selector string) string {
	if !strings.HasPrefix(selector, endpoint+"/") {
		return endpoint + "/" + selector
	}
	return selector
}

func (r *modelRoutes) availableModels(current provider.Model) []provider.Model {
	registry := r.registry.Load()
	models := registry.List()
	if !registry.HasEndpointProfiles() {
		return models
	}
	return slices.DeleteFunc(models, func(model provider.Model) bool {
		if sameModel(model, current) || model.BaseURL != "" {
			return false
		}
		switch model.Provider {
		case "openai", "deepseek":
			return model.Config().APIKey == ""
		default:
			return false
		}
	})
}

func modelConfigPaths(cwd, home string, trusted bool) []string {
	paths := []string{provider.ModelConfigPath(home)}
	if trusted {
		paths = append(paths, provider.ModelConfigPath(filepath.Join(cwd, resources.ProjectDir)))
	}
	return paths
}

func (r *modelRoutes) execution() modelExecution {
	return modelExecution{registry: r.registry.Load(), newProvider: r.newProvider}
}

func (r *modelRoutes) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	return r.execution().Stream(ctx, req, emit)
}

func (r *modelRoutes) ModelContextWindow(selector string) int {
	return r.execution().ModelContextWindow(selector)
}

// modelExecution holds the model registry published with a tool generation.
type modelExecution struct {
	registry    *provider.Registry
	newProvider func(provider.Config) (agent.Provider, error)
}

func (e modelExecution) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	route, err := e.route(req.Model)
	if err != nil {
		return agent.Reply{}, err
	}
	return route.stream(ctx, req, emit)
}

func (e modelExecution) ModelContextWindow(selector string) int {
	model, err := e.registry.Resolve(selector)
	if err != nil {
		return 0
	}
	return model.ContextWindow
}

func (r *modelRoutes) DeferredProviderFor(selector string) agent.DeferredProvider {
	return r.execution().DeferredProviderFor(selector)
}

func (e modelExecution) DeferredProviderFor(selector string) agent.DeferredProvider {
	route, err := e.route(selector)
	if err != nil {
		return nil
	}
	if deferred := providercap.Deferred[agent.DeferredProvider](route.client, route.model.ID); deferred != nil {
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
	reply, err := r.deferred.PollDeferred(ctx, r.route.model.ID, token, emit)
	return r.route.account(reply), redactAPIKeyError(err, r.route.apiKey)
}

func (r deferredModelRoute) CancelDeferred(ctx context.Context, _ string, token string) error {
	return redactAPIKeyError(r.deferred.CancelDeferred(ctx, r.route.model.ID, token), r.route.apiKey)
}

type modelRoute struct {
	model   provider.Model
	client  agent.Provider
	apiKey  string
	catalog *provider.Registry
}

func (r modelRoute) stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	req.Model = r.model.ID
	reply, err := r.client.Stream(ctx, req, emit)
	return r.account(reply), redactAPIKeyError(err, r.apiKey)
}

func (r modelRoute) account(reply agent.Reply) agent.Reply {
	return r.catalog.AccountReply(r.model, reply)
}

func (e modelExecution) route(selector string) (modelRoute, error) {
	model, err := e.registry.Resolve(selector)
	if err != nil {
		return modelRoute{}, err
	}
	cfg := model.Config()
	route := modelRoute{model: model, catalog: e.registry}
	if e.newProvider != nil {
		route.client, err = e.newProvider(cfg)
	} else {
		route.client, err = provider.New(cfg)
	}
	route.apiKey = cfg.APIKey
	return route, redactAPIKeyError(err, cfg.APIKey)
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

func (e modelExecution) ModelRouteVersion(selector string) string {
	return e.registry.ModelRouteVersion(selector)
}

func (r *modelRoutes) ModelRouteVersion(selector string) string {
	return r.registry.Load().ModelRouteVersion(selector)
}
