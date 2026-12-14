package provider

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
)

type ThinkingLevel string

const (
	ThinkingDefault ThinkingLevel = ""
	ThinkingOff     ThinkingLevel = "off"
	ThinkingMinimal ThinkingLevel = "minimal"
	ThinkingLow     ThinkingLevel = "low"
	ThinkingMedium  ThinkingLevel = "medium"
	ThinkingHigh    ThinkingLevel = "high"
	ThinkingXHigh   ThinkingLevel = "xhigh"
	ThinkingMax     ThinkingLevel = "max"
	ThinkingUltra   ThinkingLevel = "ultra"
)

var thinkingOrder = []ThinkingLevel{ThinkingOff, ThinkingMinimal, ThinkingLow, ThinkingMedium, ThinkingHigh, ThinkingXHigh, ThinkingMax, ThinkingUltra}

func ParseThinkingLevel(value string) (ThinkingLevel, error) {
	level := ThinkingLevel(strings.ToLower(strings.TrimSpace(value)))
	if level != ThinkingDefault && !slices.Contains(thinkingOrder, level) {
		return "", fmt.Errorf("provider: invalid thinking level %q", value)
	}
	return level, nil
}

// Model describes a model and its route. Config resolves credentials when called.
type Model struct {
	SameOriginMCP    bool            `json:"sameOriginMCP,omitempty"`
	Provider         string          `json:"provider"`
	ID               string          `json:"id"`
	Name             string          `json:"name"`
	Aliases          []string        `json:"aliases,omitempty"`
	API              API             `json:"api"`
	BaseURL          string          `json:"baseUrl,omitempty"`
	ContextWindow    int             `json:"contextWindow,omitempty"`
	MaxTokens        int             `json:"maxTokens,omitempty"`
	Thinking         ThinkingLevel   `json:"thinking,omitempty"`
	ThinkingLevels   []ThinkingLevel `json:"thinkingLevels,omitempty"`
	DeepSeekThinking bool            `json:"deepSeekThinking,omitempty"`
	Cost             *TokenCost      `json:"cost,omitempty"`

	apiKey          string
	literalKey      bool
	apiKeyEnv       string
	thinkingMap     map[ThinkingLevel]*string
	endpointProfile *EndpointProfile
	builtin         bool
}

// UsesEndpointProfile reports whether the route belongs to a configured endpoint.
func (m Model) UsesEndpointProfile() bool { return m.endpointProfile != nil }

// Selector returns the qualified model name, including an explicit thinking level.
func (m Model) Selector() string {
	key := m.Provider + "/" + m.ID
	if m.Thinking != ThinkingDefault {
		key += ":" + string(m.Thinking)
	}
	return key
}

func (m Model) WithThinking(level ThinkingLevel) (Model, error) {
	offWithoutReasoning := level == ThinkingOff && len(m.ThinkingLevels) == 0
	if level != ThinkingDefault && !offWithoutReasoning && !slices.Contains(m.ThinkingLevels, level) {
		return Model{}, fmt.Errorf("provider: %s/%s does not support thinking level %q", m.Provider, m.ID, level)
	}
	m.Thinking = level
	return m, nil
}

func (m Model) Config() Config {
	key := m.apiKey
	if key == "" {
		if m.apiKeyEnv != "" {
			key = os.Getenv(m.apiKeyEnv)
		}
	} else if env, ok := strings.CutPrefix(key, "$"); ok && !m.literalKey {
		if inner, ok := strings.CutPrefix(env, "{"); ok {
			env = strings.TrimSuffix(inner, "}")
		}
		key = os.Getenv(env)
	}
	if m.apiKey == "" && m.apiKeyEnv == "" && m.UsesEndpointProfile() &&
		strings.TrimRight(m.BaseURL, "/") == m.endpointProfile.BaseURL {
		key = os.Getenv(m.endpointProfile.APIKeyEnv)
	}
	var effort string
	if value := m.thinkingMap[m.Thinking]; value != nil {
		effort = *value
	}
	config := Config{
		API: m.API, BaseURL: m.BaseURL, APIKey: key, MaxTokens: m.MaxTokens,
		Thinking: m.Thinking, ReasoningEffort: effort, DeepSeekThinking: m.DeepSeekThinking,
	}
	if m.UsesEndpointProfile() {
		client := endpointHTTP
		config.HTTPClient = &client
	}
	return config
}

// Registry holds model routes. Share it after applying configuration overrides.
type Registry struct {
	models          []Model
	aliases         map[string]string
	routes          map[string]Model
	defaultEndpoint string
	endpointOrder   map[string][]string
	profiles        map[string]EndpointProfile
	flagEndpoint    string
}

var _ agent.Provider = (*Registry)(nil)

type registryFile struct {
	endpointProfiles
	Providers map[string]providerEntry `json:"providers"`
	Aliases   map[string]string        `json:"aliases"`
}

type providerEntry struct {
	routeEntry
	Models    []modelEntry          `json:"models"`
	Overrides map[string]modelEntry `json:"modelOverrides"`
}

type routeEntry struct {
	SameOriginMCP    *bool      `json:"sameOriginMCP"`
	API              API        `json:"api"`
	BaseURL          string     `json:"baseUrl"`
	APIKey           string     `json:"apiKey"`
	APIKeyEnv        string     `json:"apiKeyEnv"`
	ContextWindow    *int       `json:"contextWindow"`
	MaxTokens        *int       `json:"maxTokens"`
	DeepSeekThinking *bool      `json:"deepSeekThinking"`
	Cost             *TokenCost `json:"cost"`
}

type modelEntry struct {
	routeEntry
	ID             string                    `json:"id"`
	Name           string                    `json:"name"`
	Aliases        []string                  `json:"aliases"`
	Reasoning      *bool                     `json:"reasoning"`
	Thinking       *ThinkingLevel            `json:"thinking"`
	ThinkingLevels []ThinkingLevel           `json:"thinkingLevels"`
	ThinkingMap    map[ThinkingLevel]*string `json:"thinkingLevelMap"`
}

// ModelConfigPath returns the personal registry path for an agent home.
func ModelConfigPath(home string) string { return filepath.Join(home, "models.json") }

// LoadRegistry loads built-in routes and overlays each supplied models.json in
// order. Missing paths are permitted so the default personal file is optional.
func LoadRegistry(paths ...string) (*Registry, error) {
	registry, _, err := loadRegistry(context.Background(), paths, false)
	return registry, err
}

// LoadDiscoveredRegistry loads config and discovers endpoint models in memory.
// Discovery failures leave the configured routes usable.
func LoadDiscoveredRegistry(ctx context.Context, paths ...string) (*Registry, error, error) {
	return loadRegistry(ctx, paths, true)
}

func loadRegistry(ctx context.Context, paths []string, discover bool) (*Registry, error, error) {
	r := &Registry{
		aliases: make(map[string]string), models: builtinModels(), routes: make(map[string]Model),
		profiles: make(map[string]EndpointProfile), endpointOrder: make(map[string][]string),
	}
	for _, model := range r.models {
		if _, exists := r.routes[model.Provider]; !exists {
			r.routes[model.Provider] = Model{
				Provider: model.Provider, API: model.API, apiKeyEnv: model.apiKeyEnv,
				DeepSeekThinking: model.DeepSeekThinking,
			}
		}
	}
	files := make([]registryFile, len(paths))
	for i, path := range paths {
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		file := &files[i]
		if err := json.Unmarshal(bytes.TrimPrefix(data, []byte("\ufeff")), file); err != nil {
			return nil, nil, fmt.Errorf("%s: %w", path, err)
		}
		if err := file.normalize(); err != nil {
			return nil, nil, fmt.Errorf("%s: %w", path, err)
		}
		maps.Copy(r.profiles, file.Endpoints)
		if file.Default != "" {
			r.defaultEndpoint = file.Default
		}
	}
	if _, found := r.profiles[r.defaultEndpoint]; r.defaultEndpoint != "" && !found {
		return nil, nil, fmt.Errorf("provider: unknown default endpoint %q", r.defaultEndpoint)
	}
	var discoveryErrors []error
	for _, name := range slices.Sorted(maps.Keys(r.profiles)) {
		profile := r.profiles[name]
		route := Model{Provider: name, API: profile.API, BaseURL: profile.BaseURL, SameOriginMCP: profile.SameOriginMCP, endpointProfile: &profile}
		r.routes[name] = route
		if discover && ctx != nil {
			entries, err := fetchEndpointModels(ctx, name, profile, nil)
			if err != nil {
				discoveryErrors = append(discoveryErrors, fmt.Errorf("model discovery for %s: %w", name, err))
			}
			for _, entry := range entries {
				r.models = append(r.models, entry.route(route))
				r.endpointOrder[name] = append(r.endpointOrder[name], entry.ID)
			}
		}
	}
	for i, file := range files {
		if err := r.apply(file); err != nil {
			return nil, nil, fmt.Errorf("%s: %w", paths[i], err)
		}
	}
	if err := r.validate(); err != nil {
		return nil, nil, err
	}
	return r, errors.Join(discoveryErrors...), nil
}

func (r *Registry) validate() error {
	for _, model := range r.models {
		if model.ContextWindow < 0 {
			return fmt.Errorf("%s: contextWindow must be non-negative", model.Selector())
		}
		if strings.HasPrefix(model.apiKey, "!") {
			return fmt.Errorf("%s: apiKey must be a literal or an environment reference", model.Selector())
		}
		if c := model.Cost; c != nil && min(c.Input, c.Output, c.CacheRead, c.CacheWrite) < 0 {
			return fmt.Errorf("%s: token costs must be nonnegative", model.Selector())
		}
		if _, err := New(model.Config()); err != nil {
			return fmt.Errorf("%s: %w", model.Selector(), err)
		}
		if _, err := model.WithThinking(model.Thinking); err != nil {
			return err
		}
	}
	slices.SortFunc(r.models, func(a, b Model) int {
		return strings.Compare(a.Provider+"/"+a.ID, b.Provider+"/"+b.ID)
	})
	for alias, selector := range r.aliases {
		if _, err := r.resolveSelector(selector); err != nil {
			return fmt.Errorf("provider: alias %q: %w", alias, err)
		}
	}
	return nil
}

func builtinModels() []Model {
	levels := func(values ...ThinkingLevel) []ThinkingLevel { return values }
	return []Model{
		{Provider: "openai", API: OpenAIResponses, ID: "gpt-5.4", Name: "GPT-5.4", ContextWindow: 272000, Aliases: []string{"gpt"}, apiKeyEnv: "OPENAI_API_KEY",
			ThinkingLevels: levels(ThinkingOff, ThinkingLow, ThinkingMedium, ThinkingHigh, ThinkingXHigh), builtin: true},
		{Provider: "openai", API: OpenAIResponses, ID: "gpt-6.2-sol", Name: "GPT-6.2 Sol", ContextWindow: 272000, apiKeyEnv: "OPENAI_API_KEY",
			ThinkingLevels: levels(ThinkingOff, ThinkingLow, ThinkingMedium, ThinkingHigh, ThinkingXHigh), builtin: true},
		{Provider: "deepseek", API: OpenAIChatCompletions, ID: "deepseek-flash", Name: "DeepSeek Flash", ContextWindow: 1000000, Aliases: []string{"flash"}, apiKeyEnv: "DEEPSEEK_API_KEY",
			DeepSeekThinking: true, ThinkingLevels: levels(ThinkingOff, ThinkingLow, ThinkingHigh, ThinkingMax), builtin: true},
		{Provider: "deepseek", API: OpenAIChatCompletions, ID: "deepseek-reasoner", Name: "DeepSeek Reasoner", apiKeyEnv: "DEEPSEEK_API_KEY",
			DeepSeekThinking: true, ThinkingLevels: levels(ThinkingOff, ThinkingHigh), builtin: true},
	}
}

func (r *Registry) apply(file registryFile) error {
	for name, provider := range file.Providers {
		if strings.TrimSpace(name) != name || name == "" || strings.ContainsAny(name, "/:") {
			return fmt.Errorf("provider: invalid provider name %q", name)
		}
		configured := r.routes[name]
		defaults := Model{
			Provider: name, API: configured.API, BaseURL: configured.BaseURL, SameOriginMCP: configured.SameOriginMCP,
			apiKey: configured.apiKey, apiKeyEnv: configured.apiKeyEnv,
			DeepSeekThinking: configured.DeepSeekThinking, MaxTokens: configured.MaxTokens,
			ContextWindow:   configured.ContextWindow,
			Cost:            configured.Cost,
			endpointProfile: configured.endpointProfile,
		}
		applyRoute(&defaults, provider.routeEntry)
		r.routes[name] = defaults
		for i := range r.models {
			if r.models[i].Provider == name {
				applyRoute(&r.models[i], provider.routeEntry)
				r.models[i].builtin = false
			}
		}
		for _, entry := range provider.Models {
			if strings.TrimSpace(entry.ID) != entry.ID || entry.ID == "" {
				return fmt.Errorf("provider: %s has an invalid model ID %q", name, entry.ID)
			}
			idx := r.index(name, entry.ID)
			model := defaults
			model.ID, model.Name = entry.ID, entry.ID
			if idx >= 0 {
				model = r.models[idx]
			}
			if err := applyModel(&model, entry); err != nil {
				return err
			}
			if idx < 0 {
				r.models = append(r.models, model)
			} else {
				r.models[idx] = model
			}
		}
		for id, entry := range provider.Overrides {
			idx := r.index(name, id)
			if idx < 0 {
				if defaults.API == "" || !catalogModelID(id) {
					continue
				}
				model := defaults
				model.ID, model.Name = id, id
				r.models = append(r.models, model)
				idx = len(r.models) - 1
			}
			if err := applyModel(&r.models[idx], entry); err != nil {
				return err
			}
		}
	}
	for name, selector := range file.Aliases {
		if name == "" || strings.ContainsAny(name, "/:") || strings.TrimSpace(name) != name {
			return fmt.Errorf("provider: invalid alias %q", name)
		}
		r.aliases[name] = selector
	}
	return nil
}

func applyRoute(model *Model, entry routeEntry) {
	if entry.API != "" {
		model.API = entry.API
	}
	if entry.BaseURL != "" {
		if strings.TrimRight(model.BaseURL, "/") != strings.TrimRight(entry.BaseURL, "/") {
			model.apiKey, model.apiKeyEnv = "", ""
			model.SameOriginMCP = false
		}
		model.BaseURL = entry.BaseURL
	}
	if entry.SameOriginMCP != nil {
		model.SameOriginMCP = *entry.SameOriginMCP
	}
	if entry.APIKey != "" {
		model.apiKey, model.apiKeyEnv = entry.APIKey, ""
	}
	if entry.APIKeyEnv != "" {
		model.apiKey, model.apiKeyEnv = "", entry.APIKeyEnv
	}
	if entry.DeepSeekThinking != nil {
		model.DeepSeekThinking = *entry.DeepSeekThinking
	}
	if entry.MaxTokens != nil {
		model.MaxTokens = *entry.MaxTokens
	}
	if entry.ContextWindow != nil {
		model.ContextWindow = *entry.ContextWindow
	}
	if entry.Cost != nil {
		model.Cost = entry.Cost
	}
}

func applyModel(model *Model, entry modelEntry) error {
	applyRoute(model, entry.routeEntry)
	if entry.Name != "" {
		model.Name = entry.Name
	}
	if entry.Aliases != nil {
		model.Aliases = entry.Aliases
	}
	if entry.Reasoning != nil {
		if *entry.Reasoning {
			model.ThinkingLevels = []ThinkingLevel{ThinkingOff, ThinkingLow, ThinkingMedium, ThinkingHigh}
			if model.DeepSeekThinking {
				model.ThinkingLevels = []ThinkingLevel{ThinkingOff, ThinkingHigh, ThinkingMax}
			}
		} else {
			model.ThinkingLevels = nil
		}
	}
	if entry.ThinkingMap != nil {
		model.thinkingMap = maps.Clone(model.thinkingMap)
		if model.thinkingMap == nil {
			model.thinkingMap = make(map[ThinkingLevel]*string)
		}
		for level, value := range entry.ThinkingMap {
			if _, err := ParseThinkingLevel(string(level)); err != nil || level == ThinkingDefault {
				return fmt.Errorf("provider: invalid thinking level %q on %s/%s", level, model.Provider, model.ID)
			}
			model.thinkingMap[level] = value
			if value == nil {
				model.ThinkingLevels = slices.DeleteFunc(slices.Clone(model.ThinkingLevels), func(existing ThinkingLevel) bool { return existing == level })
			} else if !slices.Contains(model.ThinkingLevels, level) {
				model.ThinkingLevels = append(slices.Clone(model.ThinkingLevels), level)
			}
		}
	}
	if entry.ThinkingLevels != nil {
		model.ThinkingLevels = slices.Clone(entry.ThinkingLevels)
	}
	for _, level := range model.ThinkingLevels {
		if !slices.Contains(thinkingOrder, level) {
			return fmt.Errorf("provider: invalid thinking level %q on %s/%s", level, model.Provider, model.ID)
		}
	}
	if len(model.ThinkingLevels) > 1 {
		slices.SortFunc(model.ThinkingLevels, func(a, b ThinkingLevel) int {
			return slices.Index(thinkingOrder, a) - slices.Index(thinkingOrder, b)
		})
		model.ThinkingLevels = slices.Compact(model.ThinkingLevels)
	}
	if entry.Thinking != nil {
		model.Thinking = *entry.Thinking
	}
	return nil
}

func (r *Registry) index(provider, id string) int {
	return slices.IndexFunc(r.models, func(m Model) bool { return m.Provider == provider && m.ID == id })
}

func cloneModel(model Model) Model {
	model.Aliases = slices.Clone(model.Aliases)
	model.ThinkingLevels = slices.Clone(model.ThinkingLevels)
	if model.Cost != nil {
		cost := *model.Cost
		model.Cost = &cost
	}
	return model
}

func (m Model) isAvailable() bool {
	if !m.builtin {
		return true
	}
	return strings.TrimSpace(m.Config().APIKey) != ""
}

// List returns all registered models ordered by provider and ID, including
// unconfigured built-in routes. Prefer Available when rendering selectable
// model lists for CLI, TUI, or ACP clients.
func (r *Registry) List() []Model {
	models := make([]Model, 0, len(r.models))
	for _, model := range r.models {
		models = append(models, cloneModel(model))
	}
	return models
}

// Available returns registered models ready to display and select, ordered by
// provider and ID. Built-in routes that were not explicitly configured in
// models.json are omitted unless their credential environment variable is set.
func (r *Registry) Available() []Model {
	models := make([]Model, 0, len(r.models))
	for _, model := range r.models {
		if model.isAvailable() {
			models = append(models, cloneModel(model))
		}
	}
	return models
}

// HasProvider reports whether the registry contains a provider declaration.
func (r *Registry) HasProvider(name string) bool {
	_, ok := r.routes[name]
	return ok
}

// DefaultSelector qualifies a native ID with the default endpoint. Explicit
// endpoint prefixes and configured aliases keep their original meaning.
func (r *Registry) DefaultSelector(selector string) string {
	if r.defaultEndpoint == "" {
		return selector
	}
	prefix, _, qualified := strings.Cut(selector, "/")
	if qualified && r.HasProvider(prefix) {
		return selector
	}
	if _, ok := r.aliases[selector]; ok {
		return selector
	}
	if i := strings.LastIndexByte(selector, ':'); i >= 0 {
		if _, ok := r.aliases[selector[:i]]; ok {
			return selector
		}
	}
	return r.defaultEndpoint + "/" + selector
}

// ErrUnknownModel indicates that a selector cannot be resolved.
var ErrUnknownModel = errors.New("provider: unknown model")

// Resolve selects a qualified provider/ID, unique bare ID or alias. A
// :thinking suffix overrides the configured level.
func (r *Registry) Resolve(selector string) (Model, error) {
	selector = strings.TrimSpace(selector)
	if r.flagEndpoint != "" && !strings.ContainsRune(selector, '/') {
		// Direct CLI sessions historically stored bare IDs.
		selector = r.flagEndpoint + "/" + selector
	}
	if target, ok := r.aliases[selector]; ok {
		return r.resolveSelector(target)
	}
	return r.resolveSelector(selector)
}

func (r *Registry) resolveSelector(selector string) (Model, error) {
	model, err := r.resolveName(selector)
	if err == nil {
		return model, nil
	}
	if divider := strings.LastIndex(selector, ":"); divider >= 0 {
		base, suffix := selector[:divider], selector[divider+1:]
		level, levelErr := ParseThinkingLevel(suffix)
		if levelErr == nil && level != ThinkingDefault {
			if target, ok := r.aliases[base]; ok {
				model, err := r.resolveAliasTarget(target)
				if err != nil {
					return Model{}, err
				}
				return model.WithThinking(level)
			}
			model, err := r.resolveName(base)
			if err == nil {
				return model.WithThinking(level)
			}
			if errors.Is(err, ErrUnknownModel) {
				if model, ok := r.unlistedModel(base); ok {
					return model.WithThinking(level)
				}
			}
			return Model{}, err
		}
	}
	if errors.Is(err, ErrUnknownModel) {
		if model, ok := r.unlistedModel(selector); ok {
			return model, nil
		}
	}
	return Model{}, err
}

func (r *Registry) resolveAliasTarget(target string) (Model, error) {
	model, err := r.resolveName(target)
	if !errors.Is(err, ErrUnknownModel) {
		return model, err
	}
	if divider := strings.LastIndexByte(target, ':'); divider >= 0 {
		if level, levelErr := ParseThinkingLevel(target[divider+1:]); levelErr == nil && level != ThinkingDefault {
			target = target[:divider]
			model, err = r.resolveName(target)
			if !errors.Is(err, ErrUnknownModel) {
				return model, err
			}
		}
	}
	if model, ok := r.unlistedModel(target); ok {
		return model, nil
	}
	return Model{}, err
}

func (r *Registry) resolveName(selector string) (Model, error) {
	for _, model := range r.models {
		if model.Provider+"/"+model.ID == selector {
			return cloneModel(model), nil
		}
	}
	var matches []Model
	endpoint, id, qualified := strings.Cut(selector, "/")
	qualified = qualified && r.HasProvider(endpoint)
	for _, model := range r.models {
		if qualified {
			if endpoint == model.Provider && slices.Contains(model.Aliases, id) {
				matches = append(matches, model)
			}
			continue
		}
		if model.ID == selector || slices.Contains(model.Aliases, selector) {
			matches = append(matches, model)
		}
	}
	switch len(matches) {
	case 0:
		return Model{}, fmt.Errorf("%w %q", ErrUnknownModel, selector)
	case 1:
		return cloneModel(matches[0]), nil
	default:
		names := make([]string, 0, len(matches))
		for _, model := range matches {
			names = append(names, model.Selector())
		}
		return Model{}, fmt.Errorf("provider: ambiguous model %q, use one of %s", selector, strings.Join(names, ", "))
	}
}

// unlistedModel allows a native ID on a known route without a catalog.
func (r *Registry) unlistedModel(selector string) (Model, bool) {
	name, id, _ := strings.Cut(selector, "/")
	model, ok := r.routes[name]
	if !ok || model.API == "" || !catalogModelID(id) {
		return Model{}, false
	}
	model.ID, model.Name = id, id
	model.ThinkingLevels = defaultThinkingLevels(model)
	return model, true
}

func defaultThinkingLevels(model Model) []ThinkingLevel {
	switch {
	case model.DeepSeekThinking:
		return []ThinkingLevel{ThinkingOff, ThinkingLow, ThinkingHigh, ThinkingMax}
	case model.API == OpenAIResponses || model.API == OpenAIChatCompletions:
		return slices.Clone(thinkingOrder)
	default:
		return nil
	}
}

// ResolveAll resolves an ordered selection of models. An empty selection lists all.
func (r *Registry) ResolveAll(selectors []string) ([]Model, error) {
	if len(selectors) == 0 {
		return r.List(), nil
	}
	var models []Model
	for _, selector := range selectors {
		model, err := r.Resolve(selector)
		if err != nil {
			return nil, err
		}
		models = append(models, model)
	}
	return models, nil
}

// Stream routes Request.Model through the registry and sends the native model ID.
func (r *Registry) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	if err := ctx.Err(); err != nil {
		return agent.Reply{}, err
	}
	model, err := r.Resolve(req.Model)
	if err != nil {
		return agent.Reply{}, err
	}
	client, err := New(model.Config())
	if err != nil {
		return agent.Reply{}, err
	}
	req.Model = model.ID
	reply, err := client.Stream(ctx, req, emit)
	return r.AccountReply(model, reply), err
}

// SelectModel resolves a turn override using the same registry as Stream.
func (r *Registry) SelectModel(current string, selector, thinking *string) (string, error) {
	if selector != nil {
		current = *selector
	}
	model, err := r.Resolve(current)
	if err != nil {
		return "", err
	}
	if thinking != nil {
		level, err := ParseThinkingLevel(*thinking)
		if err != nil {
			return "", err
		}
		if level == ThinkingDefault {
			return "", errors.New("provider: thinking override must name a level")
		}
		model, err = model.WithThinking(level)
		if err != nil {
			return "", err
		}
	}
	return model.Selector(), nil
}

// ModelRouteVersion describes the resolved route independently of credentials.
func (r *Registry) ModelRouteVersion(selector string) string {
	model, err := r.Resolve(selector)
	if err != nil {
		return ""
	}
	config := model.Config()
	config.APIKey, config.HTTPClient = "", nil
	config.BaseURL = strings.TrimRight(config.BaseURL, "/")
	switch {
	case config.Thinking == ThinkingDefault || config.DeepSeekThinking && config.Thinking == ThinkingOff:
		config.ReasoningEffort = ""
	case config.DeepSeekThinking:
		config.ReasoningEffort = config.deepSeekEffort()
	default:
		config.ReasoningEffort = config.openAIEffort()
	}
	identity, err := json.Marshal(struct {
		Provider string
		Model    string
		Config   Config
	}{model.Provider, model.ID, config})
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(identity))
}

// ConfigureCLI applies a URL override before publication. The override is
// registered under the selector prefix supplied by the CLI.
func (r *Registry) ConfigureCLI(ctx context.Context, name string, config Config, discover, pinAPI bool) (error, error) {
	if !endpointName.MatchString(name) {
		return nil, fmt.Errorf("provider: invalid endpoint name %q", name)
	}
	if _, err := New(config); err != nil {
		return nil, err
	}
	profile := EndpointProfile{BaseURL: config.BaseURL, API: config.API}
	route := Model{
		Provider: name, BaseURL: config.BaseURL, API: config.API, apiKey: config.APIKey,
		DeepSeekThinking: config.DeepSeekThinking, literalKey: true, endpointProfile: &profile,
	}
	r.flagEndpoint, r.defaultEndpoint = name, name
	r.routes[name] = route
	delete(r.endpointOrder, name)
	r.models = slices.DeleteFunc(r.models, func(model Model) bool { return model.Provider == name })
	if !discover {
		return nil, nil
	}
	entries, err := fetchEndpointModels(ctx, name, profile, func(string, string) (string, error) {
		return config.APIKey, nil
	})
	for _, entry := range entries {
		model := entry.route(route)
		if pinAPI {
			model.API = config.API
		}
		if len(model.ThinkingLevels) == 0 {
			model.ThinkingLevels = defaultThinkingLevels(model)
		}
		r.models = append(r.models, model)
		r.endpointOrder[name] = append(r.endpointOrder[name], model.ID)
	}
	return err, nil
}

// OverrideModel applies command-line settings to the selected model only.
func (r *Registry) OverrideModel(model Model, api API, key string, deepSeekThinking bool) error {
	if api != "" {
		model.API = api
	}
	if key != "" {
		model.apiKey, model.literalKey = key, true
	}
	if deepSeekThinking {
		model.DeepSeekThinking = true
		model.ThinkingLevels = defaultThinkingLevels(model)
	}
	model.builtin = false
	if _, err := New(model.Config()); err != nil {
		return err
	}
	if i := r.index(model.Provider, model.ID); i >= 0 {
		r.models[i] = model
	} else {
		r.models = append(r.models, model)
	}
	return nil
}
