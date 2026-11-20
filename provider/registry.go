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

	"github.com/tsukisic/gopi/agent"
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
	Provider                   string          `json:"provider"`
	ID                         string          `json:"id"`
	Name                       string          `json:"name"`
	Aliases                    []string        `json:"aliases,omitempty"`
	API                        API             `json:"api"`
	BaseURL                    string          `json:"baseUrl,omitempty"`
	ContextWindow              int             `json:"contextWindow,omitempty"`
	MaxTokens                  int             `json:"maxTokens,omitempty"`
	Thinking                   ThinkingLevel   `json:"thinking,omitempty"`
	ThinkingLevels             []ThinkingLevel `json:"thinkingLevels,omitempty"`
	DeepSeekThinking           bool            `json:"deepSeekThinking,omitempty"`
	SupportsOpenAIGrammarTools bool            `json:"supportsOpenAIGrammarTools,omitempty"`
	PromptCache                *PromptCache    `json:"promptCache,omitempty"`
	Cost                       *TokenCost      `json:"cost,omitempty"`

	apiKey          string
	apiKeyEnv       string
	thinkingMap     map[ThinkingLevel]*string
	extension       bool
	callback        ExtensionStream
	callbackName    string
	endpointProfile *EndpointProfile
}

// FromExtension reports whether the model came from a live extension declaration.
func (m Model) FromExtension() bool { return m.extension }

// UsesEndpointProfile reports whether the route belongs to a discovered endpoint.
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
	} else if env, ok := strings.CutPrefix(key, "$"); ok {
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
		SupportsOpenAIGrammarTools: m.SupportsOpenAIGrammarTools,
	}
	if m.UsesEndpointProfile() {
		client := endpointHTTP
		config.HTTPClient = &client
	}
	return config
}

// Registry is an immutable, reusable collection of model routes.
type Registry struct {
	models          []Model
	aliases         map[string]string
	routes          map[string]Model
	defaultEndpoint string
	endpointOrder   map[string][]string
}

var _ agent.Provider = (*Registry)(nil)

type registryFile struct {
	Providers map[string]providerEntry `json:"providers"`
	Aliases   map[string]string        `json:"aliases"`
}

type providerEntry struct {
	routeEntry
	Stream    string                `json:"stream"`
	Models    []modelEntry          `json:"models"`
	Overrides map[string]modelEntry `json:"modelOverrides"`
}

type routeEntry struct {
	API                        API          `json:"api"`
	BaseURL                    string       `json:"baseUrl"`
	APIKey                     string       `json:"apiKey"`
	APIKeyEnv                  string       `json:"apiKeyEnv"`
	ContextWindow              *int         `json:"contextWindow"`
	MaxTokens                  *int         `json:"maxTokens"`
	DeepSeekThinking           *bool        `json:"deepSeekThinking"`
	SupportsOpenAIGrammarTools *bool        `json:"supportsOpenAIGrammarTools"`
	PromptCache                *PromptCache `json:"promptCache"`
	Cost                       *TokenCost   `json:"cost"`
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
	return loadRegistry(nil, "", paths...)
}

func loadRegistry(catalog modelCache, home string, paths ...string) (*Registry, error) {
	r := &Registry{aliases: make(map[string]string), models: builtinModels(), routes: make(map[string]Model)}
	for _, model := range r.models {
		if _, exists := r.routes[model.Provider]; !exists {
			model.ContextWindow = 0
			r.routes[model.Provider] = model
		}
	}
	r.addCachedModels(catalog)
	if home != "" {
		if err := r.addEndpointModels(home); err != nil {
			return nil, err
		}
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var file registryFile
		if err := json.Unmarshal(bytes.TrimPrefix(data, []byte("\ufeff")), &file); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		for name, route := range file.Providers {
			if route.Stream != "" {
				return nil, fmt.Errorf("%s: provider %q stream requires an extension process", path, name)
			}
		}
		if err := r.apply(file); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	if err := r.validate(); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Registry) validate() error {
	for _, model := range r.models {
		if model.ContextWindow < 0 {
			return fmt.Errorf("%s: contextWindow must be non-negative", model.Selector())
		}
		if strings.HasPrefix(model.apiKey, "!") {
			return fmt.Errorf("%s: apiKey must be a literal or an environment reference", model.Selector())
		}
		if err := model.validateCacheConfig(); err != nil {
			return err
		}
		if !model.IsCallback() {
			if _, err := New(model.Config()); err != nil {
				return fmt.Errorf("%s: %w", model.Selector(), err)
			}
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
			ThinkingLevels: levels(ThinkingOff, ThinkingLow, ThinkingMedium, ThinkingHigh, ThinkingXHigh)},
		{Provider: "openai", API: OpenAIResponses, ID: "gpt-6.2-sol", Name: "GPT-6.2 Sol", ContextWindow: 272000, apiKeyEnv: "OPENAI_API_KEY",
			ThinkingLevels: levels(ThinkingOff, ThinkingLow, ThinkingMedium, ThinkingHigh, ThinkingXHigh)},
		{Provider: "anthropic", API: AnthropicMessages, ID: "claude-sonnet-4-6", Name: "Claude Sonnet 4.6", ContextWindow: 1000000, Aliases: []string{"sonnet"}, apiKeyEnv: "ANTHROPIC_API_KEY",
			ThinkingLevels: levels(ThinkingOff, ThinkingLow, ThinkingMedium, ThinkingHigh, ThinkingMax)},
		{Provider: "anthropic", API: AnthropicMessages, ID: "claude-opus-5-5", Name: "Claude Opus 5.5", ContextWindow: 1000000, Aliases: []string{"opus"}, apiKeyEnv: "ANTHROPIC_API_KEY",
			ThinkingLevels: levels(ThinkingOff, ThinkingLow, ThinkingMedium, ThinkingHigh, ThinkingXHigh, ThinkingMax)},
		{Provider: "deepseek", API: OpenAIChatCompletions, ID: "deepseek-flash", Name: "DeepSeek Flash", ContextWindow: 1000000, Aliases: []string{"flash"}, apiKeyEnv: "DEEPSEEK_API_KEY",
			DeepSeekThinking: true, ThinkingLevels: levels(ThinkingOff, ThinkingLow, ThinkingHigh, ThinkingMax)},
		{Provider: "deepseek", API: OpenAIChatCompletions, ID: "deepseek-reasoner", Name: "DeepSeek Reasoner", apiKeyEnv: "DEEPSEEK_API_KEY",
			DeepSeekThinking: true, ThinkingLevels: levels(ThinkingOff, ThinkingHigh)},
	}
}

func (r *Registry) apply(file registryFile) error {
	for name, provider := range file.Providers {
		if strings.TrimSpace(name) != name || name == "" || strings.ContainsAny(name, "/:") {
			return fmt.Errorf("provider: invalid provider name %q", name)
		}
		configured := r.routes[name]
		defaults := Model{
			Provider: name, API: configured.API, BaseURL: configured.BaseURL,
			apiKey: configured.apiKey, apiKeyEnv: configured.apiKeyEnv,
			DeepSeekThinking: configured.DeepSeekThinking, MaxTokens: configured.MaxTokens,
			ContextWindow:              configured.ContextWindow,
			SupportsOpenAIGrammarTools: configured.SupportsOpenAIGrammarTools,
			PromptCache:                configured.PromptCache, Cost: configured.Cost,
			endpointProfile: configured.endpointProfile,
		}
		applyRoute(&defaults, provider.routeEntry)
		r.routes[name] = defaults
		for i := range r.models {
			if r.models[i].Provider == name {
				applyRoute(&r.models[i], provider.routeEntry)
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
			if idx := r.index(name, id); idx >= 0 {
				if err := applyModel(&r.models[idx], entry); err != nil {
					return err
				}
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
		if model.UsesEndpointProfile() && strings.TrimRight(model.BaseURL, "/") != strings.TrimRight(entry.BaseURL, "/") {
			model.apiKey, model.apiKeyEnv = "", ""
		}
		model.BaseURL = entry.BaseURL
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
	if entry.SupportsOpenAIGrammarTools != nil {
		model.SupportsOpenAIGrammarTools = *entry.SupportsOpenAIGrammarTools
	}
	if entry.MaxTokens != nil {
		model.MaxTokens = *entry.MaxTokens
	}
	if entry.ContextWindow != nil {
		model.ContextWindow = *entry.ContextWindow
	}
	if entry.PromptCache != nil {
		model.PromptCache = entry.PromptCache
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
	if model.PromptCache != nil {
		cache := *model.PromptCache
		model.PromptCache = &cache
	}
	if model.Cost != nil {
		cost := *model.Cost
		model.Cost = &cost
	}
	return model
}

// List returns all configured models ordered by provider and ID.
func (r *Registry) List() []Model {
	models := make([]Model, 0, len(r.models))
	for _, model := range r.models {
		models = append(models, cloneModel(model))
	}
	return models
}

// HasProvider reports whether the registry contains a provider declaration.
func (r *Registry) HasProvider(name string) bool {
	_, ok := r.routes[name]
	return ok
}

// Resolve selects a qualified provider/ID, unique bare ID or alias. A
// :thinking suffix overrides the configured level.
func (r *Registry) Resolve(selector string) (Model, error) {
	selector = strings.TrimSpace(selector)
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
			if err != nil {
				return Model{}, err
			}
			return model.WithThinking(level)
		}
	}
	return Model{}, err
}

func (r *Registry) resolveAliasTarget(target string) (Model, error) {
	if model, err := r.resolveName(target); err == nil {
		return model, nil
	}
	divider := strings.LastIndex(target, ":")
	if divider >= 0 {
		return r.resolveName(target[:divider])
	}
	return r.resolveName(target)
}

func (r *Registry) resolveName(selector string) (Model, error) {
	for _, model := range r.models {
		if model.Provider+"/"+model.ID == selector {
			return cloneModel(model), nil
		}
	}
	var matches []Model
	for _, model := range r.models {
		provider, alias, qualified := strings.Cut(selector, "/")
		if model.ID == selector || slices.Contains(model.Aliases, selector) ||
			(qualified && provider == model.Provider && slices.Contains(model.Aliases, alias)) {
			matches = append(matches, model)
		}
	}
	switch len(matches) {
	case 0:
		return Model{}, fmt.Errorf("provider: unknown model %q", selector)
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
	if model.IsCallback() {
		reply, err := model.StreamCallback(ctx, req, emit)
		return r.AccountReply(model, reply), err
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
	identity, err := json.Marshal(struct {
		Model
		Effort   *string
		Callback string
	}{model, model.thinkingMap[model.Thinking], model.callbackName})
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(identity))
}
