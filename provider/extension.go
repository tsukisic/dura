package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
)

// ExtensionStream dispatches a model request to the extension that owns it.
type ExtensionStream func(context.Context, string, string, string, int, agent.Request, func(agent.Block) error) (agent.Reply, error)

// IsCallback reports whether this route dispatches through an extension process.
func (m Model) IsCallback() bool { return m.callback != nil }

// StreamCallback dispatches to the callback bound to this registry snapshot.
func (m Model) StreamCallback(ctx context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	req.Model = m.ID
	return m.callback(ctx, m.Provider, m.callbackName, string(m.Thinking), m.MaxTokens, req, emit)
}

// WithExtensionProviders adds models using the providers section of models.json.
// Each extension provider owns a new name in the returned registry.
func (r *Registry) WithExtensionProviders(definitions map[string]json.RawMessage) (*Registry, error) {
	return r.WithExtensionCallbacks(definitions, nil)
}

// WithExtensionCallbacks adds declarations that may use a process stream callback.
func (r *Registry) WithExtensionCallbacks(definitions map[string]json.RawMessage, stream ExtensionStream) (*Registry, error) {
	if len(definitions) == 0 {
		return r, nil
	}
	file := registryFile{Providers: make(map[string]providerEntry, len(definitions))}
	for _, name := range slices.Sorted(maps.Keys(definitions)) {
		if _, exists := r.routes[name]; exists {
			return nil, fmt.Errorf("provider: %q is already registered", name)
		}
		var entry *providerEntry
		if err := json.Unmarshal(definitions[name], &entry); err != nil {
			return nil, fmt.Errorf("provider: %q: %w", name, err)
		}
		if entry == nil || len(entry.Models) == 0 {
			return nil, fmt.Errorf("provider: %q requires at least one model", name)
		}
		if entry.Stream != "" && (stream == nil || strings.TrimSpace(entry.Stream) != entry.Stream) {
			return nil, fmt.Errorf("provider: %q requires a valid extension stream callback", name)
		}
		seen := make(map[string]bool, len(entry.Models))
		for _, model := range entry.Models {
			if seen[model.ID] {
				return nil, fmt.Errorf("provider: duplicate model %q in %q", model.ID, name)
			}
			seen[model.ID] = true
		}
		file.Providers[name] = *entry
	}

	next := *r
	next.models, next.routes, next.aliases = slices.Clone(r.models), maps.Clone(r.routes), maps.Clone(r.aliases)
	if err := next.apply(file); err != nil {
		return nil, err
	}
	for i := len(r.models); i < len(next.models); i++ {
		model := &next.models[i]
		model.extension = true
		if callback := file.Providers[model.Provider].Stream; callback != "" {
			if model.API != "" || model.BaseURL != "" || model.apiKey != "" || model.apiKeyEnv != "" ||
				model.DeepSeekThinking || len(model.thinkingMap) != 0 || model.MaxTokens < 0 {
				return nil, fmt.Errorf("provider: %s has invalid settings for a stream callback", model.Selector())
			}
			model.API, model.callbackName, model.callback = ExtensionCallback, callback, stream
		}
		for _, alias := range model.Aliases {
			if alias == "" || strings.TrimSpace(alias) != alias || strings.ContainsAny(alias, "/:") {
				return nil, fmt.Errorf("provider: invalid alias %q on %s", alias, model.Selector())
			}
			resolved, err := next.Resolve(alias)
			if err != nil || resolved.Provider != model.Provider || resolved.ID != model.ID {
				return nil, fmt.Errorf("provider: alias %q conflicts with another model", alias)
			}
		}
		if resolved, err := r.Resolve(model.ID); err == nil && resolved.ID != model.ID {
			return nil, fmt.Errorf("provider: model ID %q conflicts with an existing alias", model.ID)
		}
	}
	if err := next.validate(); err != nil {
		return nil, err
	}
	return &next, nil
}
