package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codemode"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
)

type scriptModelConfig struct {
	codemode.HTTPModel
	Key    string `json:"apiKey"`
	KeyEnv string `json:"apiKeyEnv"`
}

func newScriptTool(tools []agent.Tool, store codemode.Store, res *resources.Resources) (agent.Tool, error) {
	raw, configured := res.Settings["codemodeModels"]
	if !configured {
		return codemode.NewWithStore(tools, store)
	}
	var settings []scriptModelConfig
	if err := json.Unmarshal(raw, &settings); err != nil {
		return nil, fmt.Errorf("codemodeModels: %w", err)
	}
	routes := make([]codemode.HTTPModel, 0, len(settings))
	for _, model := range settings {
		scope, err := newAPIKeyScope(model.Provider, model.BaseURL)
		if err != nil {
			return nil, fmt.Errorf("codemodeModels %s/%s: %w", model.Provider, model.ID, err)
		}
		key, err := scope.storedKey(res.Home)
		if err != nil {
			return nil, err
		}
		switch {
		case model.Key != "":
			model.RequiresKey = true
			key = model.Key
			if env, ok := strings.CutPrefix(key, "$"); ok {
				key = os.Getenv(strings.TrimSuffix(strings.TrimPrefix(env, "{"), "}"))
			}
		case key != "":
		case model.KeyEnv != "":
			model.RequiresKey = true
			key = os.Getenv(model.KeyEnv)
		}
		model.APIKey = key
		routes = append(routes, model.HTTPModel)
	}
	registry, err := provider.LoadCachedRegistry(res.Home, modelConfigPaths(res.CWD, res.Home, res.Trusted)...)
	if err != nil {
		return nil, err
	}
	chat := make([]codemode.ModelInfo, 0)
	for _, model := range registry.List() {
		config := model.Config()
		available := config.APIKey != ""
		if !available {
			scope, err := authScopeForConfig(model.Provider, config)
			if err != nil {
				return nil, err
			}
			key, err := scope.storedKey(res.Home)
			if err != nil {
				return nil, err
			}
			available = key != ""
		}
		chat = append(chat, codemode.ModelInfo{
			ModelRef: codemode.ModelRef{Provider: model.Provider, ID: model.ID},
			Type:     codemode.ModelChat, Name: model.Name, API: string(model.API),
			Input: []string{"text"}, Available: available,
		})
	}
	models, err := codemode.NewHTTPModels(routes, chat, nil)
	if err != nil {
		return nil, err
	}
	return codemode.NewWithModels(tools, store, models)
}
