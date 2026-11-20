package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"

	"github.com/tsukisic/gopi/resources"
)

const (
	defaultModelSetting = "defaultModel"
	scopedModelsSetting = "scopedModels"
)

type modelPreferences struct {
	DefaultModel string
	ScopedModels []string
}

func loadModelPreferences(home string) (modelPreferences, error) {
	settings, err := resources.ReadUserSettings(home)
	if err != nil {
		return modelPreferences{}, err
	}
	var preferences modelPreferences
	for _, field := range []struct {
		key    string
		target any
	}{
		{defaultModelSetting, &preferences.DefaultModel},
		{scopedModelsSetting, &preferences.ScopedModels},
	} {
		if raw := settings[field.key]; len(raw) != 0 {
			if err := json.Unmarshal(raw, field.target); err != nil {
				return modelPreferences{}, fmt.Errorf("%s: %s: %w", filepath.Join(home, "settings.json"), field.key, err)
			}
		}
	}
	return preferences, nil
}

func (c *commandSet) modelForNewSession() (string, error) {
	if c.routes == nil || !c.ModelPreferencesEnabled() {
		return "", nil
	}
	saved, err := loadModelPreferences(c.routes.home)
	if err != nil || saved.DefaultModel == "" {
		return "", err
	}

	registry := c.routes.registry.current()
	prefs := usableModelPreferences(saved, c.routes, registry, io.Discard)
	opts := options{modelPreferences: prefs}
	_, fallback, err := opts.providerConfig()
	if err != nil {
		return "", err
	}
	model, err := opts.initialRegistryModel(registry, fallback)
	if err != nil {
		return "", err
	}
	return c.routes.resolveIn(model, registry)
}
