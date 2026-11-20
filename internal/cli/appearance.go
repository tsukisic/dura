package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/tsukisic/gopi/internal/preferences"
	"github.com/tsukisic/gopi/resources"
)

func (c *commandSet) ThemeNames() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := []string{"default"}
	for _, t := range c.res.Themes {
		names = append(names, t.Name)
	}
	return names
}

func (c *commandSet) SetTheme(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if source := c.preferenceOverride(preferences.Theme); source != "" {
		return fmt.Errorf("theme is set by %s", source)
	}
	if _, ok := c.res.Theme(name); name != "default" && !ok {
		return fmt.Errorf("unknown theme %q", name)
	}
	c.theme = name
	return nil
}

func (c *commandSet) ThemeColors() map[string]string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	name := c.themeName()
	if name == preferences.DefaultTheme {
		return nil
	}
	theme, ok := c.res.Theme(name)
	if !ok {
		return nil
	}
	return resolvedColors(theme)
}

func (c *commandSet) themeName() string {
	name := c.theme
	if name == "" {
		name = c.preferences.Theme
	}
	if name != preferences.DefaultTheme {
		if theme, ok := c.res.Theme(name); ok {
			return theme.Name
		}
	}
	return preferences.DefaultTheme
}

func (c *commandSet) Themes() map[string]map[string]string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	themes := make(map[string]map[string]string)
	for _, t := range c.res.Themes {
		themes[t.Name] = resolvedColors(t)
	}
	return themes
}

func resolvedColors(theme resources.Theme) map[string]string {
	colors := make(map[string]string, len(theme.Colors))
	for key, raw := range theme.Colors {
		seen := make(map[string]bool)
		for {
			var color string
			if err := json.Unmarshal(raw, &color); err != nil {
				var index uint8
				if json.Unmarshal(raw, &index) == nil {
					colors[key] = fmt.Sprint(index)
				}
				break
			}
			v, ok := theme.Vars[color]
			if !ok {
				colors[key] = color
				break
			}
			if seen[color] {
				break
			}
			seen[color] = true
			raw = v
		}
	}
	return colors
}

func loadKeybindings(res *resources.Resources) (map[string]string, error) {
	dirs := []string{res.Home}
	if res.Trusted {
		dirs = append(dirs, filepath.Join(res.CWD, resources.ProjectDir))
	}
	actions := make(map[string]json.RawMessage)
	for _, dir := range dirs {
		filename := filepath.Join(dir, "keybindings.json")
		data, err := os.ReadFile(filename)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if err = json.Unmarshal(data, &actions); err != nil {
			return nil, fmt.Errorf("%s: %w", filename, err)
		}
	}
	mapping := make(map[string]string)
	for action, raw := range actions {
		var keys []string
		if json.Unmarshal(raw, &keys) != nil {
			var key string
			if err := json.Unmarshal(raw, &key); err != nil {
				return nil, fmt.Errorf("invalid keybinding for %s", action)
			}
			keys = []string{key}
		}
		mapping[action] = strings.Join(keys, ",")
	}
	return mapping, nil
}

func (c *commandSet) Keybindings() map[string]string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.keys
}
