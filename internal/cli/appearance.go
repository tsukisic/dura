package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/tsukisic/dura/resources"
)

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
