package cli

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/resources"
)

func skillReader(tools []agent.Tool) string {
	reader := ""
	for _, tool := range tools {
		switch tool.Spec().Name {
		case "read":
			return "read"
		case "bash":
			reader = "bash"
		}
	}
	return reader
}

func (c *commandSet) expandMessageSkills(messages []agent.Message) {
	for i := range messages {
		for j, block := range messages[i].Content {
			if block.Type == "text" {
				if expanded, ok := c.ExpandSkillInput(block.Text); ok {
					messages[i].Content[j].Text = expanded
				}
			}
		}
	}
}

// AutocompleteNames filters editor suggestions separately from callable commands.
func (c *commandSet) AutocompleteNames() []string {
	names := c.Names()
	enabled, _ := c.SkillAutocomplete()
	if !enabled {
		names = slices.DeleteFunc(names, func(name string) bool { return strings.HasPrefix(name, "skill:") })
	}
	return names
}

func (c *commandSet) SkillAutocomplete() (enabled, projectOverride bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.res.SkillCommandsEnabled(), c.res.ProjectSetting(resources.EnableSkillCommandsSetting)
}

func (c *commandSet) SetSkillAutocomplete(ctx context.Context, enabled bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	res := c.res
	if res.ProjectSetting(resources.EnableSkillCommandsSetting) {
		return errors.New("skill command autocomplete is set by project settings")
	}
	if err := resources.SetUserSetting(res.Home, resources.EnableSkillCommandsSetting, enabled); err != nil {
		return err
	}
	updated := *res
	updated.Settings = maps.Clone(res.Settings)
	if updated.Settings == nil {
		updated.Settings = make(map[string]json.RawMessage)
	}
	updated.Settings[resources.EnableSkillCommandsSetting], _ = json.Marshal(enabled)
	c.res = &updated
	return nil
}

func (c *commandSet) SkillConfig() []resources.ConfigResource {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.res.SkillConfig()
}
