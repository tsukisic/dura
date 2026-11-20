package cli

import (
	"context"
	"errors"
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

func (c *commandSet) expandMessagePrompts(messages []agent.Message) {
	for i := range messages {
		for j, block := range messages[i].Content {
			if block.Type == "text" {
				if expanded, ok := c.ExpandPromptInput(block.Text); ok {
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
	c.mu.RLock()
	res := c.res
	c.mu.RUnlock()
	if res.ProjectSetting(resources.EnableSkillCommandsSetting) {
		return errors.New("skill command autocomplete is set by project settings")
	}
	if err := resources.SetUserSetting(res.Home, resources.EnableSkillCommandsSetting, enabled); err != nil {
		return err
	}
	return c.reload(ctx)
}

func (c *commandSet) SkillConfig() []resources.ConfigResource {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.res.SkillConfig()
}

func (c *commandSet) SetSkillEnabled(ctx context.Context, item resources.ConfigResource, enabled bool) error {
	c.mu.RLock()
	res := c.res
	c.mu.RUnlock()
	project := item.Project || item.Override != nil
	if err := resources.SetResourceOverride(res.CWD, res.Home, item, project, res.Trusted, &enabled); err != nil {
		return err
	}
	return c.reload(ctx)
}
