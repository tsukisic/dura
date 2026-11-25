package resources

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
)

const EnableSkillCommandsSetting = "enableSkillCommands"

func (r *Resources) settingBool(key string, fallback bool) bool {
	var value *bool
	if json.Unmarshal(r.Settings[key], &value) == nil && value != nil {
		return *value
	}
	return fallback
}

// SkillCommandsEnabled reports whether skill names appear in autocomplete.
func (r *Resources) SkillCommandsEnabled() bool {
	return r.settingBool(EnableSkillCommandsSetting, true)
}

// ReadUserSettings reads the personal settings file without applying project settings.
func ReadUserSettings(home string) (map[string]json.RawMessage, error) {
	if home == "" {
		return nil, errors.New("resources: agent home is required")
	}
	return readSettings(home)
}

// SetUserSetting replaces one personal setting while preserving the other fields.
func SetUserSetting(home, key string, value any) error {
	if home == "" {
		return errors.New("resources: agent home is required")
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	path := filepath.Join(home, "settings.json")
	return withLock(path, func() error {
		settings, err := readSettings(home)
		if err != nil {
			return err
		}
		if settings == nil {
			settings = make(map[string]json.RawMessage)
		}
		settings[key] = raw
		return writeJSON(path, settings)
	})
}

// ConfigResource is an installed resource and its effective enabled state.
type ConfigResource struct {
	Kind, Path, Label, Name string
	Enabled                 bool
	Project                 bool
}

func localSkill(path string) ConfigResource {
	return ConfigResource{
		Kind: "skills", Path: path, Label: path, Enabled: true,
	}
}

func (r *Resources) addConfiguredSkill(item ConfigResource) {
	resolved, err := filepath.EvalSymlinks(item.Path)
	if err != nil {
		r.diagnostic(err)
		return
	}
	if r.configuredSkillFiles[resolved] {
		return
	}
	skill, err := readSkill(item.Path)
	if item.Enabled {
		r.diagnostic(err)
	}
	if skill.Name == "" {
		return
	}
	if r.configuredSkillFiles == nil {
		r.configuredSkillFiles = make(map[string]bool)
	}
	r.configuredSkillFiles[resolved] = true
	item.Name = skill.Name
	r.configResources = append(r.configResources, item)
	if item.Enabled {
		r.addSkill(skill, false)
	}
}

// SkillConfig lists discovered skills, with their discovery paths.
func (r *Resources) SkillConfig() []ConfigResource {
	return slices.Clone(r.configResources)
}

func readSettings(dir string) (map[string]json.RawMessage, error) {
	settings := make(map[string]json.RawMessage)
	err := readJSON(filepath.Join(dir, "settings.json"), &settings)
	return settings, err
}
