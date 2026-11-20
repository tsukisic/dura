package resources

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
)

const resourceOverridesKey = "resourceOverrides"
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

type resourceOverrides map[string]bool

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
	Kind, Source, Path, Label, Name string
	Enabled                         bool
	Project                         bool
	Override                        *bool
	key                             string
}

func packageResource(entry packageEntry, kind, relative, file string) ConfigResource {
	filters, exists := entry.filters[kind]
	return ConfigResource{
		Kind: kind, Source: entry.source, Path: file, Label: relative,
		Enabled: !exists || matchRules(relative, filters), Project: entry.project,
		key: "package:" + entry.parsed.identity + "|" + kind + "|" + relative,
	}
}

func localResource(kind, path string) ConfigResource {
	return ConfigResource{
		Kind: kind, Path: path, Label: path, Enabled: true,
		key: "file:" + kind + "|" + path,
	}
}

func builtinResource(name string) ConfigResource {
	return ConfigResource{Kind: "extensions", Label: "builtin:" + name, Enabled: true, key: "builtin:" + name}
}

func readResourceOverrides(settings map[string]json.RawMessage) (resourceOverrides, error) {
	overrides := make(resourceOverrides)
	if raw := settings[resourceOverridesKey]; len(raw) != 0 {
		if err := json.Unmarshal(raw, &overrides); err != nil {
			return nil, fmt.Errorf("%s: %w", resourceOverridesKey, err)
		}
	}
	return overrides, nil
}

func applyResourceOverrides(item ConfigResource, user, project resourceOverrides) ConfigResource {
	if enabled, ok := user[item.key]; ok {
		item.Enabled = enabled
	}
	if enabled, ok := project[item.key]; ok {
		item.Enabled, item.Override = enabled, &enabled
	}
	return item
}

// BuiltinEnabled reports whether configuration enables a built-in extension.
func (r *Resources) BuiltinEnabled(name string) bool {
	return applyResourceOverrides(builtinResource(name), r.userOverrides, r.projectOverrides).Enabled
}

// ListResourceConfig includes disabled resources so they can be re-enabled.
func ListResourceConfig(cwd, home string, project, trusted bool) ([]ConfigResource, error) {
	if project && !trusted {
		return nil, ErrUntrusted
	}
	res, err := Load(cwd, home, project && trusted)
	if err != nil {
		return nil, err
	}
	items := []ConfigResource{applyResourceOverrides(builtinResource("mcp"), res.userOverrides, res.projectOverrides)}
	for _, item := range res.configResources {
		if !slices.ContainsFunc(items, func(existing ConfigResource) bool { return existing.key == item.key }) {
			items = append(items, item)
		}
	}
	return items, errors.Join(res.Diagnostics...)
}

// SetResourceOverride toggles a loaded resource in one settings file. A nil
// value removes the override and lets the lower scope set the enabled state.
func SetResourceOverride(cwd, home string, item ConfigResource, project, trusted bool, enabled *bool) error {
	if project && !trusted {
		return ErrUntrusted
	}
	if item.key == "" {
		return errors.New("resource must come from the configuration list")
	}
	cwd, home, err := packageDirs(cwd, home)
	if err != nil {
		return err
	}
	dir := home
	if project {
		dir = filepath.Join(cwd, ProjectDir)
	}
	path := filepath.Join(dir, "settings.json")
	return withLock(path, func() error {
		settings, err := readSettings(dir)
		if err != nil {
			return err
		}
		overrides, err := readResourceOverrides(settings)
		if err != nil {
			return err
		}
		if enabled == nil {
			delete(overrides, item.key)
		} else {
			if overrides == nil {
				overrides = make(resourceOverrides)
			}
			overrides[item.key] = *enabled
		}
		if len(overrides) == 0 {
			delete(settings, resourceOverridesKey)
		} else {
			if settings == nil {
				settings = make(map[string]json.RawMessage)
			}
			settings[resourceOverridesKey], _ = json.Marshal(overrides)
		}
		return writeJSON(path, settings)
	})
}

func (r *Resources) addConfiguredResource(item ConfigResource, replace bool) {
	item = applyResourceOverrides(item, r.userOverrides, r.projectOverrides)
	if item.Kind == "skills" {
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
			r.Skills = putNamed(r.Skills, skill, skill.Name, replace, func(skill Skill) string { return skill.Name })
		}
		return
	}
	r.configResources = append(r.configResources, item)
	if item.Enabled {
		r.loadResource(item.Kind, item.Path, replace)
	}
}

func (r *Resources) discoverConfiguredPaths(kind, path string, required, replace, project bool) {
	paths, err := discover(kind, path)
	if err != nil {
		if required || !errors.Is(err, os.ErrNotExist) {
			r.diagnostic(err)
		}
		return
	}
	for _, file := range paths {
		item := localResource(kind, file)
		item.Project = project
		r.addConfiguredResource(item, replace)
	}
}

// SkillConfig lists discovered skills, including those disabled in settings.
func (r *Resources) SkillConfig() []ConfigResource {
	var skills []ConfigResource
	for _, item := range r.configResources {
		if item.Kind == "skills" {
			skills = append(skills, item)
		}
	}
	return skills
}

// AddExtensionSkills records the extension's declared skills and applies saved file overrides.
func (r *Resources) AddExtensionSkills(source string, skills []Skill) error {
	project := false
	for _, item := range r.configResources {
		if item.Kind == "extensions" && item.Project {
			if resolved, err := filepath.EvalSymlinks(item.Path); err == nil && resolved == source {
				project = true
				break
			}
		}
	}
	r.configResources = slices.Clip(r.configResources)
	for _, skill := range skills {
		if slices.ContainsFunc(r.configResources, func(item ConfigResource) bool {
			return item.Kind == "skills" && item.Path == skill.Path
		}) {
			continue
		}
		item := localResource("skills", skill.Path)
		item.Name, item.Source, item.Project = skill.Name, source, project
		item = applyResourceOverrides(item, r.userOverrides, r.projectOverrides)
		if item.Enabled {
			for _, existing := range r.Skills {
				if existing.Name == skill.Name && existing.Path != skill.Path {
					return fmt.Errorf("extension %s: skills name %q conflicts between %s and %s", source, skill.Name, existing.Path, skill.Path)
				}
			}
			r.Skills = putNamed(r.Skills, skill, skill.Name, false, func(skill Skill) string { return skill.Name })
		}
		r.configResources = append(r.configResources, item)
	}
	return nil
}
