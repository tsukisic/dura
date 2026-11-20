package resources

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const resourceOverridesKey = "resourceOverrides"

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
	Kind, Source, Path, Label string
	Enabled                   bool
	Override                  *bool
	key                       string
}

func packageResource(entry packageEntry, kind, relative, file string) ConfigResource {
	filters, exists := entry.filters[kind]
	return ConfigResource{
		Kind: kind, Source: entry.source, Path: file, Label: relative,
		Enabled: !exists || matchRules(relative, filters),
		key:     "package:" + entry.parsed.identity + "|" + kind + "|" + relative,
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
	items := make([]ConfigResource, 0, len(res.configResources)+2)
	for _, name := range []string{"llama", "mcp"} {
		items = append(items, applyResourceOverrides(builtinResource(name), res.userOverrides, res.projectOverrides))
	}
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
	r.configResources = append(r.configResources, item)
	if item.Enabled {
		r.loadResource(item.Kind, item.Path, replace)
	}
}

func (r *Resources) discoverConfiguredPaths(kind, path string, required, replace bool) {
	paths, err := discover(kind, path)
	if err != nil {
		if required || !errors.Is(err, os.ErrNotExist) {
			r.diagnostic(err)
		}
		return
	}
	for _, file := range paths {
		item := localResource(kind, file)
		if kind == "skills" && strings.HasSuffix(file, string(filepath.Separator)+"SKILL.md") {
			item.Label = filepath.Dir(file)
		}
		r.addConfiguredResource(item, replace)
	}
}
