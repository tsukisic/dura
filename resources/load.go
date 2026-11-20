// Package resources discovers GoPi configuration, context and package resources.
package resources

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

type ContextFile struct {
	Path    string
	Content string
}

type Skill struct {
	Name, Description, Path, Content string
	DisableModelInvocation           bool
}

type Prompt struct {
	Name, Description, ArgumentHint, Path, Content string
}

type Theme struct {
	Name, Path string
	Colors     map[string]json.RawMessage
	Vars       map[string]json.RawMessage
	Data       json.RawMessage
}

// Resources is a snapshot of the visible configuration. Diagnostics carry
// individual file or package errors that did not prevent discovery.
type Resources struct {
	CWD, Home    string
	Trusted      bool
	System       string
	AppendSystem string
	Context      []ContextFile
	Skills       []Skill
	Prompts      []Prompt
	Themes       []Theme
	Extensions   []string
	MCPPaths     []string
	Settings     map[string]json.RawMessage
	Packages     []Package
	Diagnostics  []error

	configResources                 []ConfigResource
	userOverrides, projectOverrides resourceOverrides
	projectSettings                 map[string]json.RawMessage
}

// Load inventories resources on disk. trusted is the caller's effective
// project decision for this session. Package installation is explicit.
func Load(cwd, home string, trusted bool) (*Resources, error) {
	cwd, err := canonicalDir(cwd)
	if err != nil {
		return nil, err
	}
	if home == "" {
		return nil, errors.New("resources: agent home is required")
	}
	home, err = filepath.Abs(home)
	if err != nil {
		return nil, err
	}
	result := &Resources{CWD: cwd, Home: home, Trusted: trusted, Settings: make(map[string]json.RawMessage)}
	dirs := []string{home}
	project := filepath.Join(cwd, ProjectDir)
	if trusted && project != home {
		dirs = append(dirs, project)
	}
	result.loadContext()
	var packages []packageEntry
	var settingsByScope []map[string]json.RawMessage
	for _, dir := range dirs {
		projectScope := dir != home
		settings, err := readSettings(dir)
		result.diagnostic(err)
		overrides, err := readResourceOverrides(settings)
		result.diagnostic(err)
		if projectScope {
			result.projectOverrides = overrides
			result.projectSettings = settings
		} else {
			result.userOverrides = overrides
		}
		settingsByScope = append(settingsByScope, settings)
		for key, value := range settings {
			if key != "packages" && key != resourceOverridesKey {
				result.Settings[key] = value
			}
		}
		entries, err := configuredPackages(settings, dir, projectScope)
		result.diagnostic(err)
		packages = mergePackages(packages, entries)
	}
	for i, dir := range dirs {
		result.loadLocalSettings(dir, settingsByScope[i])
	}
	if trusted {
		for _, dir := range ancestors(cwd) {
			// Direct project resources take precedence over shared skill folders.
			result.discoverConfiguredPaths("skills", filepath.Join(dir, ".agents", "skills"), false, false)
		}
	}
	for _, entry := range packages {
		pkg, manifest, err := entry.resolve(home)
		result.Packages = append(result.Packages, pkg)
		if err != nil {
			result.diagnostic(err)
			continue
		}
		for _, item := range result.packageResources(entry, pkg, manifest) {
			result.addConfiguredResource(item, false)
		}
	}
	return result, nil
}

// ProjectSetting reports whether the trusted project supplies an effective setting.
func (r *Resources) ProjectSetting(key string) bool {
	_, ok := r.projectSettings[key]
	return ok
}

// Refresh rebuilds the snapshot using the same per-session trust decision.
func (r *Resources) Refresh() (*Resources, error) {
	return Load(r.CWD, r.Home, r.Trusted)
}

// SystemPrompt assembles the configured system prompt, append file, project
// context and skill index. A nonempty base takes precedence over SYSTEM.md.
func (r *Resources) SystemPrompt(base string) string {
	var sections []string
	if base == "" {
		base = r.System
	}
	if base != "" {
		sections = append(sections, base)
	}
	if r.AppendSystem != "" {
		sections = append(sections, r.AppendSystem)
	}
	for _, context := range r.Context {
		sections = append(sections, "## Project context: "+context.Path+"\n\n"+context.Content)
	}
	var skills []string
	for _, skill := range r.Skills {
		if !skill.DisableModelInvocation {
			skills = append(skills, fmt.Sprintf("- %s: %s (%s)", skill.Name, skill.Description, skill.Path))
		}
	}
	if len(skills) != 0 {
		sections = append(sections, "## Available skills\nRead the skill file before using a matching skill.\n"+strings.Join(skills, "\n"))
	}
	return strings.Join(sections, "\n\n")
}

// Theme returns the named theme, or the configured theme when name is empty.
func (r *Resources) Theme(name string) (Theme, bool) {
	if name == "" {
		_ = json.Unmarshal(r.Settings["theme"], &name)
	}
	for _, theme := range r.Themes {
		if theme.Name == name {
			return theme, true
		}
	}
	return Theme{}, false
}

func (r *Resources) loadContext() {
	dirs := ancestors(r.CWD)
	slices.Reverse(dirs)
	dirs = append([]string{r.Home}, dirs...)
	seen := make(map[string]bool)
	for _, dir := range dirs {
		for _, name := range []string{"AGENTS.override.md", "AGENTS.md", "AGENTS.MD", "CLAUDE.md", "CLAUDE.MD"} {
			path := filepath.Join(dir, name)
			if seen[path] {
				break
			}
			var data []byte
			var err error
			if dir == r.Home || r.Trusted {
				data, err = readRegular(path)
			} else {
				// Context remains visible in untrusted projects. Keep reads
				// inside the directory even when a context file is a symlink.
				data, err = readRootFile(dir, name)
			}
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				r.diagnostic(err)
				continue
			}
			seen[path] = true
			r.Context = append(r.Context, ContextFile{Path: path, Content: string(stripBOM(data))})
			break
		}
	}
}

var resourceKinds = []string{"extensions", "skills", "prompts", "themes"}

func (r *Resources) loadLocalSettings(dir string, settings map[string]json.RawMessage) {
	for name, destination := range map[string]*string{"SYSTEM.md": &r.System, "APPEND_SYSTEM.md": &r.AppendSystem} {
		path := filepath.Join(dir, name)
		if data, err := readRegular(path); err == nil {
			*destination = strings.TrimSpace(string(stripBOM(data)))
		} else if !errors.Is(err, os.ErrNotExist) {
			r.diagnostic(err)
		}
	}
	mcp := filepath.Join(dir, "mcp.json")
	if info, err := os.Stat(mcp); err == nil && info.Mode().IsRegular() {
		r.MCPPaths = append(r.MCPPaths, mcp)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		r.diagnostic(err)
	}
	for _, kind := range resourceKinds {
		r.discoverConfiguredPaths(kind, filepath.Join(dir, kind), false, true)
		raw, ok := settings[kind]
		if !ok {
			continue
		}
		var paths []string
		if err := json.Unmarshal(raw, &paths); err != nil {
			r.diagnostic(fmt.Errorf("%s %s: %w", dir, kind, err))
			continue
		}
		for _, path := range paths {
			r.discoverConfiguredPaths(kind, absoluteFrom(dir, path), true, true)
		}
	}
}

func (r *Resources) diagnostic(err error) {
	if err != nil {
		r.Diagnostics = append(r.Diagnostics, err)
	}
}

func stripBOM(data []byte) []byte {
	return bytes.TrimPrefix(data, []byte("\ufeff"))
}

func readRegular(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s: expected a regular file", path)
	}
	return os.ReadFile(path)
}

func readRootFile(dir, name string) ([]byte, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Stat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s: expected a regular file", filepath.Join(dir, name))
	}
	return root.ReadFile(name)
}

func absoluteFrom(dir, path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(dir, path)
}
