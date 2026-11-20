package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/resources"
)

func (o options) extensionResources(base *resources.Resources, declarations []extensions.ResourceDeclarations) (*resources.Resources, error) {
	res := *base
	res.Skills, res.Prompts, res.Themes = slices.Clone(base.Skills), slices.Clone(base.Prompts), slices.Clone(base.Themes)
	for _, d := range declarations {
		if !o.noSkills {
			var skills []resources.Skill
			err := addExtensionFiles(base.CWD, d.Source, "skills", d.SkillPaths, &skills,
				func(r *resources.Resources) []resources.Skill { return r.Skills },
				func(v resources.Skill) (string, string) { return v.Name, v.Path })
			if err != nil {
				return nil, err
			}
			if err := res.AddExtensionSkills(d.Source, skills); err != nil {
				return nil, err
			}
		}
		if !o.noPrompts {
			err := addExtensionFiles(base.CWD, d.Source, "prompts", d.PromptPaths, &res.Prompts,
				func(r *resources.Resources) []resources.Prompt { return r.Prompts },
				func(v resources.Prompt) (string, string) { return v.Name, v.Path })
			if err != nil {
				return nil, err
			}
		}
		if !o.noThemes {
			err := addExtensionFiles(base.CWD, d.Source, "themes", d.ThemePaths, &res.Themes,
				func(r *resources.Resources) []resources.Theme { return r.Themes },
				func(v resources.Theme) (string, string) { return v.Name, v.Path })
			if err != nil {
				return nil, err
			}
		}
	}
	return &res, nil
}

func addExtensionFiles[T any](cwd, source, kind string, paths []string, dest *[]T, items func(*resources.Resources) []T, key func(T) (string, string)) error {
	for _, path := range paths {
		if path == "" {
			return fmt.Errorf("extension %s: %s path is empty", source, kind)
		}
		if !filepath.IsAbs(path) {
			path = filepath.Join(filepath.Dir(source), path)
		}
		info, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("extension %s: %w", source, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("extension %s: %s must name a %s file", source, path, kind)
		}
		parsed := &resources.Resources{CWD: cwd}
		if err := parsed.AddPath(kind, path); err != nil {
			return fmt.Errorf("extension %s: %w", source, err)
		}
		for _, value := range items(parsed) {
			name, path := key(value)
			index := slices.IndexFunc(*dest, func(v T) bool {
				n, _ := key(v)
				return n == name
			})
			if index >= 0 {
				_, existing := key((*dest)[index])
				if existing != path {
					return fmt.Errorf("extension %s: %s name %q conflicts between %s and %s", source, kind, name, existing, path)
				}
				continue
			}
			*dest = append(*dest, value)
		}
	}
	return nil
}
