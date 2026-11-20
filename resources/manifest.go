package resources

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

func (r *Resources) packageResources(entry packageEntry, pkg Package, manifest packageManifest) []ConfigResource {
	var items []ConfigResource
	info, err := os.Stat(pkg.Path)
	if err != nil {
		r.diagnostic(err)
		return nil
	}
	if !info.IsDir() {
		return []ConfigResource{packageResource(entry, "extensions", filepath.Base(pkg.Path), pkg.Path)}
	}
	fields := manifest.GoPi
	if fields == nil {
		fields = manifest.Pi
	}
	hasResources := false
	for _, kind := range resourceKinds {
		if _, ok := fields[kind]; ok {
			hasResources = true
			break
		}
	}
	for _, kind := range resourceKinds {
		if kind == "skills" && r.loadOptions.NoSkills {
			continue
		}
		var files []string
		if hasResources {
			raw, ok := fields[kind]
			if !ok {
				continue
			}
			var patterns []string
			if err := json.Unmarshal(raw, &patterns); err != nil {
				r.diagnostic(fmt.Errorf("package %s %s: %w", pkg.Name, kind, err))
				continue
			}
			files = r.manifestPaths(pkg.Path, kind, patterns)
		} else {
			candidate := filepath.Join(pkg.Path, kind)
			err := checkPackagePath(pkg.Path, candidate)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				r.diagnostic(err)
				continue
			}
			files, err = discover(kind, candidate)
			r.diagnostic(err)
		}
		for _, file := range files {
			relative, err := filepath.Rel(pkg.Path, file)
			if err != nil {
				r.diagnostic(err)
				continue
			}
			if err := checkPackagePath(pkg.Path, file); err != nil {
				r.diagnostic(err)
				continue
			}
			items = append(items, packageResource(entry, kind, filepath.ToSlash(relative), file))
		}
	}
	return items
}

func (r *Resources) manifestPaths(root, kind string, patterns []string) []string {
	var files []string
	for _, pattern := range patterns {
		if strings.HasPrefix(pattern, "!") || strings.HasPrefix(pattern, "-") {
			continue
		}
		pattern = strings.TrimPrefix(pattern, "+")
		pattern = strings.TrimPrefix(filepath.ToSlash(pattern), "./")
		if !filepath.IsLocal(pattern) {
			r.diagnostic(fmt.Errorf("package %s: resource path leaves package directory: %q", root, pattern))
			continue
		}
		if strings.ContainsAny(pattern, "*?[") {
			err := filepath.WalkDir(root, func(file string, entry fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if file == root {
					return nil
				}
				if strings.HasPrefix(entry.Name(), ".") || entry.Name() == "node_modules" || entry.Type()&os.ModeSymlink != 0 {
					if entry.IsDir() {
						return filepath.SkipDir
					}
					return nil
				}
				relative, _ := filepath.Rel(root, file)
				if globMatch(pattern, filepath.ToSlash(relative)) {
					discovered, err := discover(kind, file)
					files = append(files, discovered...)
					r.diagnostic(err)
				}
				return nil
			})
			r.diagnostic(err)
			continue
		}
		candidate := filepath.Join(root, filepath.FromSlash(pattern))
		if err := checkPackagePath(root, candidate); err != nil {
			r.diagnostic(err)
			continue
		}
		discovered, err := discover(kind, candidate)
		files = append(files, discovered...)
		r.diagnostic(err)
	}
	var selected []string
	for _, file := range files {
		relative, _ := filepath.Rel(root, file)
		allowed := true
		for _, pattern := range patterns {
			if strings.HasPrefix(pattern, "!") || strings.HasPrefix(pattern, "-") {
				if matchesRule(filepath.ToSlash(relative), pattern[1:]) {
					allowed = false
				}
			}
		}
		if allowed && !slices.Contains(selected, file) {
			selected = append(selected, file)
		}
	}
	return selected
}

func matchRules(relative string, rules []string) bool {
	if len(rules) == 0 {
		return false
	}
	allowed := true
	for _, rule := range rules {
		if !strings.HasPrefix(rule, "!") && !strings.HasPrefix(rule, "-") {
			allowed = false
			break
		}
	}
	for _, rule := range rules {
		exclude := strings.HasPrefix(rule, "!") || strings.HasPrefix(rule, "-")
		if matchesRule(relative, strings.TrimPrefix(strings.TrimPrefix(strings.TrimPrefix(rule, "+"), "!"), "-")) {
			allowed = !exclude
		}
	}
	return allowed
}

func matchesRule(relative, rule string) bool {
	rule = strings.TrimPrefix(strings.TrimSuffix(rule, "/"), "./")
	return relative == rule || strings.HasPrefix(relative, rule+"/") || globMatch(rule, relative)
}

func globMatch(pattern, value string) bool {
	parts, names := strings.Split(pattern, "/"), strings.Split(value, "/")
	for len(parts) != 0 {
		part := parts[0]
		parts = parts[1:]
		if part == "**" {
			if len(parts) == 0 {
				return true
			}
			tail := strings.Join(parts, "/")
			for index := 0; index <= len(names); index++ {
				if globMatch(tail, strings.Join(names[index:], "/")) {
					return true
				}
			}
			return false
		}
		if len(names) == 0 {
			return false
		}
		match, _ := path.Match(part, names[0])
		if !match {
			return false
		}
		names = names[1:]
	}
	return len(names) == 0
}
