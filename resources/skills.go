package resources

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
)

func userAgentsSkillDir() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	if resolved, err := canonicalDir(home); err == nil {
		home = resolved
	}
	return filepath.Join(home, ".agents", "skills")
}

func projectAgentsSkillDirs(cwd, userSkillsDir string) []string {
	var dirs []string
	for _, dir := range ancestors(cwd) {
		skills := filepath.Join(dir, ".agents", "skills")
		if skills != userSkillsDir {
			dirs = append(dirs, skills)
		}
		if _, err := os.Stat(filepath.Join(dir, ".git")); err == nil {
			break
		}
	}
	return dirs
}

func discoverSkills(dir string, shared bool) ([]string, error) {
	return walkSkills(dir, dir, shared, nil, nil)
}

func walkSkills(dir, root string, shared bool, parents []os.FileInfo, inherited []skillIgnoreRule) ([]string, error) {
	current, err := os.Stat(dir)
	if err != nil {
		return nil, err
	}
	for _, parent := range parents {
		if os.SameFile(parent, current) {
			return nil, nil
		}
	}
	parents = append(parents, current)
	rules := readSkillIgnoreRules(dir, root, inherited)
	skill := filepath.Join(dir, "SKILL.md")
	if info, err := os.Stat(skill); err == nil && info.Mode().IsRegular() && !ignoredSkillPath(root, skill, false, rules) {
		return []string{skill}, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".") || entry.Name() == "node_modules" {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		info, err := os.Stat(path)
		if err != nil || ignoredSkillPath(root, path, info.IsDir(), rules) {
			continue
		}
		if info.IsDir() {
			children, _ := walkSkills(path, root, shared, parents, rules)
			files = append(files, children...)
			continue
		}
		// Shared roots collect markdown below the root. Dura roots accept
		// legacy loose markdown only at the root.
		acceptMarkdown := shared && dir != root || !shared && dir == root
		if acceptMarkdown && info.Mode().IsRegular() && filepath.Ext(path) == ".md" {
			files = append(files, path)
		}
	}
	return files, nil
}

type skillIgnoreRule struct {
	pattern   string
	include   bool
	directory bool
}

func readSkillIgnoreRules(dir, root string, inherited []skillIgnoreRule) []skillIgnoreRule {
	relative, _ := filepath.Rel(root, dir)
	rules := inherited
	for _, name := range []string{".gitignore", ".ignore", ".fdignore"} {
		data, err := readRegular(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		for line := range strings.SplitSeq(string(stripBOM(data)), "\n") {
			pattern := strings.TrimRight(line, "\r ")
			if pattern == "" || strings.HasPrefix(pattern, "#") {
				continue
			}
			pattern, include := strings.CutPrefix(pattern, "!")
			pattern, directory := strings.CutSuffix(pattern, "/")
			pattern, anchored := strings.CutPrefix(pattern, "/")
			if relative != "." {
				pattern = filepath.ToSlash(relative) + "/" + pattern
			} else if !anchored && !strings.Contains(pattern, "/") {
				pattern = "**/" + pattern
			}
			rules = append(rules, skillIgnoreRule{pattern, include, directory})
		}
	}
	return rules
}

func ignoredSkillPath(root, path string, directory bool, rules []skillIgnoreRule) bool {
	relative, _ := filepath.Rel(root, path)
	ignored := false
	for _, rule := range rules {
		if (!rule.directory || directory) && globMatch(rule.pattern, filepath.ToSlash(relative)) {
			ignored = !rule.include
		}
	}
	return ignored
}

func (r *Resources) loadSkills(user, project map[string]json.RawMessage, projectDir string) {
	sharedUserDir := userAgentsSkillDir()
	projectEntries := r.skillEntries(projectDir, project)
	if projectDir != "" {
		r.discoverSkillEntries(projectDir, projectEntries, true)
		r.discoverSkillPath(filepath.Join(projectDir, "skills"), projectDir, projectEntries, false, true, false)
	}
	if r.Trusted {
		for _, dir := range projectAgentsSkillDirs(r.CWD, sharedUserDir) {
			r.discoverSkillPath(dir, filepath.Dir(dir), projectEntries, true, true, false)
		}
	}
	entries := r.skillEntries(r.Home, user)
	r.discoverSkillEntries(r.Home, entries, false)
	r.discoverSkillPath(filepath.Join(r.Home, "skills"), r.Home, entries, false, false, false)
	if sharedUserDir != "" {
		r.discoverSkillPath(sharedUserDir, filepath.Dir(sharedUserDir), entries, true, false, false)
	}
}

func (r *Resources) skillEntries(dir string, settings map[string]json.RawMessage) []string {
	var entries []string
	if raw := settings["skills"]; raw != nil {
		if err := json.Unmarshal(raw, &entries); err != nil {
			r.diagnostic(fmt.Errorf("%s skills: %w", dir, err))
		}
	}
	return entries
}

func (r *Resources) discoverSkillEntries(base string, entries []string, project bool) {
	for _, entry := range entries {
		if entry != "" && !strings.ContainsRune("!+-", rune(entry[0])) && !strings.ContainsAny(entry, "*?") {
			r.discoverSkillPath(absoluteFrom(base, expandResourceHome(entry)), base, entries, false, project, true)
		}
	}
}

func (r *Resources) discoverSkillPath(path, base string, entries []string, shared, project, required bool) {
	var files []string
	var err error
	if shared {
		files, err = discoverSkills(path, true)
	} else {
		files, err = discoverSkillFiles(path)
	}
	if err != nil {
		if required || !errors.Is(err, os.ErrNotExist) {
			r.diagnostic(err)
		}
		return
	}
	for _, file := range files {
		item := localSkill(file)
		item.Enabled = skillEnabled(file, base, entries)
		item.Project = project
		r.addConfiguredSkill(item)
	}
}

func skillEnabled(file, base string, entries []string) bool {
	relative, _ := filepath.Rel(base, file)
	exact := []string{filepath.ToSlash(file), filepath.ToSlash(relative)}
	patterns := append([]string{filepath.Base(file)}, exact...)
	if filepath.Base(file) == "SKILL.md" {
		exact = append(exact, filepath.ToSlash(filepath.Dir(file)), filepath.ToSlash(filepath.Dir(relative)))
		patterns = append(patterns, filepath.Base(filepath.Dir(file)), exact[2], exact[3])
	}
	excluded, included, forceExcluded := false, false, false
	for _, entry := range entries {
		if len(entry) < 2 {
			continue
		}
		pattern := filepath.ToSlash(filepath.Clean(expandResourceHome(entry[1:])))
		switch entry[0] {
		case '!':
			for _, candidate := range patterns {
				excluded = excluded || globMatch(pattern, candidate)
			}
		case '+', '-':
			for _, candidate := range exact {
				if pattern == candidate {
					included = included || entry[0] == '+'
					forceExcluded = forceExcluded || entry[0] == '-'
				}
			}
		}
	}
	return !forceExcluded && (!excluded || included)
}

func expandResourceHome(path string) string {
	if home, err := os.UserHomeDir(); err == nil {
		if path == "~" {
			return home
		}
		if rest, ok := strings.CutPrefix(path, "~/"); ok {
			return filepath.Join(home, rest)
		}
	}
	return path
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
