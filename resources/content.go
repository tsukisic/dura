package resources

import (
	"fmt"
	"html"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

func discoverSkillFiles(path string) ([]string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return discoverSkills(path, false)
	}
	if info.Mode().IsRegular() && filepath.Ext(path) == ".md" {
		return []string{path}, nil
	}
	return nil, nil
}

func readSkill(path string) (Skill, error) {
	data, err := readRegular(path)
	if err != nil {
		return Skill{}, err
	}
	meta, content := frontmatter(string(stripBOM(data)))
	name := filepath.Base(filepath.Dir(path))
	if meta["name"] != "" {
		name = meta["name"]
	}
	description := strings.TrimSpace(meta["description"])
	if description == "" {
		if filepath.Base(path) == "SKILL.md" {
			return Skill{}, fmt.Errorf("%s: skill description is required", path)
		}
		return Skill{}, nil
	}
	return Skill{
		Name: name, Description: description, Path: path, Content: content,
		DisableModelInvocation: strings.EqualFold(meta["disable-model-invocation"], "true"),
	}, nil
}

// Render expands an explicit skill invocation with its reference directory.
func (s Skill) Render(args string) string {
	body := fmt.Sprintf("<skill name=%q location=%q>\nReferences are relative to %s.\n\n%s\n</skill>",
		html.EscapeString(s.Name), html.EscapeString(s.Path), filepath.Dir(s.Path), strings.TrimSpace(s.Content))
	if args != "" {
		body += "\n\n" + args
	}
	return body
}

func (r *Resources) addSkill(skill Skill, replace bool) {
	for i, existing := range r.Skills {
		if existing.Name == skill.Name {
			if replace {
				r.Skills[i] = skill
			}
			return
		}
	}
	r.Skills = append(r.Skills, skill)
}

// frontmatter reads the scalar metadata consumed by skills.
func frontmatter(content string) (map[string]string, string) {
	content = strings.ReplaceAll(content, "\r\n", "\n")
	lines := strings.Split(content, "\n")
	if lines[0] != "---" {
		return nil, content
	}
	end := slices.Index(lines[1:], "---")
	if end < 0 {
		return nil, content
	}
	end++
	meta := make(map[string]string)
	for index := 1; index < end; index++ {
		line := lines[index]
		if len(line) == 0 || line[0] == ' ' || line[0] == '\t' || line[0] == '#' {
			continue
		}
		key, value, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		value = strings.TrimSpace(value)
		if strings.HasPrefix(value, ">") || strings.HasPrefix(value, "|") {
			separator := "\n"
			if value[0] == '>' {
				separator = " "
			}
			var parts []string
			for index+1 < end && (lines[index+1] == "" || strings.HasPrefix(lines[index+1], " ")) {
				index++
				parts = append(parts, strings.TrimSpace(lines[index]))
			}
			value = strings.TrimSpace(strings.Join(parts, separator))
		} else if decoded, err := strconv.Unquote(value); err == nil && strings.HasPrefix(value, "\"") {
			value = decoded
		} else if len(value) > 1 && value[0] == '\'' && value[len(value)-1] == '\'' {
			value = strings.ReplaceAll(value[1:len(value)-1], "''", "'")
		} else if plain, _, found := strings.Cut(value, " #"); found {
			value = strings.TrimSpace(plain)
		}
		meta[strings.TrimSpace(key)] = value
	}
	return meta, strings.Join(lines[end+1:], "\n")
}

// AddPath adds explicit process-scoped skills after normal discovery.
func (r *Resources) AddPath(kind, path string) error {
	if kind != "skills" {
		return fmt.Errorf("unknown resource kind %q", kind)
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(r.CWD, path)
	}
	files, err := discoverSkillFiles(path)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("%s contains no %s", path, kind)
	}
	before := len(r.Diagnostics)
	for _, file := range files {
		skill, err := readSkill(file)
		r.diagnostic(err)
		if skill.Name != "" {
			r.addSkill(skill, true)
		}
	}
	if len(r.Diagnostics) > before {
		return r.Diagnostics[before]
	}
	return nil
}
