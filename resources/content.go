package resources

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

func isResource(kind, path string) bool {
	switch kind {
	case "skills", "prompts":
		return filepath.Ext(path) == ".md"
	case "themes":
		return filepath.Ext(path) == ".json"
	case "extensions":
		if slices.Contains([]string{".json", ".ts", ".js", ".mjs", ".cjs", ".mts", ".cts"}, filepath.Ext(path)) {
			return true
		}
		info, err := os.Stat(path)
		return err == nil && info.Mode().IsRegular() && info.Mode()&0111 != 0
	}
	return false
}

func discover(kind, path string) ([]string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		if info.Mode().IsRegular() && isResource(kind, path) {
			return []string{path}, nil
		}
		return nil, nil
	}
	if kind == "skills" {
		return discoverSkills(path, true)
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".") || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		child := filepath.Join(path, entry.Name())
		if entry.Type().IsRegular() && isResource(kind, child) {
			files = append(files, child)
		} else if kind == "extensions" && entry.IsDir() && entry.Name() != "node_modules" {
			for _, base := range []string{"index.ts", "index.js", "index.mjs"} {
				candidate := filepath.Join(child, base)
				if state, err := os.Stat(candidate); err == nil && state.Mode().IsRegular() {
					files = append(files, candidate)
					break
				}
			}
		}
	}
	return files, nil
}

func discoverSkills(dir string, top bool) ([]string, error) {
	skill := filepath.Join(dir, "SKILL.md")
	if info, err := os.Stat(skill); err == nil && info.Mode().IsRegular() {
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
		if entry.IsDir() {
			children, err := discoverSkills(path, false)
			if err != nil {
				return files, err
			}
			files = append(files, children...)
		} else if top && entry.Type().IsRegular() && isResource("skills", path) {
			files = append(files, path)
		}
	}
	return files, nil
}

func (r *Resources) loadResource(kind, path string, replace bool) {
	if kind == "extensions" {
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil {
			r.diagnostic(err)
			return
		}
		if !slices.Contains(r.Extensions, resolved) {
			r.Extensions = append(r.Extensions, resolved)
		}
		return
	}
	data, err := readRegular(path)
	if err != nil {
		r.diagnostic(err)
		return
	}
	data = stripBOM(data)
	name := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	if kind == "themes" {
		theme := Theme{Path: path, Data: data}
		if err := json.Unmarshal(data, &theme); err != nil {
			r.diagnostic(fmt.Errorf("%s: %w", path, err))
			return
		}
		if theme.Name == "" {
			theme.Name = name
		}
		r.Themes = putNamed(r.Themes, theme, theme.Name, replace, func(theme Theme) string { return theme.Name })
		return
	}
	meta, content := frontmatter(string(data))
	if kind == "prompts" {
		description := meta["description"]
		if description == "" {
			description = firstLine(content)
		}
		prompt := Prompt{Name: name, Description: description, ArgumentHint: meta["argument-hint"], Path: path, Content: content}
		r.Prompts = putNamed(r.Prompts, prompt, name, replace, func(prompt Prompt) string { return prompt.Name })
		return
	}
	if filepath.Base(path) == "SKILL.md" {
		name = filepath.Base(filepath.Dir(path))
	}
	if meta["name"] != "" {
		name = meta["name"]
	}
	if meta["description"] == "" {
		r.diagnostic(fmt.Errorf("%s: skill description is required", path))
		return
	}
	skill := Skill{
		Name: name, Description: meta["description"], Path: path, Content: content,
		DisableModelInvocation: strings.EqualFold(meta["disable-model-invocation"], "true"),
	}
	r.Skills = putNamed(r.Skills, skill, name, replace, func(skill Skill) string { return skill.Name })
}

func putNamed[T any](items []T, value T, name string, replace bool, key func(T) string) []T {
	for index, item := range items {
		if key(item) == name {
			if replace {
				items[index] = value
			}
			return items
		}
	}
	return append(items, value)
}

// Frontmatter reads the scalar metadata consumed by skills and prompts.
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

func firstLine(text string) string {
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			runes := []rune(line)
			if len(runes) > 60 {
				return string(runes[:60]) + "..."
			}
			return line
		}
	}
	return ""
}

var promptPlaceholder = regexp.MustCompile(`\$\{(\d+|ARGUMENTS|@):-([^}]*)\}|\$\{@:(\d+)(?::(\d+))?\}|\$(ARGUMENTS|@|\d+)`)

func (p Prompt) Render(args []string) string {
	all := strings.Join(args, " ")
	value := func(key string) string {
		if key == "@" || key == "ARGUMENTS" {
			return all
		}
		index, err := strconv.Atoi(key)
		if err != nil || index < 1 || index > len(args) {
			return ""
		}
		return args[index-1]
	}
	return promptPlaceholder.ReplaceAllStringFunc(p.Content, func(marker string) string {
		groups := promptPlaceholder.FindStringSubmatch(marker)
		switch {
		case groups[1] != "":
			if arg := value(groups[1]); arg != "" {
				return arg
			}
			return groups[2]
		case groups[3] != "":
			start, err := strconv.Atoi(groups[3])
			if err != nil || start > len(args) {
				return ""
			}
			start = max(0, start-1)
			end := len(args)
			if count, err := strconv.Atoi(groups[4]); err == nil {
				end = start + min(end-start, count)
			}
			return strings.Join(args[start:end], " ")
		default:
			return value(groups[5])
		}
	})
}

// ExpandPrompt expands a known /name command and its quoted arguments.
func (r *Resources) ExpandPrompt(input string) (string, bool) {
	input = strings.TrimSpace(input)
	name, ok := strings.CutPrefix(input, "/")
	if !ok {
		return "", false
	}
	var args string
	if space := strings.IndexFunc(name, unicode.IsSpace); space >= 0 {
		name, args = name[:space], name[space:]
	}
	for _, prompt := range r.Prompts {
		if prompt.Name == name {
			return prompt.Render(promptArgs(args)), true
		}
	}
	return "", false
}

func promptArgs(input string) []string {
	var args []string
	chars := []rune(input)
	for i := 0; i < len(chars); {
		if unicode.IsSpace(chars[i]) {
			i++
			continue
		}
		var arg strings.Builder
		var quote rune
		start := i
		if chars[i] == '\'' || chars[i] == '"' {
			quote = chars[i]
			i++
		}
		for ; i < len(chars); i++ {
			ch := chars[i]
			if quote != 0 {
				if ch == quote {
					quote = 0
					continue
				}
				if ch == '\\' && i+1 < len(chars) && chars[i+1] == quote {
					i++
					ch = chars[i]
				}
			} else if unicode.IsSpace(ch) {
				break
			}
			arg.WriteRune(ch)
		}
		if quote != 0 {
			i = start
			arg.Reset()
			for ; i < len(chars) && !unicode.IsSpace(chars[i]); i++ {
				arg.WriteRune(chars[i])
			}
		}
		args = append(args, arg.String())
	}
	return args
}

func checkPackagePath(root, path string) error {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	relative, err := filepath.Rel(root, resolved)
	if err != nil {
		return err
	}
	if !filepath.IsLocal(relative) {
		return errors.New("resource path leaves the package directory: " + path)
	}
	return nil
}
