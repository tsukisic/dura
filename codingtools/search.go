package codingtools

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/tsukisic/gopi/agent"
)

type searchArgs struct {
	Pattern *string
	Path    string
	Limit   *float64
}

func lsTool(ctx context.Context, cwd string, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	var args struct {
		Path  string
		Limit *float64
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	path := resolvePath(cwd, args.Path)
	info, err := os.Stat(path)
	if err != nil {
		return nil, searchPathError(path, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("Not a directory: %s", path)
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	slices.SortStableFunc(entries, func(a, b os.DirEntry) int {
		return strings.Compare(strings.ToLower(a.Name()), strings.ToLower(b.Name()))
	})
	limit := resultLimit(args.Limit, 500)
	var output headOutput
	var notices []string
	count := 0
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := entry.Name()
		info, err := os.Stat(filepath.Join(path, name))
		if err != nil {
			continue
		}
		if count == limit {
			notices = append(notices, fmt.Sprintf("%d entries limit reached. Use limit=%d for more", limit, limit*2))
			break
		}
		if info.IsDir() {
			name += "/"
		}
		output.add(name, len(name))
		count++
	}
	if count == 0 {
		return textResult("(empty directory)"), nil
	}
	return textResult(output.withNotices(notices...)), nil
}

func findTool(ctx context.Context, cwd string, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	var args searchArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	pattern, err := requireString(args.Pattern, "pattern")
	if err != nil {
		return nil, err
	}
	root := resolvePath(cwd, args.Path)
	if _, err := os.Stat(root); err != nil {
		return nil, searchPathError(root, err)
	}
	limit := resultLimit(args.Limit, 1000)
	rawPattern := trimDotSlash(pattern)
	fd, err := exec.LookPath("fd")
	if err != nil {
		fd, err = exec.LookPath("fdfind")
	}
	if err != nil {
		return findWalkFallback(ctx, root, rawPattern, limit)
	}
	flags := []string{"--color=never", "--hidden", "--glob", "--print0", "--max-results", strconv.Itoa(limit + 1)}
	if !withinGit(root) {
		flags = append(flags, "--no-require-git")
	}
	fdPattern := rawPattern
	if strings.ContainsRune(fdPattern, '/') {
		flags = append(flags, "--full-path")
		if !filepath.IsAbs(fdPattern) {
			if fdPattern == strings.ToLower(fdPattern) {
				flags = append(flags, "--ignore-case")
			}
			escape := strings.NewReplacer("\\", "\\\\", "*", "\\*", "?", "\\?", "[", "\\[", "]", "\\]", "{", "\\{", "}", "\\}")
			fdPattern = escape.Replace(strings.TrimRight(filepath.ToSlash(root), "/")) + "/" + fdPattern
		}
	}
	flags = append(flags, "--", fdPattern, root)

	var output headOutput
	count := 0
	cmd := exec.Command(fd, flags...)
	var stderr errorOutput
	cmd.Stderr = &stderr
	result, err := runProcess(ctx, cmd, func(stream io.Reader) error {
		reader := bufio.NewReader(stream)
		for {
			entry, err := reader.ReadString(0)
			if entry != "" {
				count++
				if count <= limit {
					entry = strings.TrimSuffix(entry, "\x00")
					isDir := strings.HasSuffix(entry, string(filepath.Separator))
					relative, relErr := filepath.Rel(root, entry)
					if relErr == nil {
						entry = relative
					}
					entry = filepath.ToSlash(entry)
					if isDir && !strings.HasSuffix(entry, "/") {
						entry += "/"
					}
					output.add(entry, len(entry))
				}
			}
			if err != nil {
				if err == io.EOF {
					return nil
				}
				return err
			}
		}
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return findWalkFallback(ctx, root, rawPattern, limit)
	}
	if result.interrupted != nil {
		return nil, result.interrupted
	}
	if result.outputErr != nil {
		return nil, result.outputErr
	}
	if result.waitErr != nil && count == 0 {
		// Fall back to pure-Go walk when fd is a broken shim (e.g. unset mise version) or fails.
		return findWalkFallback(ctx, root, rawPattern, limit)
	}
	if count == 0 {
		return textResult("No files found matching pattern"), nil
	}
	var notices []string
	if count > limit {
		notices = append(notices, fmt.Sprintf("%d results limit reached. Use limit=%d for more, or refine pattern", limit, limit*2))
	}
	return textResult(output.withNotices(notices...)), nil
}

func findWalkFallback(ctx context.Context, root, pattern string, limit int) ([]agent.Block, error) {
	fullPath := strings.ContainsRune(pattern, '/')
	ignoreCase := pattern == strings.ToLower(pattern)
	matchPattern := pattern
	if ignoreCase {
		matchPattern = strings.ToLower(matchPattern)
	}
	var output headOutput
	count := 0
	stopWalk := errors.New("limit reached")
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			// Skip unreadable entries (e.g. protected folders inside $HOME) rather than aborting find.
			if p == root {
				return walkErr
			}
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(root, p)
		if err != nil || rel == "." {
			return nil
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		slashRel := filepath.ToSlash(rel)
		candidate := d.Name()
		if fullPath {
			candidate = slashRel
		}
		if ignoreCase {
			candidate = strings.ToLower(candidate)
		}
		if !globMatch(matchPattern, candidate) {
			return nil
		}
		count++
		if count > limit {
			return stopWalk
		}
		entry := slashRel
		if d.IsDir() && !strings.HasSuffix(entry, "/") {
			entry += "/"
		}
		output.add(entry, len(entry))
		return nil
	})
	if err != nil && !errors.Is(err, stopWalk) {
		return nil, err
	}
	if count == 0 {
		return textResult("No files found matching pattern"), nil
	}
	var notices []string
	if count > limit {
		notices = append(notices, fmt.Sprintf("%d results limit reached. Use limit=%d for more, or refine pattern", limit, limit*2))
	}
	return textResult(output.withNotices(notices...)), nil
}

// globMatch matches slash-separated paths supporting ** recursive wildcards
// alongside path.Match's *, ?, and [...] syntax.
func globMatch(pattern, name string) bool {
	if !strings.Contains(pattern, "**") {
		ok, _ := path.Match(pattern, name)
		return ok
	}
	return matchSegments(strings.Split(pattern, "/"), strings.Split(name, "/"))
}

func matchSegments(pat, segs []string) bool {
	for len(pat) > 0 {
		if pat[0] == "**" {
			for len(pat) > 1 && pat[1] == "**" {
				pat = pat[1:]
			}
			if len(pat) == 1 {
				return true
			}
			for i := 0; i <= len(segs); i++ {
				if matchSegments(pat[1:], segs[i:]) {
					return true
				}
			}
			return false
		}
		if len(segs) == 0 {
			return false
		}
		ok, err := path.Match(pat[0], segs[0])
		if err != nil || !ok {
			return false
		}
		pat = pat[1:]
		segs = segs[1:]
	}
	return len(segs) == 0
}

func grepTool(ctx context.Context, cwd string, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	var args struct {
		searchArgs
		Glob       string
		IgnoreCase bool
		Literal    bool
		Context    float64
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	pattern, err := requireString(args.Pattern, "pattern")
	if err != nil {
		return nil, err
	}
	root := resolvePath(cwd, args.Path)
	info, err := os.Stat(root)
	if err != nil {
		return nil, searchPathError(root, err)
	}
	contextLines := max(0, boundedCount(args.Context))
	flags := []string{"--no-config", "--json", "--line-number", "--color=never", "--hidden"}
	if args.IgnoreCase {
		flags = append(flags, "--ignore-case")
	}
	if args.Literal {
		flags = append(flags, "--fixed-strings")
	}
	if args.Glob != "" {
		glob := trimDotSlash(args.Glob)
		if strings.HasPrefix(args.Glob, "!") {
			glob = "!" + trimDotSlash(args.Glob[1:])
		}
		flags = append(flags, "--glob", glob)
	}
	if contextLines > 0 {
		flags = append(flags, "--context", strconv.Itoa(contextLines))
	}
	pathArg := root
	if info.IsDir() {
		pathArg = "."
	}
	flags = append(flags, "--", pattern, pathArg)
	cmd := exec.Command("rg", flags...)
	if info.IsDir() {
		cmd.Dir = root
	}
	var stderr errorOutput
	cmd.Stderr = &stderr

	work, stop := context.WithCancel(ctx)
	defer stop()
	matches := grepMatches{limit: resultLimit(args.Limit, 100), context: contextLines, root: root, directory: info.IsDir()}
	endedAtLimit := false
	result, err := runProcess(work, cmd, func(stream io.Reader) error {
		reader := bufio.NewReader(stream)
		for {
			line, err := reader.ReadBytes('\n')
			if matches.add(line) {
				endedAtLimit = true
				stop()
				return nil
			}
			if err != nil {
				if err == io.EOF {
					return nil
				}
				return err
			}
		}
	})
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return nil, errors.New("grep requires rg on PATH")
		}
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if result.outputErr != nil {
		return nil, result.outputErr
	}
	if !endedAtLimit && result.waitErr != nil && exitCode(result.waitErr) != 1 {
		return nil, stderr.commandError("ripgrep", result.waitErr)
	}
	return textResult(matches.result()), nil
}

type rgText struct {
	Text  string
	Bytes []byte
}

func (t rgText) value() string {
	if t.Bytes != nil {
		return strings.ToValidUTF8(string(t.Bytes), "�")
	}
	return t.Text
}

type grepMatches struct {
	root        string
	directory   bool
	limit       int
	context     int
	count       int
	extraMatch  bool
	clippedLine bool
	lastFile    string
	trailingEnd int
	output      headOutput
}

// add returns true once another match and the last retained context window
// have both been observed.
func (m *grepMatches) add(line []byte) bool {
	var event struct {
		Type string
		Data struct {
			Path   rgText
			Lines  rgText
			Number int `json:"line_number"`
		}
	}
	if json.Unmarshal(line, &event) != nil || (event.Type != "match" && event.Type != "context") {
		return false
	}
	path, number := event.Data.Path.value(), event.Data.Number
	if path == "" || number == 0 {
		return false
	}
	isMatch := event.Type == "match"
	if m.count < m.limit {
		m.addLine(path, number, event.Data.Lines.value(), isMatch)
		if isMatch {
			m.count++
			m.lastFile = path
			m.trailingEnd = number + m.context
		}
		return false
	}
	inContext := path == m.lastFile && number <= m.trailingEnd
	if inContext {
		m.addLine(path, number, event.Data.Lines.value(), false)
	}
	m.extraMatch = m.extraMatch || isMatch
	return m.extraMatch && (!inContext || number == m.trailingEnd)
}

func (m *grepMatches) addLine(path string, number int, text string, match bool) {
	relative := filepath.Base(path)
	if m.directory {
		if filepath.IsAbs(path) {
			if rel, err := filepath.Rel(m.root, path); err == nil {
				relative = rel
			}
		} else {
			relative = filepath.Clean(path)
		}
	}
	relative = filepath.ToSlash(relative)
	text = strings.TrimSuffix(strings.TrimSuffix(text, "\n"), "\r")
	const maxMatchUnits = 500
	units := 0
	for byteIndex, r := range text {
		units += utf16.RuneLen(r)
		if units > maxMatchUnits {
			text = text[:byteIndex] + "... [truncated]"
			m.clippedLine = true
			break
		}
	}
	sep := "-"
	if match {
		sep = ":"
	}
	line := relative + sep + strconv.Itoa(number) + sep + " " + text
	m.output.add(line, len(line))
}

func (m *grepMatches) result() string {
	if m.count == 0 {
		return "No matches found"
	}
	var notices []string
	if m.extraMatch {
		notices = append(notices, fmt.Sprintf("%d matches limit reached. Use limit=%d for more, or refine pattern", m.limit, m.limit*2))
	}
	if m.output.limitedBy == byteLimit {
		notices = append(notices, formatSize(maxBytes)+" limit reached")
	}
	if m.clippedLine {
		notices = append(notices, "Some lines truncated to 500 chars. Use read tool to see full lines")
	}
	return appendNotices(m.output.text.String(), notices)
}

func trimDotSlash(pattern string) string {
	for strings.HasPrefix(pattern, "./") {
		pattern = pattern[2:]
	}
	return pattern
}

func withinGit(path string) bool {
	for {
		if _, err := os.Stat(filepath.Join(path, ".git")); err == nil {
			return true
		}
		parent := filepath.Dir(path)
		if parent == path {
			return false
		}
		path = parent
	}
}

func searchPathError(path string, err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("Path not found: %s: %w", path, err)
	}
	return err
}

type errorOutput struct{ strings.Builder }

func (e *errorOutput) Write(p []byte) (int, error) {
	room := 4096 - e.Len()
	if room > 0 {
		e.Builder.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}

func (e *errorOutput) commandError(name string, err error) error {
	if message := strings.TrimSpace(e.String()); message != "" {
		return errors.New(message)
	}
	return fmt.Errorf("%s: %w", name, err)
}
