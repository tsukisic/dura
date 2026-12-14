package codingtools

import (
	"bufio"
	"bytes"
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
	"regexp"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/tsukisic/dura/agent"
)

type searchArgs struct {
	Pattern *string
	Path    string
	Limit   *float64
}

func lsTool(ctx context.Context, cwd string, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	rawPath, limit, err := decodeLSArgs(raw)
	if err != nil {
		return nil, err
	}
	path := resolvePath(cwd, rawPath)
	info, err := os.Stat(path)
	if err != nil {
		return nil, searchPathError(path, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("not a directory: %s", path)
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	sortDirEntries(entries)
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
			return nil //nolint:nilerr // skip entries outside root instead of aborting find walk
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
		return fmt.Errorf("path not found: %s: %w", path, err)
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

var errStopSandboxWalk = errors.New("stop sandbox walk")

// walkSandboxReadable traverses dir purely in Go, invoking policy.CheckRead
// BEFORE every os.ReadDir or child visit so DenyRead and ProtectedPaths entries
// and descendants are never opened.
func walkSandboxReadable(
	ctx context.Context,
	dir string,
	policy NormalizedSandboxPolicy,
	openProbe func(path string),
	visit func(absPath string, entry fs.DirEntry, isDir bool) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := policy.CheckRead(dir); err != nil {
		return nil //nolint:nilerr // policy-denied directories are skipped silently during sandbox walk
	}
	if openProbe != nil {
		openProbe(dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil //nolint:nilerr // skip unreadable subdirectories instead of aborting sandbox walk
	}
	sortDirEntries(entries)
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		child := filepath.Join(dir, entry.Name())
		isSymlink := entry.Type()&os.ModeSymlink != 0
		isDir := entry.IsDir()
		if isSymlink {
			canonTarget, err := policy.ResolveAuthorizedTarget(child, false)
			if err != nil {
				continue
			}
			// Do not follow directory symlinks into recursive cycles, only check file targets.
			if st, statErr := os.Stat(canonTarget); statErr == nil && st.IsDir() {
				continue
			}
			isDir = false
		}
		if err := policy.CheckRead(child); err != nil {
			continue
		}
		if err := visit(child, entry, isDir); err != nil {
			if errors.Is(err, filepath.SkipDir) {
				continue
			}
			return err
		}
		if isDir {
			if err := walkSandboxReadable(ctx, child, policy, openProbe, visit); err != nil {
				return err
			}
		}
	}
	return nil
}

// sandboxFind performs a pure-Go glob search enforcing policy.CheckRead prior
// to opening any directory (never invoking external fd/fdfind).
func sandboxFind(
	ctx context.Context,
	policy NormalizedSandboxPolicy,
	openProbe func(path string),
	rawPath, pattern string,
	limit int,
) ([]agent.Block, error) {
	searchRoot, err := policy.ResolveAuthorizedTarget(rawPath, false)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(searchRoot)
	if err != nil {
		return nil, searchPathError(searchRoot, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("not a directory: %s", searchRoot)
	}

	fullPath := strings.ContainsRune(pattern, '/')
	ignoreCase := pattern == strings.ToLower(pattern)
	matchPattern := pattern
	if ignoreCase {
		matchPattern = strings.ToLower(matchPattern)
	}

	var output headOutput
	count := 0
	err = walkSandboxReadable(ctx, searchRoot, policy, openProbe, func(absPath string, entry fs.DirEntry, isDir bool) error {
		rel, relErr := filepath.Rel(searchRoot, absPath)
		if relErr != nil || rel == "." {
			return nil //nolint:nilerr // skip entries outside searchRoot instead of aborting walk
		}
		if isDir && entry.Name() == "objects" && filepath.Base(filepath.Dir(absPath)) == ".git" {
			return filepath.SkipDir
		}
		slashRel := filepath.ToSlash(rel)
		candidate := entry.Name()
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
			return errStopSandboxWalk
		}
		outEntry := slashRel
		if isDir && !strings.HasSuffix(outEntry, "/") {
			outEntry += "/"
		}
		output.add(outEntry, len(outEntry))
		return nil
	})
	if err != nil && !errors.Is(err, errStopSandboxWalk) {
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

// sandboxGrep performs a pure-Go content search enforcing policy.CheckRead
// BEFORE opening any directory or file (never invoking external rg).
func sandboxGrep(
	ctx context.Context,
	policy NormalizedSandboxPolicy,
	openProbe func(path string),
	rawPath, pattern, glob string,
	ignoreCase, literal bool,
	contextLines, limit int,
) ([]agent.Block, error) {
	searchRoot, err := policy.ResolveAuthorizedTarget(rawPath, false)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(searchRoot)
	if err != nil {
		return nil, searchPathError(searchRoot, err)
	}

	expr := pattern
	if literal {
		expr = regexp.QuoteMeta(expr)
	}
	if ignoreCase {
		expr = "(?i)" + expr
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, fmt.Errorf("invalid grep pattern %q: %w", pattern, err)
	}

	matches := grepMatches{
		limit:     limit,
		context:   contextLines,
		root:      searchRoot,
		directory: info.IsDir(),
	}

	grepFile := func(filePath string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := policy.CheckRead(filePath); err != nil {
			return nil
		}
		if openProbe != nil {
			openProbe(filePath)
		}
		f, err := os.Open(filePath)
		if err != nil {
			return nil
		}
		defer func() { _ = f.Close() }()
		st, err := f.Stat()
		if err != nil || !st.Mode().IsRegular() {
			return nil
		}
		var probe [sandboxGrepBinaryProbeBytes]byte
		n, probeErr := io.ReadFull(f, probe[:])
		if probeErr != nil && !errors.Is(probeErr, io.EOF) && !errors.Is(probeErr, io.ErrUnexpectedEOF) {
			return nil
		}
		if n == 0 {
			return nil
		}
		head := probe[:n]
		if bytes.IndexByte(head, 0) >= 0 {
			return nil
		}

		limited := io.LimitReader(io.MultiReader(bytes.NewReader(head), f), sandboxGrepMaxFileBytes)
		br := bufio.NewReaderSize(limited, 64*1024)
		var before []grepNumberedLine
		if contextLines > 0 {
			before = make([]grepNumberedLine, 0, contextLines)
		}
		lastPrintedLine := 0
		afterRemaining := 0
		lineNum := 0
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			rawLine, ok, readErr := readBoundedLine(br, sandboxGrepMaxLineBytes)
			if !ok {
				break
			}
			lineNum++
			line := strings.ToValidUTF8(rawLine, "")
			isMatch := re.MatchString(line)

			if isMatch {
				if matches.count < matches.limit {
					for _, prev := range before {
						if prev.num > lastPrintedLine {
							matches.addLine(filePath, prev.num, prev.text, false)
							lastPrintedLine = prev.num
						}
					}
					before = before[:0]
					matches.addLine(filePath, lineNum, line, true)
					lastPrintedLine = lineNum
					matches.count++
					matches.lastFile = filePath
					matches.trailingEnd = lineNum + matches.context
					afterRemaining = contextLines
				} else {
					inContext := filePath == matches.lastFile && lineNum <= matches.trailingEnd
					if inContext && lineNum > lastPrintedLine {
						matches.addLine(filePath, lineNum, line, false)
						lastPrintedLine = lineNum
						if afterRemaining > 0 {
							afterRemaining--
						}
					}
					matches.extraMatch = true
					if !inContext || lineNum == matches.trailingEnd {
						return errStopSandboxWalk
					}
				}
			} else if afterRemaining > 0 {
				if lineNum > lastPrintedLine {
					matches.addLine(filePath, lineNum, line, false)
					lastPrintedLine = lineNum
				}
				afterRemaining--
				if matches.extraMatch && afterRemaining == 0 {
					return errStopSandboxWalk
				}
			} else if contextLines > 0 {
				if len(before) == contextLines {
					copy(before, before[1:])
					before[len(before)-1] = grepNumberedLine{num: lineNum, text: line}
				} else {
					before = append(before, grepNumberedLine{num: lineNum, text: line})
				}
			}

			if errors.Is(readErr, io.EOF) {
				break
			}
		}
		return nil
	}

	if !info.IsDir() {
		if err := grepFile(searchRoot); err != nil && !errors.Is(err, errStopSandboxWalk) {
			return nil, err
		}
		return textResult(matches.result()), nil
	}

	negateGlob := false
	cleanGlob := ""
	if strings.TrimSpace(glob) != "" {
		cleanGlob = glob
		if strings.HasPrefix(cleanGlob, "!") {
			negateGlob = true
			cleanGlob = cleanGlob[1:]
		}
		cleanGlob = trimDotSlash(cleanGlob)
	}

	err = walkSandboxReadable(ctx, searchRoot, policy, openProbe, func(absPath string, entry fs.DirEntry, isDir bool) error {
		if isDir {
			if entry.Name() == "objects" && filepath.Base(filepath.Dir(absPath)) == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		if cleanGlob != "" {
			rel, relErr := filepath.Rel(searchRoot, absPath)
			if relErr != nil {
				return nil //nolint:nilerr // skip entries outside searchRoot instead of aborting grep walk
			}
			slashRel := filepath.ToSlash(rel)
			matched := globMatch(cleanGlob, entry.Name()) || globMatch(cleanGlob, slashRel)
			if negateGlob && matched {
				return nil
			}
			if !negateGlob && !matched {
				return nil
			}
		}
		return grepFile(absPath)
	})
	if err != nil && !errors.Is(err, errStopSandboxWalk) {
		return nil, err
	}
	return textResult(matches.result()), nil
}

const (
	sandboxGrepBinaryProbeBytes = 8192
	sandboxGrepMaxLineBytes     = 1 << 20  // 1 MiB cap per line
	sandboxGrepMaxFileBytes     = 32 << 20 // 32 MiB cap per file
)

type grepNumberedLine struct {
	num  int
	text string
}

// readBoundedLine reads one newline-delimited line from br, retaining at most
// maxBytes while still consuming the remainder of an overlong line up to '\n'
// so subsequent line numbers remain accurate.
func readBoundedLine(br *bufio.Reader, maxBytes int) (line string, ok bool, err error) {
	var buf []byte
	truncated := false
	for {
		frag, readErr := br.ReadSlice('\n')
		if len(frag) > 0 && !truncated {
			room := maxBytes - len(buf)
			if room > 0 {
				if len(frag) > room {
					buf = append(buf, frag[:room]...)
					truncated = true
				} else {
					buf = append(buf, frag...)
				}
			} else {
				truncated = true
			}
		}
		if errors.Is(readErr, bufio.ErrBufferFull) {
			continue
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return "", false, readErr
		}
		if len(buf) == 0 && errors.Is(readErr, io.EOF) {
			return "", false, io.EOF
		}
		buf = bytes.TrimSuffix(buf, []byte{'\n'})
		buf = bytes.TrimSuffix(buf, []byte{'\r'})
		return string(buf), true, readErr
	}
}
