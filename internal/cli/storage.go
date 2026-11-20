package cli

import (
	"bufio"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

type sessionFile struct {
	path     string
	modified time.Time
}

func sessionDirectory(home, cwd string) string {
	digest := sha256.Sum256([]byte(cwd))
	return filepath.Join(home, "sessions", fmt.Sprintf("%s-%x", filepath.Base(cwd), digest[:5]))
}

func listSessions(dir string) ([]sessionFile, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var files []sessionFile
	for _, entry := range entries {
		suffix := filepath.Ext(entry.Name())
		if !entry.Type().IsRegular() || (suffix != ".jsonl" && suffix != ".sqlite") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		files = append(files, sessionFile{filepath.Join(dir, entry.Name()), info.ModTime()})
	}
	slices.SortFunc(files, func(a, b sessionFile) int {
		if order := b.modified.Compare(a.modified); order != 0 {
			return order
		}
		return cmp.Compare(b.path, a.path)
	})
	return files, nil
}

func (o options) sessionPath(home, cwd string, in *os.File, menu io.Writer) (string, error) {
	dir := o.sessionDir
	if dir == "" {
		dir = sessionDirectory(home, cwd)
	}
	suffix := ".jsonl"
	if o.engine == "durable" {
		suffix = ".sqlite"
	}
	if o.sessionID != "" {
		return filepath.Join(dir, o.sessionID+suffix), nil
	}
	if !o.latest && !o.resume {
		return filepath.Join(dir, time.Now().Format("20060102-150405")+"-"+rand.Text()+suffix), nil
	}
	files, err := listSessions(dir)
	if err != nil {
		return "", err
	}
	if o.engineExplicit {
		filtered := files[:0]
		for _, f := range files {
			engine, err := workspace.DetectEngine(f.path)
			if err != nil {
				return "", err
			}
			if engine == o.engine {
				filtered = append(filtered, f)
			}
		}
		files = filtered
	}
	if len(files) == 0 {
		if o.engineExplicit {
			return "", fmt.Errorf("no matching sessions for the %s engine in %s", o.engine, dir)
		}
		return "", fmt.Errorf("no matching sessions in %s", dir)
	}
	if o.latest {
		return files[0].path, nil
	}
	if !isTerminal(in) {
		return "", errors.New("--resume requires a terminal, use --continue or --session PATH for redirected input")
	}
	for i, f := range files {
		label := filepath.Base(f.path)
		if data, err := os.ReadFile(f.path + ".name"); err == nil {
			label = fmt.Sprintf("%q  %s", strings.TrimSpace(string(data)), label)
		}
		fmt.Fprintf(menu, "%3d  %s  %s\n", i+1, f.modified.Format("2006-01-02 15:04"), label)
	}
	fmt.Fprint(menu, "Resume session number: ")
	line, err := bufio.NewReader(in).ReadString('\n')
	if err != nil {
		return "", err
	}
	index, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil || index < 1 || index > len(files) {
		return "", errors.New("invalid session number")
	}
	return files[index-1].path, nil
}

type sessionMatch struct {
	path, cwd    string
	crossProject bool
}

func (o options) findSession(home, cwd, selector string) (sessionMatch, error) {
	path, err := filepath.Abs(selector)
	if err != nil {
		return sessionMatch{}, err
	}
	if info, err := os.Stat(path); err == nil {
		if !info.Mode().IsRegular() {
			return sessionMatch{}, fmt.Errorf("%s is not a session file", path)
		}
		return sessionMatch{path: path}, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return sessionMatch{}, err
	}
	switch {
	case strings.ContainsAny(selector, "/\\"),
		strings.EqualFold(filepath.Ext(selector), ".jsonl"),
		strings.EqualFold(filepath.Ext(selector), ".sqlite"):
		// An explicit path is also a valid destination for --session.
		return sessionMatch{path: path}, nil
	}
	dir := o.sessionDir
	if dir == "" {
		dir = sessionDirectory(home, cwd)
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		return sessionMatch{}, err
	}
	local, remote, err := o.sessionMatches(dir, cwd, selector, false)
	if err != nil {
		return sessionMatch{}, err
	}
	if len(local) > 0 {
		return uniqueSession(local, selector)
	}
	root := filepath.Join(home, "sessions")
	projects, err := os.ReadDir(root)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return sessionMatch{}, err
	}
	for _, project := range projects {
		projectDir := filepath.Join(root, project.Name())
		if !project.IsDir() || projectDir == dir {
			continue
		}
		localMatches, matches, err := o.sessionMatches(projectDir, cwd, selector, true)
		if err != nil {
			return sessionMatch{}, err
		}
		local = append(local, localMatches...)
		remote = append(remote, matches...)
	}
	if len(local) > 0 {
		return uniqueSession(local, selector)
	}
	if len(remote) == 0 && o.engineExplicit && o.sourceFork == "" {
		return sessionMatch{}, fmt.Errorf("no session found matching %q for the %s engine", selector, o.engine)
	}
	return uniqueSession(remote, selector)
}

func forkSavedSession(ctx context.Context, source, dest, engine string, cfg session.Config) error {
	return workspace.CloneTranscript(ctx, source, dest, engine, cfg)
}

type indexedSession struct {
	sessionMatch
	id string
}

func (o options) sessionMatches(dir, cwd, selector string, crossProject bool) (local, remote []indexedSession, err error) {
	files, err := listSessions(dir)
	if err != nil {
		return nil, nil, err
	}
	for _, file := range files {
		suffix := filepath.Ext(file.path)
		id := strings.TrimSuffix(filepath.Base(file.path), suffix)
		match := sessionMatch{path: file.path, crossProject: crossProject}
		if suffix == ".jsonl" {
			headerID, headerCWD := readSessionHeader(file.path)
			if headerID != "" {
				id = headerID
			}
			if headerCWD != "" {
				match.cwd = headerCWD
				match.crossProject = filepath.Clean(headerCWD) != cwd
			}
		}
		if !strings.HasPrefix(id, selector) {
			continue
		}
		if o.engineExplicit && o.sourceFork == "" {
			engine, err := workspace.DetectEngine(file.path)
			if err != nil {
				return nil, nil, err
			}
			if engine != o.engine {
				continue
			}
		}
		if match.crossProject {
			remote = append(remote, indexedSession{match, id})
		} else {
			local = append(local, indexedSession{match, id})
		}
	}
	return local, remote, nil
}

func uniqueSession(matches []indexedSession, selector string) (sessionMatch, error) {
	var exact []indexedSession
	for _, match := range matches {
		if match.id == selector {
			exact = append(exact, match)
		}
	}
	if len(exact) != 0 {
		matches = exact
	}
	switch len(matches) {
	case 0:
		return sessionMatch{}, fmt.Errorf("no session found matching %q", selector)
	case 1:
		return matches[0].sessionMatch, nil
	default:
		return sessionMatch{}, fmt.Errorf("ambiguous session ID %q (%d matches); specify a full path", selector, len(matches))
	}
}

func readSessionHeader(path string) (id, cwd string) {
	file, err := os.Open(path)
	if err != nil {
		return "", ""
	}
	defer file.Close()
	// Session metadata is on the first line. Limit discovery work for native
	// transcripts whose first record may contain a large message.
	line, err := bufio.NewReaderSize(file, 16<<10).ReadSlice('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", ""
	}
	var header struct{ Type, ID, CWD string }
	if json.Unmarshal([]byte(strings.TrimPrefix(string(line), "\ufeff")), &header) != nil || header.Type != "session" {
		return "", ""
	}
	return header.ID, header.CWD
}

func confirmSessionFork(in *os.File, menu io.Writer, source sessionMatch) (bool, error) {
	if !isTerminal(in) {
		return false, errors.New("session belongs to another project; use --fork ID in non-interactive mode")
	}
	location := source.cwd
	if location == "" {
		location = filepath.Dir(source.path)
	}
	if _, err := fmt.Fprintf(menu, "Session found in another project: %s\nFork into this directory? [y/N] ", location); err != nil {
		return false, err
	}
	answer, err := bufio.NewReader(in).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	switch strings.ToLower(strings.TrimSpace(answer)) {
	case "y", "yes":
		return true, nil
	default:
		return false, nil
	}
}

// detectEngine also chooses the default engine for a new explicit CLI path.
func detectEngine(path string) (string, error) {
	engine, err := workspace.DetectEngine(path)
	if errors.Is(err, os.ErrNotExist) {
		if strings.EqualFold(filepath.Ext(path), ".sqlite") {
			return "durable", nil
		}
		return "session", nil
	}
	return engine, err
}
