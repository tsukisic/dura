package cli

import (
	"bufio"
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/workspace"
)

type sessionFile struct {
	path     string
	modified time.Time
}

func sessionDirectory(home, cwd string) string {
	return daemon.SessionDirectory(home, cwd)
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
		if !entry.Type().IsRegular() || suffix != ".sqlite" {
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
	const suffix = ".sqlite"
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
	if len(files) == 0 {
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
		_, _ = fmt.Fprintf(menu, "%3d  %s  %s\n", i+1, f.modified.Format("2006-01-02 15:04"), label)
	}
	_, _ = fmt.Fprint(menu, "Resume session number: ")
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

func rejectJSONLSessionInput(selector string) error {
	if strings.EqualFold(filepath.Ext(strings.TrimSpace(selector)), ".jsonl") {
		return fmt.Errorf("JSONL session files are no longer supported as input (%q); only durable SQLite sessions are accepted", selector)
	}
	return nil
}

func (o options) findSession(ctx context.Context, home, cwd, selector string) (sessionMatch, error) {
	if err := rejectJSONLSessionInput(selector); err != nil {
		return sessionMatch{}, err
	}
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
	local, remote, err := o.sessionMatches(ctx, dir, cwd, selector, false)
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
		localMatches, matches, err := o.sessionMatches(ctx, projectDir, cwd, selector, true)
		if err != nil {
			return sessionMatch{}, err
		}
		local = append(local, localMatches...)
		remote = append(remote, matches...)
	}
	if len(local) > 0 {
		return uniqueSession(local, selector)
	}
	return uniqueSession(remote, selector)
}

func forkSavedSession(ctx context.Context, source, dest string, cfg sdk.Config) error {
	return workspace.CloneTranscript(ctx, source, dest, "durable", cfg)
}

type indexedSession struct {
	sessionMatch
	id string
}

func (o options) sessionMatches(ctx context.Context, dir, cwd, selector string, crossProject bool) (local, remote []indexedSession, err error) {
	files, err := listSessions(dir)
	if err != nil {
		return nil, nil, err
	}
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		suffix := filepath.Ext(file.path)
		id := strings.TrimSuffix(filepath.Base(file.path), suffix)
		match := sessionMatch{path: file.path, crossProject: crossProject}
		if metadata, _, err := workspace.ReadTranscriptMetadata(ctx, file.path); err == nil {
			id = metadata.ID
			if metadata.CWD != "" {
				match.cwd = metadata.CWD
				match.crossProject = daemon.NormalizeSessionCWD(metadata.CWD) != daemon.NormalizeSessionCWD(cwd)
			}
		}
		if !strings.HasPrefix(id, selector) {
			continue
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
