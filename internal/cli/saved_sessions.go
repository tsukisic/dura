package cli

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/workspace"
)

func (c *commandSet) SavedSessions(ctx context.Context, all bool) ([]sdk.SavedSession, error) {
	c.mu.RLock()
	cwd, home, dir := c.res.CWD, c.res.Home, c.dir
	c.mu.RUnlock()
	dirs := []string{dir}
	if all {
		root := filepath.Join(home, "sessions")
		projects, err := os.ReadDir(root)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		for _, project := range projects {
			if path := filepath.Join(root, project.Name()); project.IsDir() && path != dir {
				dirs = append(dirs, path)
			}
		}
	}
	var sessions []sdk.SavedSession
	for _, dir := range dirs {
		saved, err := c.sessionsIn(ctx, home, dir)
		if err != nil {
			return nil, err
		}
		for _, item := range saved {
			if all || item.CWD == cwd {
				sessions = append(sessions, item)
			}
		}
	}
	current := c.session.Path()
	if current != "" && !slices.ContainsFunc(sessions, func(item sdk.SavedSession) bool { return item.Path == current }) {
		if info, err := os.Stat(current); err == nil {
			item, err := describeSavedSession(ctx, sessionFile{current, info.ModTime()})
			if err == nil {
				item.CWD = cwd
				sessions = append(sessions, item)
			}
		}
	}
	slices.SortFunc(sessions, func(a, b sdk.SavedSession) int {
		if order := b.Modified.Compare(a.Modified); order != 0 {
			return order
		}
		return cmp.Compare(b.Path, a.Path)
	})
	return sessions, nil
}

func (c *commandSet) sessionsIn(ctx context.Context, home, dir string) ([]sdk.SavedSession, error) {
	files, err := listSessions(dir)
	if err != nil {
		return nil, err
	}
	legacyCWD := c.legacySessionCWD(home, dir)
	sessions := make([]sdk.SavedSession, 0, len(files))
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		item, err := describeSavedSession(ctx, file)
		if err != nil {
			continue
		}
		sessions = append(sessions, item)
		if item.CWD != "" && sessionDirectory(home, item.CWD) == dir {
			legacyCWD = item.CWD
		}
	}
	for i := range sessions {
		if sessions[i].CWD == "" {
			sessions[i].CWD = legacyCWD
		}
	}
	return sessions, nil
}

func describeSavedSession(ctx context.Context, file sessionFile) (sdk.SavedSession, error) {
	metadata, engine, err := workspace.ReadTranscriptMetadata(ctx, file.path)
	if err != nil {
		return sdk.SavedSession{}, err
	}
	cwd := metadata.CWD
	if filepath.IsAbs(cwd) {
		if canonical, err := filepath.EvalSymlinks(cwd); err == nil {
			cwd = canonical
		}
	}
	name, _ := os.ReadFile(file.path + ".name")
	return sdk.SavedSession{
		Path: file.path, Engine: engine, Modified: file.modified, Name: strings.TrimSpace(string(name)),
		ID: metadata.ID, CWD: cwd,
	}, nil
}

func (c *commandSet) legacySessionCWD(home, dir string) string {
	if dir == c.sessionDir || dir == sessionDirectory(home, c.launchCWD) {
		if canonical, err := filepath.EvalSymlinks(c.launchCWD); err == nil {
			return canonical
		}
		return c.launchCWD
	}
	return ""
}

func (c *commandSet) OpenSession(ctx context.Context, path string) error {
	if path == "" {
		return errors.New("session path is required")
	}
	c.mu.RLock()
	cwd, home := c.res.CWD, c.res.Home
	c.mu.RUnlock()
	path = projectPath(cwd, path)
	if path == c.session.Path() {
		if c.session.HasPending() {
			if c.resumeSession != nil {
				return c.resumeSession(ctx)
			}
			return c.session.Resume(ctx)
		}
		return nil
	}
	metadata, _, err := workspace.ReadTranscriptMetadata(ctx, path)
	if err != nil {
		return err
	}
	target := metadata.CWD
	if target == "" {
		dir := filepath.Dir(path)
		target = c.legacySessionCWD(home, dir)
		if target == "" && filepath.Dir(dir) == filepath.Join(home, "sessions") {
			items, err := c.sessionsIn(ctx, home, dir)
			if err != nil {
				return err
			}
			for _, item := range items {
				if item.Path == path {
					target = item.CWD
					break
				}
			}
			if target == "" {
				return fmt.Errorf("saved session has no workspace: %s", path)
			}
		}
		if target == "" {
			target = cwd // Explicit paths outside managed storage may predate workspace metadata.
		}
	}
	target, err = savedWorkspace(target)
	if err != nil {
		return err
	}
	if c.openProjectSession == nil {
		if target == cwd {
			return c.session.Switch(ctx, path)
		}
		return errors.New("project session switching is unavailable")
	}
	return c.openProjectSession(ctx, path, target)
}

func (c *commandSet) importSession(ctx context.Context, source string) (string, error) {
	if source == "" {
		return "", errors.New("usage: /import PATH")
	}
	c.mu.RLock()
	cwd, home, sessionDir := c.res.CWD, c.res.Home, c.sessionDir
	c.mu.RUnlock()
	source = projectPath(cwd, source)
	metadata, _, err := workspace.ReadTranscriptMetadata(ctx, source)
	if err != nil {
		return "", err
	}
	if metadata.CWD != "" && !filepath.IsAbs(metadata.CWD) {
		return "", fmt.Errorf("source session workspace is not absolute: %q", metadata.CWD)
	}
	dir := sessionDir
	if dir == "" {
		project := cwd
		if metadata.CWD != "" {
			project = metadata.CWD
		}
		if canonical, err := filepath.EvalSymlinks(project); err == nil {
			project = canonical
		}
		dir = sessionDirectory(home, project)
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	name := metadata.ID
	if len(name) > 160 || !validSessionID.MatchString(name) {
		name = rand.Text()
	}
	ext := c.suffix()
	path := filepath.Join(dir, name+ext)
	for {
		err := c.session.Import(ctx, source, path)
		if errors.Is(err, os.ErrExist) {
			path = filepath.Join(dir, name+"-"+rand.Text()+ext)
			continue
		}
		if err != nil {
			return "", err
		}
		break
	}
	if err := c.OpenSession(ctx, path); err != nil {
		return path, fmt.Errorf("imported to %s; could not open session: %w", path, err)
	}
	return path, nil
}

func projectPath(cwd, path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(cwd, path)
}

func savedWorkspace(cwd string) (string, error) {
	if !filepath.IsAbs(cwd) {
		return "", fmt.Errorf("saved session workspace is not absolute: %q", cwd)
	}
	path, err := filepath.EvalSymlinks(cwd)
	if err != nil {
		return "", fmt.Errorf("open session workspace: %w", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "", fmt.Errorf("saved session workspace is not a directory: %s", path)
	}
	return path, nil
}
