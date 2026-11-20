package cli

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/workspace"
)

func (c *commandSet) SavedSessions() ([]sdk.SavedSession, error) {
	files, err := listSessions(c.dir)
	if err != nil {
		return nil, err
	}
	sessions := make([]sdk.SavedSession, 0, len(files))
	for _, file := range files {
		path, err := filepath.Abs(file.path)
		if err != nil {
			return nil, err
		}
		engine, err := workspace.DetectEngine(path)
		if err != nil {
			continue
		}
		name, _ := os.ReadFile(path + ".name")
		sessions = append(sessions, sdk.SavedSession{
			Path: path, Engine: engine, Modified: file.modified, Name: strings.TrimSpace(string(name)),
		})
	}
	return sessions, nil
}
