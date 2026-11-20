package cli

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/tsukisic/gopi/codemode"
	"github.com/tsukisic/gopi/session"
)

func newSessionScriptStore(target toolSession) codemode.Store {
	history, ok := target.(interface {
		Head() string
		Entries() []session.Entry
	})
	if !ok {
		return codemode.NewMemoryStore()
	}
	branch := func() ([]session.Entry, error) {
		head := history.Head()
		return session.Branch(history.Entries(), head)
	}
	legacy := func(ctx context.Context) (map[string]json.RawMessage, error) {
		if target, ok := target.(interface{ Path() string }); ok {
			return loadLegacyScriptStore(ctx, target.Path())
		}
		return nil, nil
	}
	return codemode.NewTranscriptStore(branch, legacy)
}

func loadLegacyScriptStore(ctx context.Context, path string) (map[string]json.RawMessage, error) {
	if path == "" {
		return nil, nil
	}
	canonical, err := filepath.EvalSymlinks(path)
	if errors.Is(err, os.ErrNotExist) {
		// A newly selected JSONL session may not have written its first
		// entry yet. Resolve any symlinks in its existing parent directory.
		parent, parentErr := filepath.EvalSymlinks(filepath.Dir(path))
		if parentErr != nil {
			return nil, parentErr
		}
		canonical, err = filepath.Join(parent, filepath.Base(path)), nil
	}
	if err != nil {
		return nil, err
	}
	return codemode.NewFileStore(canonical + ".codemode.json").Load(ctx)
}
