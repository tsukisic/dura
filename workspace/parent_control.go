package workspace

import (
	"context"
	"errors"
	"io"
	"os"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/session"
)

// NewSession creates a fresh transcript and records its optional parent path
// alongside the transcript. The parent is a reference supplied by the caller.
func (w *Workspace) NewSession(ctx context.Context, path, parent string) error {
	return w.NewSessionWithModel(ctx, path, parent, "")
}

// NewSessionWithModel selects model for the new session. An empty model uses
// the current workspace model.
func (w *Workspace) NewSessionWithModel(ctx context.Context, path, parent, model string) error {
	setup := func(ctx context.Context, cfg session.Config, _ backend, path string) (func() error, error) {
		if parent == "" {
			if path == "" {
				return nil, nil
			}
			return prepareTranscript(ctx, path, w.engine, cfg, nil)
		}
		if path == "" {
			return nil, errors.New("a new session file path is required")
		}
		metadata := path + ".parent"
		file, err := os.OpenFile(metadata, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return nil, err
		}
		_, err = io.WriteString(file, parent)
		if err == nil {
			err = file.Sync()
		}
		if err = errors.Join(err, file.Close()); err != nil {
			return nil, errors.Join(err, os.Remove(metadata))
		}
		rollback, err := prepareTranscript(ctx, path, w.engine, cfg, nil)
		if err != nil {
			return nil, errors.Join(err, os.Remove(metadata))
		}
		return func() error {
			return errors.Join(rollback(), os.Remove(metadata))
		}, nil
	}
	return w.replaceSession(ctx, path, sessionChange{
		event: agent.SessionTransition{Reason: "new"},
		model: model,
		setup: setup,
	})
}

// ReadParentSession returns the persisted parent path for a native transcript.
func ReadParentSession(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	data, err := os.ReadFile(path + ".parent")
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	return string(data), err
}

func (w *Workspace) ParentSession() (string, error) { return ReadParentSession(w.Path()) }
