package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/internal/providercap"
	"github.com/tsukisic/gopi/session"
)

type sessionSetup func(context.Context, session.Config, backend, string) (rollback func() error, err error)

func (w *Workspace) replaceSession(ctx context.Context, path string, event agent.SessionTransition, model string, setup sessionSetup) error {
	path, err := canonicalPath(path)
	if err != nil {
		return err
	}
	w.control.Lock()
	w.mu.Lock()
	switch {
	case w.closed:
		err = ErrClosed
	case w.active != nil:
		err = session.ErrBusy
	case ctx.Err() != nil:
		err = ctx.Err()
	case setup == nil && path != "" && w.path == path:
		w.mu.Unlock()
		w.control.Unlock()
		return nil
	}
	if err != nil {
		w.mu.Unlock()
		w.control.Unlock()
		return err
	}
	current, detach, engine := w.current, w.detach, w.engine
	event.PreviousSessionFile, event.TargetSessionFile = w.path, path
	if event.Reason == "fork" && event.Position == "at" && event.EntryID == "" {
		event.EntryID = current.Head()
	}
	hooks, _ := providercap.Find[agent.SessionLifecycle](w.cfg.Provider)
	ctx, cancel := context.WithCancel(ctx)
	op := &operation{cancel: cancel, done: make(chan struct{}), sessionTransition: true}
	w.active = op
	w.mu.Unlock()
	w.control.Unlock()
	defer w.release(op)

	if hooks != nil {
		if err := hooks.BeforeSessionChange(ctx, event); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	w.control.Lock()
	cfg := w.cfg
	if model != "" {
		cfg.Model = model
	}
	var rollback func() error
	if setup != nil {
		rollback, err = setup(ctx, cfg, current, path)
	} else if path != "" {
		detected, detectErr := DetectEngine(path)
		switch {
		case detectErr == nil:
			engine = detected
		case errors.Is(detectErr, os.ErrNotExist):
			switch strings.ToLower(filepath.Ext(path)) {
			case ".sqlite":
				engine = "durable"
			case ".jsonl":
				engine = "session"
			}
			rollback, err = prepareTranscript(ctx, path, engine, cfg, nil)
		default:
			err = detectErr
		}
	}
	if err != nil {
		w.control.Unlock()
		return err
	}
	next, err := openBackend(ctx, path, engine, cfg)
	if err == nil && ctx.Err() != nil {
		err = errors.Join(ctx.Err(), next.Close())
	}
	if err != nil {
		if rollback != nil {
			err = errors.Join(err, rollback())
		}
		w.control.Unlock()
		return err
	}
	nextDetach := next.Subscribe(w.publish)
	w.mu.Lock()
	w.current, w.detach, w.path, w.engine = next, nextDetach, path, engine
	w.cfg.Model = cfg.Model
	w.mu.Unlock()
	detach()
	// The switch is committed. Report teardown errors with Workspace.Close.
	w.retireErr = errors.Join(w.retireErr, current.Close())
	w.control.Unlock()
	if hooks != nil {
		hooks.AfterSessionChange(event)
	}
	w.publish(agent.Event{Type: agent.EventBranchChanged, EntryID: next.Head()})
	return nil
}

// ForkSession creates and selects a new session. Position "before" excludes
// the selected entry, and "at" copies the selected history through the entry.
func (w *Workspace) ForkSession(ctx context.Context, path, entryID, position string) error {
	return w.replaceSession(ctx, path, agent.SessionTransition{Reason: "fork", EntryID: entryID, Position: position}, "",
		func(ctx context.Context, cfg session.Config, current backend, target string) (func() error, error) {
			entries := current.Entries()
			if position == "before" {
				index := slices.IndexFunc(entries, func(entry session.Entry) bool { return entry.ID == entryID })
				if index < 0 {
					return nil, fmt.Errorf("unknown session entry %q", entryID)
				}
				entryID = entries[index].ParentID
			}
			if position == "at" && entryID == "" {
				entryID = current.Head()
			}
			branch, err := session.Branch(entries, entryID)
			if err != nil {
				return nil, err
			}
			return prepareTranscript(ctx, target, w.engine, cfg, branch)
		})
}
