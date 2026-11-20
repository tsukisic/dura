package workspace

import (
	"context"
	"crypto/rand"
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

// SwitchExecution opens the target using the destination project's execution
// configuration. Its channel closes after the old session and hooks settle.
type SwitchExecution func(model string, provider agent.Provider, system string, tools []agent.Tool) (<-chan struct{}, error)

// SwitchConfigured prepares project resources during a reserved session
// transition. Configure calls apply after preparation and returns its error.
func (w *Workspace) SwitchConfigured(ctx context.Context, path, cwd string, configure func(context.Context, SwitchExecution) error) error {
	return w.replaceSession(ctx, path, sessionChange{
		event:     agent.SessionTransition{Reason: "resume"},
		cwd:       cwd,
		configure: configure,
	})
}

type sessionChange struct {
	event     agent.SessionTransition
	model     string
	setup     sessionSetup
	cwd       string
	configure func(context.Context, SwitchExecution) error
}

func (w *Workspace) replaceSession(ctx context.Context, path string, change sessionChange) error {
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
	case change.setup == nil && path != "" && w.path == path:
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
	event := change.event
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

	var next backend
	replace := func(model string, provider agent.Provider, system string, tools []agent.Tool) (<-chan struct{}, error) {
		w.control.Lock()
		defer w.control.Unlock()
		if w.closed {
			return nil, ErrClosed
		}
		if next != nil {
			return nil, errors.New("session transition already applied")
		}
		cfg := w.cfg
		if model != "" {
			cfg.Model = model
		}
		if provider != nil {
			cfg.CWD, cfg.Provider, cfg.System, cfg.Tools = change.cwd, provider, system, slices.Clone(tools)
		}
		var rollback func() error
		var err error
		if change.setup != nil {
			rollback, err = change.setup(ctx, cfg, current, path)
		} else if path != "" {
			detected, detectErr := DetectEngine(path)
			switch {
			case detectErr == nil:
				engine = detected
			case errors.Is(detectErr, os.ErrNotExist) && change.configure == nil:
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
			return nil, err
		}
		selected, err := openBackend(ctx, path, engine, cfg)
		if err == nil && ctx.Err() != nil {
			err = errors.Join(ctx.Err(), selected.Close())
		}
		if err != nil {
			if rollback != nil {
				err = errors.Join(err, rollback())
			}
			return nil, err
		}
		next = selected
		nextDetach := next.Subscribe(w.publish)
		w.mu.Lock()
		w.current, w.detach, w.path, w.engine = next, nextDetach, path, engine
		w.cfg.Model = cfg.Model
		w.cfg.CWD, w.cfg.Provider, w.cfg.System, w.cfg.Tools = cfg.CWD, cfg.Provider, cfg.System, cfg.Tools
		w.mu.Unlock()
		detach()
		return op.done, nil
	}
	if change.configure == nil {
		_, err = replace(change.model, nil, "", nil)
	} else {
		err = change.configure(ctx, replace)
	}
	if next == nil {
		if err != nil {
			return err
		}
		return errors.New("session transition was not applied")
	}
	// The switch is committed. Report teardown errors with Workspace.Close.
	w.retireErr = errors.Join(w.retireErr, current.Close())
	if hooks != nil {
		hooks.AfterSessionChange(event)
	}
	w.publish(agent.Event{Type: agent.EventBranchChanged, EntryID: next.Head()})
	return err
}

// ForkSession creates and selects a new session. Position "before" excludes
// the selected entry, and "at" copies the selected history through the entry.
func (w *Workspace) ForkSession(ctx context.Context, path, entryID, position string) error {
	return w.replaceSession(ctx, path, sessionChange{
		event: agent.SessionTransition{Reason: "fork", EntryID: entryID, Position: position},
		setup: func(ctx context.Context, cfg session.Config, current backend, target string) (func() error, error) {
			entries := current.Entries()
			var selected session.Entry
			if position == "before" {
				index := slices.IndexFunc(entries, func(entry session.Entry) bool { return entry.ID == entryID })
				if index < 0 {
					return nil, fmt.Errorf("unknown session entry %q", entryID)
				}
				selected = entries[index]
				entryID = selected.ParentID
			}
			if position == "at" && entryID == "" {
				entryID = current.Head()
			}
			branch, err := session.Branch(entries, entryID)
			if err != nil {
				return nil, err
			}
			if selected.Model != "" && selected.Model != session.BranchModel(branch, entryID) {
				branch = append(branch, session.Entry{
					ID: rand.Text(), ParentID: entryID, Type: session.EntryBranch,
					Time: selected.Time, Model: selected.Model,
				})
			}
			return prepareTranscript(ctx, target, w.engine, cfg, branch)
		},
	})
}
