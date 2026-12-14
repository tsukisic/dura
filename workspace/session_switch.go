package workspace

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"slices"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

type sessionSetup func(context.Context, sdk.Config, *durablesession.Session, string) (rollback func() error, err error)

// SwitchExecution opens the target using the destination project's execution
// configuration. Its channel closes after the old session settles.
type SwitchExecution func(model string, provider agent.Provider, system string, tools []agent.Tool) (<-chan struct{}, error)

// SwitchConfigured prepares project resources during a reserved session
// transition. Configure calls apply after preparation and returns its error.
func (w *Workspace) SwitchConfigured(ctx context.Context, path, cwd string, configure func(context.Context, SwitchExecution) error) error {
	return w.replaceSession(ctx, path, sessionChange{
		cwd:       cwd,
		configure: configure,
	})
}

type sessionChange struct {
	model     string
	setup     sessionSetup
	cwd       string
	configure func(context.Context, SwitchExecution) error
}

func (w *Workspace) replaceSession(ctx context.Context, path string, change sessionChange) error {
	if err := rejectJSONLSessionPath(path); err != nil {
		return err
	}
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
		err = sdk.ErrBusy
	case ctx.Err() != nil:
		err = ctx.Err()
	}
	if err != nil {
		w.mu.Unlock()
		w.control.Unlock()
		return err
	}
	current, detach, previousEngine, previousPath := w.current, w.detach, w.engine, w.path
	engine := previousEngine
	ctx, cancel := context.WithCancel(ctx)
	op := &operation{cancel: cancel, done: make(chan struct{}), sessionTransition: true}
	w.active = op
	w.mu.Unlock()
	w.control.Unlock()
	defer w.release(op)

	if err := ctx.Err(); err != nil {
		return err
	}

	var next *durablesession.Session
	var retired bool
	var retireErr error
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
		if provider != nil {
			cfg.Model = model
			cfg.CWD, cfg.Provider, cfg.System, cfg.Tools = change.cwd, provider, system, slices.Clone(tools)
		} else if model != "" {
			cfg.Model = model
		}
		var rollback func() error
		var err error
		if change.setup != nil {
			rollback, err = change.setup(ctx, cfg, current, path)
		} else if path != "" {
			detected, detectErr := DetectEngine(path)
			switch {
			case detectErr == nil && detected == "durable":
				engine = "durable"
			case detectErr == nil:
				err = fmt.Errorf("%s is not a durable SQLite session", path)
			case errors.Is(detectErr, os.ErrNotExist) && change.configure == nil:
				engine = "durable"
				rollback, err = prepareTranscript(ctx, path, engine, cfg, nil)
			default:
				err = detectErr
			}
		}
		if err != nil {
			return nil, err
		}
		reopen := change.setup == nil && previousEngine == "durable" && engine == "durable" && sameSessionFile(previousPath, path)
		if reopen {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			w.mu.Lock()
			w.reopening = true
			w.mu.Unlock()
			detach()
			// Closing drains background callbacks that may call back into
			// Workspace. The reserved transition keeps other operations out.
			w.control.Unlock()
			retireErr = current.Close()
			w.control.Lock()
			retired = true
			if w.closed {
				return nil, ErrClosed
			}
			if provider == nil {
				cfg.System = w.cfg.System
			}
		}
		selected, err := openBackend(ctx, path, engine, cfg, w.sessionOpts)
		if err == nil && ctx.Err() != nil {
			err = errors.Join(ctx.Err(), selected.Close())
		}
		var reopenErr error
		if err != nil {
			if rollback != nil {
				err = errors.Join(err, rollback())
			}
			if !reopen {
				return nil, err
			}
			// The old owner had to close before opening the same SQLite
			// file. Restore the previous configuration if reopening fails.
			reopenErr = err
			cfg, path = w.cfg, previousPath
			selected, err = openBackend(context.WithoutCancel(ctx), path, engine, cfg, w.sessionOpts)
			if err != nil {
				w.mu.Lock()
				w.closed, w.reopening = true, false
				w.mu.Unlock()
				return nil, errors.Join(reopenErr, fmt.Errorf("restore previous session: %w", err))
			}
		}
		next = selected
		nextDetach := next.Subscribe(w.publish)
		w.mu.Lock()
		w.current, w.detach, w.path, w.engine = next, nextDetach, path, engine
		w.selectionID++
		w.reopening = false
		w.cfg.Model = cfg.Model
		w.cfg.CWD, w.cfg.Provider, w.cfg.System, w.cfg.Tools = cfg.CWD, cfg.Provider, cfg.System, cfg.Tools
		w.mu.Unlock()
		if !retired {
			detach()
		}
		return op.done, reopenErr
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
	if !retired {
		retireErr = current.Close()
	}
	w.retireErr = errors.Join(w.retireErr, retireErr)
	w.publish(agent.Event{Type: agent.EventBranchChanged, EntryID: next.Head()})
	return err
}

func sameSessionFile(previous, target string) bool {
	if previous == "" || target == "" {
		return false
	}
	if previous == target {
		return true
	}
	left, leftErr := os.Stat(previous)
	right, rightErr := os.Stat(target)
	return leftErr == nil && rightErr == nil && os.SameFile(left, right)
}

// ForkSession creates and selects a new session. Position "before" excludes
// the selected entry, and "at" copies the selected history through the entry.
func (w *Workspace) ForkSession(ctx context.Context, path, entryID, position string) error {
	return w.replaceSession(ctx, path, sessionChange{
		setup: func(ctx context.Context, cfg sdk.Config, current *durablesession.Session, target string) (func() error, error) {
			entries := current.Entries()
			var selected transcript.Entry
			if position == "before" {
				index := slices.IndexFunc(entries, func(entry transcript.Entry) bool { return entry.ID == entryID })
				if index < 0 {
					return nil, fmt.Errorf("unknown session entry %q", entryID)
				}
				selected = entries[index]
				entryID = selected.ParentID
			}
			if position == "at" && entryID == "" {
				entryID = current.Head()
			}
			branch, err := transcript.Branch(entries, entryID)
			if err != nil {
				return nil, err
			}
			if selected.Model != "" && selected.Model != transcript.BranchModel(branch, entryID) {
				branch = append(branch, transcript.Entry{
					ID: rand.Text(), ParentID: entryID, Type: transcript.EntryBranch,
					Time: selected.Time, Model: selected.Model,
				})
			}
			return prepareTranscript(ctx, target, w.engine, cfg, branch)
		},
	})
}
