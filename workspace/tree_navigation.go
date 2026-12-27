package workspace

import (
	"context"

	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/transcript"
)

// NavigateTree selects a branch of the current transcript.
func (w *Workspace) NavigateTree(ctx context.Context, id string, options transcript.TreeOptions) (draft string, err error) {
	err = w.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
		var err error
		draft, err = current.NavigateTree(ctx, id, options)
		if err != nil {
			return err
		}
		w.syncHistoryModel(current)
		return nil
	})
	return draft, err
}

// syncHistoryModel keeps the workspace configuration aligned with the model
// restored by a tree navigation or fork on the currently selected session.
func (w *Workspace) syncHistoryModel(current *durablesession.Session) {
	w.control.Lock()
	defer w.control.Unlock()
	if !w.closed && w.current == current {
		w.cfg.Model = current.Model()
	}
}
