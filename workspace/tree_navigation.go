package workspace

import (
	"context"

	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/transcript"
)

// NavigateTree selects a branch of the current transcript.
func (w *Workspace) NavigateTree(ctx context.Context, id string, options transcript.TreeOptions) (draft string, err error) {
	err = w.perform(ctx, func(ctx context.Context, current *durablesession.Session) error {
		var err error
		draft, err = current.NavigateTree(ctx, id, options)
		return err
	})
	return draft, err
}
