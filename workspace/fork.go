package workspace

import (
	"context"

	"github.com/tsukisic/gopi/session"
)

// CloneAt copies the ancestry of entryID into a new session file. An empty
// entryID selects the root. The original session stays selected until Switch.
func (w *Workspace) CloneAt(ctx context.Context, entryID, dest string) error {
	return w.perform(ctx, func(ctx context.Context, current backend) error {
		branch, err := session.Branch(current.Entries(), entryID)
		if err != nil {
			return err
		}
		return w.writeTranscript(ctx, dest, branch)
	})
}
