package durablesession

import (
	"context"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/session"
)

// NavigateTree selects a branch and optionally summarizes the path being left.
func (s *Session) NavigateTree(ctx context.Context, id string, options session.TreeOptions) (draft string, err error) {
	err = s.editHistory(ctx, agent.EventBranchChanged, func(ctx context.Context, history *session.Session) error {
		var err error
		draft, err = history.NavigateTree(ctx, id, options)
		return err
	})
	return draft, err
}
