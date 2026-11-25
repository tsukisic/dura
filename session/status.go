package session

import (
	"context"

	"github.com/tsukisic/gopi/sdk"
)

var _ sdk.SessionStatusProvider = (*Session)(nil)
var _ sdk.SelectionResumer = (*Session)(nil)

const selectionID uint64 = 1

func (s *Session) SessionStatus(ctx context.Context) (sdk.SessionStatus, error) {
	if err := ctx.Err(); err != nil {
		return sdk.SessionStatus{}, err
	}
	return sdk.SessionStatus{SelectionID: selectionID, Engine: "session", HasPending: s.HasPending()}, nil
}

func (s *Session) ResumeSelection(ctx context.Context, selected uint64) error {
	if selected != selectionID {
		return sdk.ErrSelectionChanged
	}
	return s.Resume(ctx)
}
