package sdk

import (
	"context"
	"time"
)

// SavedSession describes a transcript available to the interactive resume picker.
type SavedSession struct {
	ID       string
	CWD      string
	Path     string
	Name     string
	Engine   string
	Modified time.Time
}

// SavedSessionHost discovers and opens saved conversations.
type SavedSessionHost interface {
	SavedSessions(ctx context.Context, all bool) ([]SavedSession, error)
	OpenSession(ctx context.Context, path string) error
}
