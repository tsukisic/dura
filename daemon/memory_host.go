package daemon

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/tsukisic/dura/agent"
)

// MemoryHost integrates an optional memory service with the daemon lifecycle.
type MemoryHost interface {
	WriterLockHeld() bool
	SetEventSink(func(MemoryEvent))
	RegisterHTTPHandlers(*http.ServeMux)
	RunBackgroundLoop(context.Context)
	StatusSnapshot(context.Context) (json.RawMessage, error)
	ReadOnlyTools(defaultCWD string) []agent.Tool
	Close() error
}

// MemoryEvent is an operational event recorded in daemon.db.
type MemoryEvent struct {
	Component string
	Kind      string
	Message   string
	Err       string
}
