package memory

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrUnsupportedSessionSchema reports a native Dura session database whose
// schema version cannot be read by the registered source. Sources wrap adapter
// errors with this sentinel so the pure memory package never imports the
// durablesession/durable packages.
var ErrUnsupportedSessionSchema = errors.New("unsupported session schema")

// DuraTurn is one projected turn from a native Dura session.
type DuraTurn struct {
	EntryID string
	Turn    SessionTurn
}

// DuraTranscriptMeta is the lightweight session metadata read without loading
// transcript entries.
type DuraTranscriptMeta struct {
	Uninitialized  bool
	SessionID      string
	MetadataID     string
	SchemaVersion  int
	WatermarkSeq   int64
	HeadEntryID    string
	ActiveBranchID string
}

// DuraTranscriptSnapshot is a read-only view of one native Dura session.
// LastTurnTime, FirstUserText, and SelectNewTurns are projected by the source;
// memory still owns delegated-session detection, rune limits, and dedupe caps.
type DuraTranscriptSnapshot struct {
	Uninitialized  bool
	SessionID      string
	MetadataID     string
	CWD            string
	SchemaVersion  int
	WatermarkSeq   int64
	HeadEntryID    string
	ActiveBranchID string
	LastTurnTime   time.Time
	FirstUserText  string
	SelectNewTurns func(prevLastEntryID string, hasPrev bool) []DuraTurn
}

// DuraSessionSource is the dependency-inversion seam for native Dura SQLite
// sessions. Implementations live outside this package (for example in
// internal/memoryhost), so memory can be built and run without Dura core.
type DuraSessionSource interface {
	ReadMeta(ctx context.Context, path string) (DuraTranscriptMeta, error)
	ReadSnapshot(ctx context.Context, path string) (DuraTranscriptSnapshot, error)
	ReadRoutedUserEntryIDs(ctx context.Context, path string) ([]string, error)
}

var (
	duraSessionSourceMu sync.RWMutex
	duraSessionSource   DuraSessionSource
)

// RegisterDuraSessionSource installs the process-wide native Dura session
// source. Passing nil disables Dura session scanning cleanly.
func RegisterDuraSessionSource(src DuraSessionSource) {
	duraSessionSourceMu.Lock()
	duraSessionSource = src
	duraSessionSourceMu.Unlock()
}

func defaultDuraSessionSource() DuraSessionSource {
	duraSessionSourceMu.RLock()
	src := duraSessionSource
	duraSessionSourceMu.RUnlock()
	return src
}
