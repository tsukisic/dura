package durable

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// OwnerHandle represents a process-exclusive advisory lock on a durable SQLite
// database (.dura-owner.lock). It can be inspected read-only via InspectRaw
// before opening, and consumed at most once by OpenWithOwner.
type OwnerHandle struct {
	mu       sync.Mutex
	path     string
	absolute string
	lockFile *os.File
	consumed bool
	closed   bool
}

// RawToolRecord is a read-only projection of a row in the durable tools table.
type RawToolRecord struct {
	TaskID         TaskID
	Key            string
	ConversationID string
	IntentID       string
	Name           string
	Arguments      json.RawMessage
	ReplayPolicy   ReplayPolicy
	Status         ToolStatus
	Result         json.RawMessage
	Error          string
	SnapshotRef    string
	CanonicalPath  string
	PartialOutput  string
}

// RawInspection captures a read-only view of a durable database without
// mutating SQLite or running resetRunningScope.
type RawInspection struct {
	Exists        bool
	Uninitialized bool
	SchemaVersion int
	Tasks         []Task
	LiveTasks     []Task
	Tools         []RawToolRecord
	Documents     map[string]Document
	Conversations []Conversation
	Entries       []EntryRecord
	Submissions   []TurnSubmission // All items, including non-primary submissions.
	// Parked reports whether every live task is parked with no runnable work,
	// and ParkUntil is the earliest deadline among them (zero when none).
	Parked          bool
	ParkUntil       time.Time
	CancelRequested bool
}

// Document returns the latest committed global document for key, if present.
func (r RawInspection) Document(key string) (Document, bool) {
	if len(r.Documents) == 0 {
		return Document{}, false
	}
	doc, ok := r.Documents[key]
	return doc, ok
}

// ConversationEntries returns the entries of one conversation in append order.
func (r RawInspection) ConversationEntries(convID string) []EntryRecord {
	var out []EntryRecord
	for _, entry := range r.Entries {
		if entry.ConversationID == convID {
			out = append(out, entry)
		}
	}
	return out
}

// ConversationSubmissions returns the submissions of one conversation in
// admission order.
func (r RawInspection) ConversationSubmissions(convID string) []TurnSubmission {
	var out []TurnSubmission
	for _, sub := range r.Submissions {
		if sub.ConversationID == convID {
			out = append(out, sub)
		}
	}
	return out
}

// InFlightTools returns all tool records still in "intent" or "interrupted" state.
func (r RawInspection) InFlightTools() []RawToolRecord {
	var out []RawToolRecord
	for _, t := range r.Tools {
		if t.Status == ToolIntentStatus || t.Status == ToolInterrupted {
			out = append(out, t)
		}
	}
	return out
}

// AcquireOwnership acquires the exclusive non-blocking .dura-owner.lock for the
// canonical database path. If another process or handle holds the lock, it
// returns an error wrapping ErrOwnerLocked (and syscall.EWOULDBLOCK/EAGAIN).
func AcquireOwnership(path string) (*OwnerHandle, error) {
	if path == "" || path == ":memory:" {
		return nil, errors.New("durable: a database file path is required")
	}
	absolute, err := databasePath(path)
	if err != nil {
		return nil, err
	}
	// Keep scheduler ownership exclusive without blocking read-only WAL
	// snapshots. Use a separate lock file because macOS SQLite byte-range
	// locks conflict with a whole-file lock on the database itself.
	// Retry briefly when a departing holder unlinks or replaces the lock file
	// between OpenFile and os.Stat, while staying strictly non-blocking when
	// another holder currently holds flock.
	const maxUnlinkRetries = 8
	lockPath := absolute + ".dura-owner.lock"
	for attempt := 0; attempt < maxUnlinkRetries; attempt++ {
		owner, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0o600)
		if err != nil {
			return nil, err
		}
		for {
			err = lockOwnerFile(owner)
			if err == nil {
				break
			}
			if ownerLockInterrupted(err) {
				continue
			}
			if ownerLockContended(err) {
				return nil, errors.Join(fmt.Errorf("lock durable database %s: %w: %w", path, ErrOwnerLocked, err), owner.Close())
			}
			return nil, errors.Join(fmt.Errorf("lock durable database %s: %w", path, err), owner.Close())
		}
		opened, statErr := owner.Stat()
		current, pathErr := os.Stat(owner.Name())
		if statErr != nil {
			return nil, errors.Join(statErr, owner.Close())
		}
		if errors.Is(pathErr, os.ErrNotExist) || (pathErr == nil && !os.SameFile(opened, current)) {
			if closeErr := owner.Close(); closeErr != nil {
				return nil, closeErr
			}
			continue
		}
		if pathErr != nil {
			return nil, errors.Join(pathErr, owner.Close())
		}
		return &OwnerHandle{
			path:     path,
			absolute: absolute,
			lockFile: owner,
		}, nil
	}
	return nil, fmt.Errorf("durable database owner changed while opening %s: %w", path, ErrOwnerLocked)
}

// Path returns the originally requested database path.
func (h *OwnerHandle) Path() string {
	if h == nil {
		return ""
	}
	return h.path
}

// CanonicalPath returns the canonicalized absolute database path.
func (h *OwnerHandle) CanonicalPath() string {
	if h == nil {
		return ""
	}
	return h.absolute
}

// LockPath returns the path to the .dura-owner.lock file.
func (h *OwnerHandle) LockPath() string {
	if h == nil || h.absolute == "" {
		return ""
	}
	return h.absolute + ".dura-owner.lock"
}

// Close releases the exclusive ownership lock if this handle has not been
// consumed by OpenWithOwner or already closed. Safe to call multiple times.
func (h *OwnerHandle) Close() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	if h.closed || h.consumed || h.lockFile == nil {
		h.closed = true
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	f := h.lockFile
	h.lockFile = nil
	h.mu.Unlock()
	return releaseOwner(f)
}

// InspectRaw opens the locked database strictly read-only (?mode=ro) and returns
// a snapshot of tasks, tools, conversations, entries, submissions and global
// documents without mutating SQLite or running resetRunningScope.
func (h *OwnerHandle) InspectRaw(ctx context.Context) (insp RawInspection, err error) {
	if h == nil {
		return RawInspection{}, errors.New("durable: owner handle is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return RawInspection{}, ErrClosed
	}
	if h.consumed || h.lockFile == nil {
		return RawInspection{}, errors.New("durable: owner handle already consumed")
	}
	if _, statErr := os.Stat(h.absolute); errors.Is(statErr, os.ErrNotExist) {
		return RawInspection{Exists: false, Uninitialized: true}, nil
	} else if statErr != nil {
		return RawInspection{}, statErr
	}

	return readRawSnapshot(ctx, h.absolute, true)
}

// ReadRawSnapshot reads a transactionally consistent session snapshot without
// taking the writer lock. Scheduler readiness is available only in InspectRaw.
func ReadRawSnapshot(ctx context.Context, path string) (RawInspection, error) {
	return readRawSnapshot(ctx, path, false)
}

func readRawSnapshot(ctx context.Context, path string, assessReadiness bool) (insp RawInspection, err error) {
	db, tx, err := openReadOnly(ctx, path)
	if err != nil {
		return RawInspection{}, err
	}
	defer func() {
		if rollbackErr := tx.Rollback(); !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, rollbackErr)
		}
		err = errors.Join(err, db.Close())
	}()

	version, err := readSchemaVersion(ctx, tx)
	if err != nil {
		return RawInspection{}, err
	}
	if version == 0 {
		return RawInspection{Exists: true, Uninitialized: true, SchemaVersion: 0}, nil
	}

	insp = RawInspection{
		Exists:        true,
		SchemaVersion: version,
		Documents:     make(map[string]Document),
	}

	taskRows, err := tx.QueryContext(ctx, "SELECT "+taskColumns+" FROM tasks ORDER BY id")
	if err != nil {
		return RawInspection{}, err
	}
	var live []storedTask
	for taskRows.Next() {
		st, scanErr := scanTask(taskRows)
		if scanErr != nil {
			return RawInspection{}, errors.Join(scanErr, taskRows.Close())
		}
		insp.Tasks = append(insp.Tasks, st.Task)
		if !st.Status.Terminal() {
			insp.LiveTasks = append(insp.LiveTasks, st.Task)
			live = append(live, st)
		}
	}
	if err := errors.Join(taskRows.Err(), taskRows.Close()); err != nil {
		return RawInspection{}, err
	}
	if assessReadiness {
		if err := insp.assessReadiness(ctx, tx, live); err != nil {
			return RawInspection{}, err
		}
	}

	toolQuery := `SELECT task_id, key, conversation_id, intent_id, name, arguments,
		replay, status, result, error, snapshot_ref, canonical_path FROM tools ORDER BY task_id, key`
	if version >= 10 {
		toolQuery = `SELECT task_id, key, conversation_id, intent_id, name, arguments,
			replay, status, result, error, snapshot_ref, canonical_path, partial_output FROM tools ORDER BY task_id, key`
	}
	toolRows, err := tx.QueryContext(ctx, toolQuery)
	if err != nil {
		return RawInspection{}, err
	}
	for toolRows.Next() {
		var rec RawToolRecord
		var args, result []byte
		var scanErr error
		if version >= 10 {
			scanErr = toolRows.Scan(
				&rec.TaskID, &rec.Key, &rec.ConversationID, &rec.IntentID, &rec.Name,
				&args, &rec.ReplayPolicy, &rec.Status, &result, &rec.Error, &rec.SnapshotRef, &rec.CanonicalPath,
				&rec.PartialOutput,
			)
		} else {
			scanErr = toolRows.Scan(
				&rec.TaskID, &rec.Key, &rec.ConversationID, &rec.IntentID, &rec.Name,
				&args, &rec.ReplayPolicy, &rec.Status, &result, &rec.Error, &rec.SnapshotRef, &rec.CanonicalPath,
			)
		}
		if scanErr != nil {
			return RawInspection{}, errors.Join(scanErr, toolRows.Close())
		}
		rec.Arguments = args
		rec.Result = result
		insp.Tools = append(insp.Tools, rec)
	}
	if err := errors.Join(toolRows.Err(), toolRows.Close()); err != nil {
		return RawInspection{}, err
	}

	docRows, err := tx.QueryContext(ctx, `
		SELECT r.id, r.key, r.conversation_id, r.created_at, d.revision, d.version, d.value, d.commit_seq
		FROM document_records r
		INNER JOIN documents d ON d.document_id = r.id
		WHERE r.owner IS NULL AND r.retired_at IS NULL AND r.conversation_id = ?
		  AND d.revision = (SELECT MAX(d2.revision) FROM documents d2 WHERE d2.document_id = r.id)`, RootConversationID)
	if err != nil {
		return RawInspection{}, err
	}
	for docRows.Next() {
		var doc Document
		var val []byte
		if scanErr := docRows.Scan(&doc.Record.ID, &doc.Key, &doc.Record.ConversationID, &doc.Record.CreatedAt,
			&doc.Revision, &doc.Version, &val, &doc.Commit); scanErr != nil {
			return RawInspection{}, errors.Join(scanErr, docRows.Close())
		}
		doc.Value = val
		doc.Record.Key = doc.Key
		doc.StoredVersion = doc.Version
		insp.Documents[doc.Key] = doc
	}
	if err := errors.Join(docRows.Err(), docRows.Close()); err != nil {
		return RawInspection{}, err
	}

	convRows, err := tx.QueryContext(ctx, "SELECT "+conversationColumns+" FROM conversations ORDER BY id")
	if err != nil {
		return RawInspection{}, err
	}
	for convRows.Next() {
		conv, scanErr := scanConversation(convRows)
		if scanErr != nil {
			return RawInspection{}, errors.Join(scanErr, convRows.Close())
		}
		insp.Conversations = append(insp.Conversations, conv)
	}
	if err := errors.Join(convRows.Err(), convRows.Close()); err != nil {
		return RawInspection{}, err
	}

	entryRows, err := tx.QueryContext(ctx, "SELECT "+entryColumns+" FROM entries ORDER BY seq ASC")
	if err != nil {
		return RawInspection{}, err
	}
	for entryRows.Next() {
		entry, scanErr := scanEntry(entryRows)
		if scanErr != nil {
			return RawInspection{}, errors.Join(scanErr, entryRows.Close())
		}
		insp.Entries = append(insp.Entries, entry)
	}
	if err := errors.Join(entryRows.Err(), entryRows.Close()); err != nil {
		return RawInspection{}, err
	}

	submissionRows, err := tx.QueryContext(ctx, "SELECT "+submissionColumns+" FROM submissions ORDER BY id ASC")
	if err != nil {
		return RawInspection{}, err
	}
	for submissionRows.Next() {
		sub, scanErr := scanSubmission(submissionRows)
		if scanErr != nil {
			return RawInspection{}, errors.Join(scanErr, submissionRows.Close())
		}
		insp.Submissions = append(insp.Submissions, sub)
	}
	if err := errors.Join(submissionRows.Err(), submissionRows.Close()); err != nil {
		return RawInspection{}, err
	}

	return insp, nil
}

func (insp *RawInspection) assessReadiness(ctx context.Context, tx *sql.Tx, live []storedTask) error {
	parked := true
	var parkUntil time.Time
	readTx := &Tx{ctx: ctx, sql: tx}
	now := time.Now()
	for _, task := range live {
		insp.CancelRequested = insp.CancelRequested || task.CancelRequested
		var ready bool
		if task.Status == Completing {
			hasChildren, err := readTx.hasLiveChildren(task.ID)
			if err != nil {
				return err
			}
			ready = !hasChildren
		} else {
			canRun, _, err := readTx.ready(task, now)
			if err != nil {
				return err
			}
			targets, err := readTx.failFastTargets(task)
			if err != nil {
				return err
			}
			ready = canRun || len(targets) > 0
		}
		parked = parked && !ready && !task.CancelRequested
		if until := task.park.Until; !until.IsZero() && (parkUntil.IsZero() || until.Before(parkUntil)) {
			parkUntil = until
		}
	}
	insp.Parked = parked && len(live) > 0
	insp.ParkUntil = parkUntil

	return nil
}

// OpenWithOwner opens the SQLite durable Runtime using a pre-acquired
// OwnerHandle. The handle's mutex is held across the entire critical section
// (validating !consumed && !closed, opening SQLite, initializing Runtime, and
// transferring the lock FD). On open failure, owner is NOT consumed so the
// caller can safely call owner.Close().
func OpenWithOwner(owner *OwnerHandle, opts Options) (*Runtime, error) {
	if owner == nil {
		return nil, errors.New("durable: owner handle is required")
	}
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.closed {
		return nil, ErrClosed
	}
	if owner.consumed || owner.lockFile == nil {
		return nil, errors.New("durable: owner handle already consumed")
	}
	sqlitePath := filepath.ToSlash(owner.absolute)
	if !strings.HasPrefix(sqlitePath, "/") {
		sqlitePath = "/" + sqlitePath
	}
	dsn := url.URL{Scheme: "file", Path: sqlitePath}
	query := dsn.Query()
	query.Add("_pragma", "busy_timeout(200)")
	query.Add("_pragma", "foreign_keys(ON)")
	query.Add("_pragma", "synchronous(FULL)")
	dsn.RawQuery = query.Encode()
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	runtime, err := openRuntime(db, owner.path, "wal", opts)
	if err != nil {
		return nil, err
	}
	runtime.ownerLock = owner.lockFile
	runtime.ownerPath = owner.path
	runtime.ownerAbs = owner.absolute
	owner.lockFile = nil
	owner.consumed = true
	return runtime, nil
}
