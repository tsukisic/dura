package durable

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"modernc.org/sqlite"
)

// Version 10 adds partial_output on tools for bounded ReplayUnsafe crash output.
// Version 9 databases are migrated in place on Open; older databases must be rebuilt.
const schemaVersion = 10

const schema = `
CREATE TABLE conversations (
	id TEXT PRIMARY KEY,
	parent_id TEXT REFERENCES conversations(id),
	owner_task_id INTEGER REFERENCES tasks(id),
	kind TEXT NOT NULL DEFAULT 'root',
	status TEXT NOT NULL DEFAULT 'active',
	head_entry_id TEXT NOT NULL DEFAULT '',
	entry_count INTEGER NOT NULL DEFAULT 0,
	metadata BLOB,
	created_at INTEGER NOT NULL DEFAULT 0,
	updated_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX conversation_parent ON conversations (parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX conversation_owner_task ON conversations (owner_task_id) WHERE owner_task_id IS NOT NULL;

CREATE TABLE tasks (
	id INTEGER PRIMARY KEY,
	owner INTEGER REFERENCES tasks(id),
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	request_key TEXT NOT NULL,
	kind TEXT NOT NULL,
	version INTEGER NOT NULL,
	input BLOB NOT NULL,
	status TEXT NOT NULL,
	phase TEXT NOT NULL,
	checkpoint BLOB,
	park BLOB,
	wake BLOB,
	result BLOB,
	error TEXT NOT NULL DEFAULT '',
	held_status TEXT NOT NULL DEFAULT '',
	cancel_requested INTEGER NOT NULL DEFAULT 0,
	cancel_reason TEXT NOT NULL DEFAULT '',
	background INTEGER NOT NULL DEFAULT 0,
	restarts INTEGER NOT NULL DEFAULT 0,
	abort_running INTEGER NOT NULL DEFAULT 0,
	UNIQUE (id, conversation_id)
);
CREATE UNIQUE INDEX task_request ON tasks (conversation_id, coalesce(owner, 0), request_key)
	WHERE request_key <> '';
CREATE INDEX task_owner ON tasks (owner);
CREATE INDEX task_conversation ON tasks (conversation_id, id);
CREATE INDEX task_live ON tasks (id) WHERE ` + liveTask + `;

CREATE TABLE signals (
	task_id INTEGER NOT NULL REFERENCES tasks(id),
	key TEXT NOT NULL,
	value BLOB,
	state TEXT NOT NULL,
	PRIMARY KEY (task_id, key)
);

CREATE TABLE tools (
	task_id INTEGER NOT NULL REFERENCES tasks(id),
	key TEXT NOT NULL,
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	intent_id TEXT NOT NULL UNIQUE,
	name TEXT NOT NULL,
	arguments BLOB NOT NULL,
	replay TEXT NOT NULL,
	status TEXT NOT NULL,
	result BLOB,
	error TEXT NOT NULL DEFAULT '',
	snapshot_ref TEXT NOT NULL DEFAULT '',
	canonical_path TEXT NOT NULL DEFAULT '',
	partial_output TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (task_id, key),
	FOREIGN KEY (task_id, conversation_id) REFERENCES tasks(id, conversation_id)
);
CREATE INDEX tool_intent_path ON tools (canonical_path)
	WHERE status = 'intent' AND canonical_path <> '';

CREATE TABLE entries (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	id TEXT NOT NULL,
	parent_id TEXT NOT NULL DEFAULT '',
	type TEXT NOT NULL,
	data BLOB NOT NULL,
	commit_seq INTEGER NOT NULL,
	UNIQUE (conversation_id, id)
);
CREATE INDEX entry_conversation_seq ON entries (conversation_id, seq);

CREATE TABLE submissions (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	turn_key TEXT NOT NULL,
	input_hash TEXT NOT NULL DEFAULT '',
	generation_id INTEGER NOT NULL DEFAULT 0,
	user_entry_id TEXT NOT NULL DEFAULT '',
	status TEXT NOT NULL DEFAULT 'running'
		CHECK (status IN ('queued', 'running', 'completed', 'failed', 'canceled', 'stale', 'withdrawn')),
	answer_entry_id TEXT NOT NULL DEFAULT '',
	error TEXT NOT NULL DEFAULT '',
	notify_task_id INTEGER NOT NULL DEFAULT 0,
	notify_key TEXT NOT NULL DEFAULT '',
	commit_seq INTEGER NOT NULL DEFAULT 0,
	kind TEXT NOT NULL DEFAULT 'input' CHECK (kind IN ('input', 'continue', 'write')),
	is_primary INTEGER NOT NULL DEFAULT 1 CHECK (is_primary IN (0, 1)),
	placed_entry_id TEXT NOT NULL DEFAULT '',
	source_entry_id TEXT NOT NULL DEFAULT '',
	routed INTEGER NOT NULL DEFAULT 0 CHECK (routed IN (0, 1)),
	admitted_seq INTEGER NOT NULL DEFAULT 0,
	CHECK (kind <> 'write' OR (is_primary = 0 AND generation_id = 0)),
	CHECK (kind <> 'continue' OR is_primary = 1),
	CHECK (is_primary = 0 OR status IN ('running', 'completed', 'failed', 'canceled')),
	CHECK (status <> 'queued' OR (is_primary = 0 AND generation_id = 0)),
	UNIQUE (conversation_id, turn_key)
);
CREATE UNIQUE INDEX submission_primary_generation ON submissions (generation_id)
	WHERE generation_id <> 0 AND is_primary = 1;
CREATE INDEX submission_generation_id ON submissions (generation_id) WHERE generation_id <> 0;
CREATE INDEX submission_conversation_id ON submissions (conversation_id, id);

CREATE TABLE write_leases (
	lease_key TEXT PRIMARY KEY,
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	task_id INTEGER NOT NULL DEFAULT 0,
	scope TEXT NOT NULL,
	path TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX write_lease_conversation ON write_leases (conversation_id);
CREATE INDEX write_lease_task ON write_leases (task_id) WHERE task_id <> 0;

` + documentSchema

const documentSchema = `
CREATE TABLE commits (
	seq INTEGER PRIMARY KEY,
	changes BLOB NOT NULL DEFAULT '{}'
);

CREATE TABLE document_records (
	id INTEGER PRIMARY KEY,
	owner INTEGER REFERENCES tasks(id),
	conversation_id TEXT NOT NULL DEFAULT 'root' REFERENCES conversations(id),
	key TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	retired_at INTEGER
);
CREATE UNIQUE INDEX document_live ON document_records (conversation_id, coalesce(owner, 0), key)
	WHERE retired_at IS NULL;
CREATE INDEX document_history ON document_records (conversation_id, coalesce(owner, 0), key, created_at);
CREATE INDEX document_owner ON document_records (owner) WHERE retired_at IS NULL;

CREATE TABLE documents (
	document_id INTEGER NOT NULL REFERENCES document_records(id),
	revision INTEGER NOT NULL,
	version INTEGER NOT NULL,
	value BLOB NOT NULL,
	commit_seq INTEGER NOT NULL,
	PRIMARY KEY (document_id, revision)
);
`

type definitionKey struct {
	kind    string
	version int
}

// Options configures a Runtime at open.
type Options struct {
	// RestartLimit bounds consecutive process interruptions without progress.
	// Zero uses 5. A value of -1 allows unlimited interruptions.
	RestartLimit int
	// Now is the clock for durable deadlines, defaulting to time.Now.
	// A host clock must be safe for concurrent calls.
	Now func() time.Time
	// SetTimer schedules wake at an absolute deadline on that clock and
	// returns a function that disarms the timer. Omit SetTimer or return nil
	// without arming a timer to use a Go timer. For a virtual clock, supply
	// both Now and SetTimer.
	SetTimer func(deadline time.Time, wake func()) (stop func())
}

type schedulerRun struct {
	scope scheduleScope
	done  chan struct{}
	stop  context.CancelFunc
	err   error
}

type activePhase struct {
	cancel     context.CancelCauseFunc
	aborting   bool
	background bool
	concurrent bool
}

// Runtime is one process's exclusive handle to a SQLite database.
type Runtime struct {
	db *sql.DB

	commits    chan *commitRequest
	writerDone chan struct{}
	slots      chan struct{}
	published  chan struct{}
	storageErr error // guarded by mu

	mu            sync.Mutex
	changed       chan struct{}
	definitions   map[definitionKey]TaskDefinition
	closed        bool
	foregroundRun schedulerRun
	backgroundRun schedulerRun
	active        map[TaskID]activePhase
	restartLimit  int
	now           func() time.Time
	setTimer      func(time.Time, func()) func()

	writes    sync.RWMutex
	ownerLock *os.File
	ownerPath string
	ownerAbs  string
	closeOnce sync.Once
	closeErr  error
}

// Open creates or opens the database at path, recovering interrupted phases.
func Open(path string) (*Runtime, error) {
	return OpenWithOptions(path, Options{})
}

// OpenWithOptions opens a database with the supplied scheduler settings.
func OpenWithOptions(path string, opts Options) (*Runtime, error) {
	owner, err := AcquireOwnership(path)
	if err != nil {
		return nil, err
	}
	runtime, err := OpenWithOwner(owner, opts)
	if err != nil {
		return nil, errors.Join(err, owner.Close())
	}
	return runtime, nil
}

// DatabaseProtectedPaths lists both the requested and canonical database paths
// and their sidecars for use in filesystem sandbox policies.
func DatabaseProtectedPaths(ctx context.Context, path string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	resolved, err := databasePath(absolute)
	if err != nil {
		return nil, err
	}
	names := []string{absolute}
	if resolved != absolute {
		names = append(names, resolved)
	}
	var paths []string
	for _, name := range names {
		stem := strings.TrimSuffix(name, filepath.Ext(name))
		paths = append(paths, name, name+"-wal", name+"-shm", name+".dura-owner.lock",
			name+".name", name+".subagents", stem+".subagents")
	}
	return paths, nil
}

// SQLite locates the WAL and the runtime locates its ownership lock beside
// the database. All openers must resolve an existing file to the same name.
func databasePath(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(absolute)
	if errors.Is(err, os.ErrNotExist) {
		if _, entryErr := os.Lstat(absolute); errors.Is(entryErr, os.ErrNotExist) {
			// A new database acquires its lock before SQLite creates the file.
			parent, err := filepath.EvalSymlinks(filepath.Dir(absolute))
			return filepath.Join(parent, filepath.Base(absolute)), err
		}
	}
	if err != nil {
		return "", err
	}
	links, err := fileLinkCount(resolved)
	if err != nil {
		return "", err
	}
	if links > 1 {
		return "", fmt.Errorf("durable: SQLite WAL requires a single database path; %s has multiple hard links", path)
	}
	return resolved, nil
}

// Unlink while holding the lock, verifying os.SameFile between the open FD and
// lock path first so we never unlink a replacement inode created by another opener.
func releaseOwner(owner *os.File) error {
	if owner == nil {
		return nil
	}
	return releaseOwnerFile(owner)
}

// OpenMemory opens an independent SQLite database that lives until Close.
func OpenMemory() (*Runtime, error) {
	return OpenMemoryWithOptions(Options{})
}

// OpenMemoryWithOptions opens an independent SQLite database with the
// supplied scheduler settings.
func OpenMemoryWithOptions(opts Options) (*Runtime, error) {
	connector, err := sqlite.NewConnector("file::memory:?cache=private&_pragma=foreign_keys(ON)&_pragma=temp_store(MEMORY)")
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(&memoryConnector{Connector: connector})
	return openRuntime(db, "memory", "memory", opts)
}

// A replacement connection would start with an empty private database.
// Keep the single connection for this Runtime's entire lifetime and surface
// a storage error if database/sql discards it.
type memoryConnector struct {
	driver.Connector
	connected atomic.Bool
}

func (c *memoryConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if !c.connected.CompareAndSwap(false, true) {
		return nil, errors.New("durable: in-memory database connection lost")
	}
	return c.Connector.Connect(ctx)
}

func openRuntime(db *sql.DB, name, journalMode string, opts Options) (*Runtime, error) {
	if opts.RestartLimit < -1 {
		return nil, errors.Join(errors.New("durable: invalid restart limit"), db.Close())
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if opts.RestartLimit == 0 {
		opts.RestartLimit = 5
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}

	r := &Runtime{
		db:           db,
		changed:      make(chan struct{}),
		definitions:  make(map[definitionKey]TaskDefinition),
		active:       make(map[TaskID]activePhase),
		restartLimit: opts.RestartLimit,
		now:          opts.Now,
		setTimer:     opts.SetTimer,
	}
	if err := r.initialize(context.Background(), journalMode); err != nil {
		return nil, errors.Join(fmt.Errorf("durable: open %s: %w", name, err), db.Close())
	}
	r.slots = make(chan struct{}, maxPendingCommits)
	r.commits = make(chan *commitRequest, maxPendingCommits)
	r.writerDone = make(chan struct{})
	r.published = make(chan struct{}, 1)
	go r.writeCommits()
	return r, nil
}

// Now returns the clock used for Sleep deadlines.
func (r *Runtime) Now() time.Time { return r.now() }

func (r *Runtime) initialize(ctx context.Context, journalMode string) error {
	var journal string
	if err := r.db.QueryRowContext(ctx, "PRAGMA journal_mode="+journalMode).Scan(&journal); err != nil {
		return err
	}
	if journal != journalMode {
		return fmt.Errorf("SQLite returned journal mode %q", journal)
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var version int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	switch version {
	case 0:
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO conversations (id, kind, status, created_at)
			VALUES ('root', 'root', 'active', 0)`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", schemaVersion)); err != nil {
			return err
		}
	case 9:
		if _, err := tx.ExecContext(ctx, `ALTER TABLE tools ADD COLUMN partial_output TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", schemaVersion)); err != nil {
			return err
		}
	case schemaVersion:
	default:
		return fmt.Errorf("%w: %d (expected %d); rebuild the session database", ErrUnsupportedSchema, version, schemaVersion)
	}
	recovery := &Tx{runtime: r, ctx: ctx, sql: tx}
	if err := recovery.resetRunning(true); err != nil {
		return err
	}
	if recovery.dirty {
		if _, err := recovery.commitSequence(); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Close seals the runtime, cancels active phases, and waits for the scheduler
// and admitted transactions before releasing SQLite and the owner lock.
func (r *Runtime) Close() error {
	_, err := r.closeRuntime(false)
	return err
}

// CloseRetainingOwnership seals the runtime, stops the scheduler and writer,
// and closes SQLite cleanly while retaining the exact .dura-owner.lock FD and
// returning it wrapped in a fresh unconsumed OwnerHandle (zero unlock gap).
func (r *Runtime) CloseRetainingOwnership() (*OwnerHandle, error) {
	return r.closeRuntime(true)
}

func (r *Runtime) closeRuntime(retainOwner bool) (*OwnerHandle, error) {
	var (
		retained *OwnerHandle
		didRun   bool
	)
	r.closeOnce.Do(func() {
		didRun = true
		r.mu.Lock()
		r.closed = true
		close(r.changed)
		runs := []*schedulerRun{&r.foregroundRun, &r.backgroundRun}
		var running []chan struct{}
		for _, run := range runs {
			if run.stop != nil {
				run.stop()
				running = append(running, run.done)
			}
		}
		r.mu.Unlock()
		for _, done := range running {
			<-done
		}
		r.writes.Lock()
		defer r.writes.Unlock()
		close(r.commits)
		<-r.writerDone
		r.closeErr = errors.Join(r.foregroundRun.err, r.backgroundRun.err, r.db.Close())
		if r.ownerLock != nil {
			if retainOwner {
				retained = &OwnerHandle{
					path:     r.ownerPath,
					absolute: r.ownerAbs,
					lockFile: r.ownerLock,
				}
				r.ownerLock = nil
			} else {
				r.closeErr = errors.Join(r.closeErr, releaseOwner(r.ownerLock))
				r.ownerLock = nil
			}
		}
	})
	if !didRun {
		if retainOwner {
			return nil, ErrClosed
		}
		return nil, r.closeErr
	}
	if retainOwner && retained == nil {
		return nil, errors.Join(r.closeErr, errors.New("durable: runtime has no owner lock"))
	}
	return retained, r.closeErr
}

// Register installs a task version. A stored task only runs with its exact
// version; registering a new version leaves existing definitions in place.
func (r *Runtime) Register(def TaskDefinition) error {
	if def.Kind == "" || def.Version < 1 || def.InitialPhase == "" || def.Phases[def.InitialPhase] == nil {
		return fmt.Errorf("%w: kind, positive version and initial phase are required", ErrTaskDefinition)
	}
	phases := make(map[string]PhaseFunc, len(def.Phases))
	for name, handler := range def.Phases {
		if name == "" || handler == nil {
			return fmt.Errorf("%w: invalid phase %q", ErrTaskDefinition, name)
		}
		phases[name] = handler
	}
	def.Phases = phases

	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.runtimeErrorLocked(false); err != nil {
		return err
	}
	key := definitionKey{def.Kind, def.Version}
	if _, ok := r.definitions[key]; ok {
		return fmt.Errorf("%w: task %s v%d is already registered", ErrConflict, def.Kind, def.Version)
	}
	r.definitions[key] = def
	r.notifyLocked()
	return nil
}

func (r *Runtime) definition(kind string, version int) (TaskDefinition, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	def, ok := r.definitions[definitionKey{kind, version}]
	return def, ok
}

func (r *Runtime) resolveDefinition(kind string, version int) (TaskDefinition, TaskGraphBlocked) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.resolveDefinitionLocked(kind, version)
}

func (r *Runtime) resolveDefinitionLocked(kind string, version int) (TaskDefinition, TaskGraphBlocked) {
	if def, exists := r.definitions[definitionKey{kind, version}]; exists {
		return def, ""
	}
	for key := range r.definitions {
		if key.kind == kind {
			return TaskDefinition{}, TaskGraphTaskTooOld
		}
	}
	return TaskDefinition{}, TaskGraphMissingTask
}

// updates captures the current notification before a read to avoid missing a
// write that lands between that read and a wait.
func (r *Runtime) updates() (<-chan struct{}, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.runtimeErrorLocked(false); err != nil {
		return nil, err
	}
	return r.changed, nil
}

func (r *Runtime) notifyLocked() {
	close(r.changed)
	r.changed = make(chan struct{})
}

// Tx is the mutable handle passed to a Transaction or phase Commit callback.
// Use it synchronously during that callback. Access SQLite through the Tx
// while the callback holds the transaction.
type Tx struct {
	runtime     *Runtime
	ctx         context.Context
	sql         *sql.Tx
	ended       bool
	dirty       bool
	task        *TaskContext
	next        *transition
	seq         CommitSeq
	docChanges  map[DocumentID]DocumentChange
	cancelIDs   []TaskID
	onCommit    []func()
	statements  []sqlMutation
	otherWrites bool
	group       *commitGroup
}

// AfterCommit registers fn to run in exact SQLite commit order once this
// transaction commits (on the commit writer during normal group publication, or
// synchronously on a conflicting transaction's goroutine when a commit group
// splits). Callbacks are discarded if the transaction returns an error or rolls
// back, and must not perform blocking runtime calls.
func (tx *Tx) AfterCommit(fn func()) {
	if fn == nil || tx.ended {
		return
	}
	tx.onCommit = append(tx.onCommit, fn)
}

func (tx *Tx) check() error {
	if tx.ended {
		return ErrTransactionEnded
	}
	return tx.ctx.Err()
}

// Transaction atomically applies task submissions, signals, and document writes.
func (r *Runtime) Transaction(ctx context.Context, change func(*Tx) error) error {
	return r.transaction(ctx, change, false)
}

func (r *Runtime) transaction(ctx context.Context, change func(*Tx) error, stopping bool) error {
	r.writes.RLock()
	defer r.writes.RUnlock()
	return r.runTransaction(ctx, change, stopping)
}

func (tx *Tx) finish() error {
	if tx.next != nil {
		if err := tx.applyTransition(); err != nil {
			return err
		}
	}
	return nil
}
