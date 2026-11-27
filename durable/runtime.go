package durable

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"modernc.org/sqlite"
)

// Version 7 adds snapshot_ref to tools for ReplayContained rollback recovery.
const schemaVersion = 7

const schema = `
CREATE TABLE tasks (
	id INTEGER PRIMARY KEY,
	owner INTEGER REFERENCES tasks(id),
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
	abort_running INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX task_request ON tasks (coalesce(owner, 0), request_key)
	WHERE request_key <> '';
CREATE INDEX task_owner ON tasks (owner);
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
	intent_id TEXT NOT NULL UNIQUE,
	name TEXT NOT NULL,
	arguments BLOB NOT NULL,
	replay TEXT NOT NULL,
	status TEXT NOT NULL,
	result BLOB,
	error TEXT NOT NULL DEFAULT '',
	snapshot_ref TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (task_id, key)
);

` + documentSchema

const documentSchema = `
CREATE TABLE commits (
	seq INTEGER PRIMARY KEY,
	changes BLOB NOT NULL DEFAULT '{}'
);

CREATE TABLE document_records (
	id INTEGER PRIMARY KEY,
	owner INTEGER REFERENCES tasks(id),
	key TEXT NOT NULL,
	created_at INTEGER NOT NULL,
	retired_at INTEGER
);
CREATE UNIQUE INDEX document_live ON document_records (coalesce(owner, 0), key)
	WHERE retired_at IS NULL;
CREATE INDEX document_history ON document_records (coalesce(owner, 0), key, created_at);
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
	// PersistWithin is the default deadline for deferred commits. Zero uses
	// one second. DeferUntilFlush disables the deadline.
	PersistWithin time.Duration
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

	// Access held documents under the same gate as committed reads.
	held          map[documentKey]heldDocument
	liveSerial    uint64
	deadline      time.Time
	stopDeadline  func()
	persistWithin time.Duration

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
	closeOnce sync.Once
	closeErr  error
}

// Open creates or opens the database at path, recovering interrupted phases.
func Open(path string) (*Runtime, error) {
	return OpenWithOptions(path, Options{})
}

// OpenWithOptions opens a database with the supplied scheduler settings.
func OpenWithOptions(path string, opts Options) (*Runtime, error) {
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
	owner, err := os.OpenFile(absolute+".gopi-owner.lock", os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(owner.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("lock durable database %s: %w", path, err), owner.Close())
	}
	opened, statErr := owner.Stat()
	current, pathErr := os.Stat(owner.Name())
	if err := errors.Join(statErr, pathErr); err != nil {
		return nil, errors.Join(err, owner.Close())
	}
	if !os.SameFile(opened, current) {
		return nil, errors.Join(fmt.Errorf("durable database owner changed while opening %s", path), owner.Close())
	}
	sqlitePath := filepath.ToSlash(absolute)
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
		return nil, errors.Join(err, releaseOwner(owner))
	}
	runtime, err := openRuntime(db, path, "wal", opts)
	if err != nil {
		return nil, errors.Join(err, releaseOwner(owner))
	}
	runtime.ownerLock = owner
	return runtime, nil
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
	info, err := os.Stat(resolved)
	if err != nil {
		return "", err
	}
	if info.Sys().(*syscall.Stat_t).Nlink > 1 {
		return "", fmt.Errorf("durable: SQLite WAL requires a single database path; %s has multiple hard links", path)
	}
	return resolved, nil
}

// Unlink while holding the lock. An opener that raced with the unlink checks
// the inode after it obtains the lock, before operating on the database.
func releaseOwner(owner *os.File) error {
	err := os.Remove(owner.Name())
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	return errors.Join(err, owner.Close())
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
	if opts.PersistWithin < 0 && opts.PersistWithin != DeferUntilFlush {
		return nil, errors.Join(errors.New("durable: invalid persistence deadline"), db.Close())
	}
	if opts.PersistWithin == 0 {
		opts.PersistWithin = time.Second
	}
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
	r.held = make(map[documentKey]heldDocument)
	r.persistWithin = opts.PersistWithin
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
	defer tx.Rollback()

	var version int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	switch version {
	case 0:
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return err
		}
	case 1:
		if _, err := tx.ExecContext(ctx, `
			ALTER TABLE tasks ADD COLUMN cancel_requested INTEGER NOT NULL DEFAULT 0;
			ALTER TABLE tasks ADD COLUMN cancel_reason TEXT NOT NULL DEFAULT '';
			DROP INDEX task_live;
			CREATE INDEX task_live ON tasks (id) WHERE status NOT IN ('completed', 'failed', 'canceled');
		`); err != nil {
			return err
		}
	case 2, 3, 4, 5, 6, schemaVersion:
	default:
		return fmt.Errorf("unsupported schema version %d", version)
	}
	if version == 1 || version == 2 {
		if _, err := tx.ExecContext(ctx, `
			ALTER TABLE documents RENAME TO documents_legacy;
		`+documentSchema+`
			INSERT INTO document_records (key, created_at)
				SELECT DISTINCT key, 0 FROM documents_legacy ORDER BY key;
			INSERT INTO documents (document_id, revision, version, value, commit_seq)
				SELECT record.id, old.revision, old.version, old.value, 0
				FROM documents_legacy old JOIN document_records record ON old.key = record.key;
			DROP TABLE documents_legacy;
		`); err != nil {
			return err
		}
	}
	if version >= 1 && version < 5 {
		if _, err := tx.ExecContext(ctx, `
			ALTER TABLE tasks ADD COLUMN background INTEGER NOT NULL DEFAULT 0;
			ALTER TABLE tasks ADD COLUMN restarts INTEGER NOT NULL DEFAULT 0;
			ALTER TABLE tasks ADD COLUMN abort_running INTEGER NOT NULL DEFAULT 0;
			DROP INDEX task_live;
			CREATE INDEX task_live ON tasks (id) WHERE `+liveTask); err != nil {
			return err
		}
	}
	if version >= 1 && version < 7 {
		hasCol, err := tableHasColumn(ctx, tx, "tools", "snapshot_ref")
		if err != nil {
			return err
		}
		if !hasCol {
			if _, err := tx.ExecContext(ctx, `ALTER TABLE tools ADD COLUMN snapshot_ref TEXT NOT NULL DEFAULT ''`); err != nil {
				return err
			}
		}
	}
	if version != schemaVersion {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", schemaVersion)); err != nil {
			return err
		}
	}
	recovery := &Tx{runtime: r, ctx: ctx, sql: tx}
	if err := recovery.resetRunning(true); err != nil {
		return err
	}
	if recovery.dirty {
		if err := recovery.recordPublication(); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func tableHasColumn(ctx context.Context, tx *sql.Tx, table, column string) (bool, error) {
	rows, err := tx.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

// Close seals the runtime, cancels active phases, and waits for the scheduler
// and admitted transactions before releasing SQLite.
func (r *Runtime) Close() error {
	r.closeOnce.Do(func() {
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
		flushErr := r.transactionWithOptions(context.Background(), CommitOptions{}, func(tx *Tx) error {
			return tx.flushDeferred(false)
		}, true)
		close(r.commits)
		<-r.writerDone
		if r.stopDeadline != nil {
			r.stopDeadline()
		}
		r.closeErr = errors.Join(r.foregroundRun.err, r.backgroundRun.err, flushErr, r.db.Close())
		if r.ownerLock != nil {
			r.closeErr = errors.Join(r.closeErr, releaseOwner(r.ownerLock))
		}
	})
	return r.closeErr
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
	runtime      *Runtime
	ctx          context.Context
	sql          *sql.Tx
	ended        bool
	dirty        bool
	task         *TaskContext
	next         *transition
	seq          CommitSeq
	taskChanges  map[TaskID]struct{}
	docChanges   map[DocumentID]DocumentChange
	cancelIDs    []TaskID
	statements   []sqlMutation
	otherWrites  bool
	group        *commitGroup
	policies     map[DocumentID]struct{}
	docValues    map[DocumentID]Document
	acquired     map[documentKey]heldDocument
	forceStore   bool
	allowDefer   bool
	docBaselines map[DocumentID]CommitSeq
}

func (tx *Tx) check() error {
	if tx.ended {
		return ErrTransactionEnded
	}
	return tx.ctx.Err()
}

// Transaction atomically applies task submissions, signals, and document writes.
func (r *Runtime) Transaction(ctx context.Context, change func(*Tx) error) error {
	return r.TransactionWithOptions(ctx, CommitOptions{}, change)
}

func (r *Runtime) transaction(ctx context.Context, change func(*Tx) error, stopping bool) error {
	r.writes.RLock()
	defer r.writes.RUnlock()
	return r.transactionWithOptions(ctx, CommitOptions{}, change, stopping)
}

func (tx *Tx) finish() error {
	if tx.next != nil {
		if err := tx.applyTransition(); err != nil {
			return err
		}
	}
	return nil
}
