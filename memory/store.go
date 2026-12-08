package memory

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// The core store: one SQLite database with the 8 tables of the memory design,
// plus the FTS5 index over anchors. Memory's readable source stays Markdown
// under ~/.agents/memory; the database holds the versions, the match index and
// the bookkeeping, and can be rebuilt from the Markdown.

// memoryRoot is the Markdown memory root: DURA_MEMORY_DIR -> CONTROL_MEMORY_DIR
// -> ~/.agents/memory by default, so a repository checkout of the agent
// configuration carries it.
func memoryRoot() (string, error) {
	if path := strings.TrimSpace(os.Getenv(duraMemoryEnv)); path != "" {
		return path, nil
	}
	if path := strings.TrimSpace(os.Getenv(controlMemoryEnv)); path != "" {
		return path, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".agents", "memory"), nil
}

// ensureMemoryDirs creates the layout the memory writer expects. It never
// creates a nested repository: ~/.agents is already one, and a second .git
// inside memory would hide the Markdown from the outer checkout.
func ensureMemoryDirs(root string) error {
	for _, dir := range []string{"daily", "summaries", "core/topics", "core/projects", "proposals"} {
		path := filepath.Join(root, dir)
		if err := os.MkdirAll(path, 0700); err != nil {
			return err
		}
	}
	return nil
}

// Store is the open control.db.
type Store struct {
	db *sql.DB
}

// openStore creates or opens the database and applies its schema. Pragmas go
// in the DSN so every pooled connection has them: WAL for concurrent readers,
// a 5s busy timeout, and foreign keys on.
func openStore(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	dsn := path + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_pragma=synchronous(NORMAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// One writer at a time avoids SQLITE_BUSY between our own goroutines; the
	// busy timeout then only covers an outside process.
	db.SetMaxOpenConns(1)
	store := &Store{db: db}
	if err := store.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

const storeSchema = `
CREATE TABLE IF NOT EXISTS events (
	id TEXT PRIMARY KEY,
	source TEXT,
	kind TEXT,
	scope TEXT,
	repo TEXT,
	cwd TEXT,
	branch TEXT,
	commit_sha TEXT,
	session_id TEXT,
	turn_seq INTEGER,
	ts TEXT,
	payload_ref TEXT,
	body TEXT,
	created_at TEXT
);
CREATE INDEX IF NOT EXISTS events_scope_ts ON events(scope, ts);

CREATE TABLE IF NOT EXISTS revisions (
	id TEXT PRIMARY KEY,
	memory_id TEXT NOT NULL,
	parent_id TEXT,
	scope TEXT NOT NULL,
	kind TEXT,
	title TEXT,
	content TEXT NOT NULL,
	evidence_refs TEXT,
	status TEXT NOT NULL,
	valid_from TEXT,
	invalid_at TEXT,
	created_at TEXT
);
CREATE INDEX IF NOT EXISTS revisions_memory_status ON revisions(memory_id, status);
CREATE INDEX IF NOT EXISTS revisions_scope_status ON revisions(scope, status);
CREATE INDEX IF NOT EXISTS revisions_parent ON revisions(parent_id);

CREATE TABLE IF NOT EXISTS anchors (
	id TEXT PRIMARY KEY,
	revision_id TEXT NOT NULL,
	memory_id TEXT NOT NULL,
	scope TEXT NOT NULL,
	anchor_type TEXT,
	signature TEXT NOT NULL,
	files_json TEXT,
	weight REAL DEFAULT 1.0,
	created_at TEXT
);
CREATE INDEX IF NOT EXISTS anchors_memory ON anchors(memory_id);
CREATE INDEX IF NOT EXISTS anchors_scope ON anchors(scope);

CREATE VIRTUAL TABLE IF NOT EXISTS anchors_fts USING fts5(
	anchor_id UNINDEXED,
	memory_id UNINDEXED,
	scope,
	signature,
	files_json,
	tokenize = 'unicode61'
);

CREATE TABLE IF NOT EXISTS watermarks (
	job_id TEXT NOT NULL,
	key TEXT NOT NULL,
	cursor_ts TEXT,
	cursor_offset INTEGER DEFAULT 0,
	prefix_fingerprint TEXT,
	status TEXT NOT NULL,
	retry_count INTEGER DEFAULT 0,
	last_error TEXT,
	updated_at TEXT,
	PRIMARY KEY(job_id, key)
);

CREATE TABLE IF NOT EXISTS watchers (
	id TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	scope TEXT,
	name TEXT,
	spec_json TEXT NOT NULL,
	state_json TEXT,
	enabled INTEGER DEFAULT 1,
	once INTEGER DEFAULT 0,
	cooldown_sec INTEGER DEFAULT 0,
	last_fired_at TEXT,
	created_at TEXT
);

CREATE TABLE IF NOT EXISTS inbox (
	id TEXT PRIMARY KEY,
	source TEXT,
	scope TEXT,
	title TEXT NOT NULL,
	body TEXT,
	payload_json TEXT,
	status TEXT NOT NULL,
	created_at TEXT,
	acked_at TEXT
);
CREATE INDEX IF NOT EXISTS inbox_status_created ON inbox(status, created_at);

CREATE TABLE IF NOT EXISTS file_ownership (
	path TEXT PRIMARY KEY,
	sha256 TEXT NOT NULL,
	created_by TEXT NOT NULL,
	created_at TEXT,
	updated_at TEXT
);

CREATE TABLE IF NOT EXISTS hook_windows (
	session_id TEXT NOT NULL,
	scope TEXT NOT NULL DEFAULT '',
	tool_count INTEGER DEFAULT 0,
	error_count INTEGER DEFAULT 0,
	recent_files_json TEXT,
	recent_errors_json TEXT,
	last_injected_json TEXT,
	topic_routed INTEGER DEFAULT 0,
	injected_topics_json TEXT,
	topic_claim_owner TEXT DEFAULT '',
	topic_claim_event_id TEXT DEFAULT '',
	topic_claim_expires_at TEXT DEFAULT '',
	updated_at TEXT,
	PRIMARY KEY(session_id, scope)
);

CREATE TABLE IF NOT EXISTS hook_event_cache (
	session_id TEXT NOT NULL,
	event_kind TEXT NOT NULL,
	event_id TEXT NOT NULL,
	response_json TEXT NOT NULL,
	created_at TEXT NOT NULL,
	PRIMARY KEY(session_id, event_kind, event_id)
);
`

func (s *Store) migrate() error {
	ctx := context.Background()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	// Use BEGIN IMMEDIATE so concurrent processes opening an older database
	// honor busy_timeout instead of failing immediately on a DEFERRED->write
	// lock upgrade with SQLITE_BUSY.
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(ctx, "ROLLBACK")
		}
	}()
	if _, err := conn.ExecContext(ctx, storeSchema); err != nil {
		return err
	}
	if err := ensureColumnConn(ctx, conn, "hook_windows", "topic_routed", "INTEGER DEFAULT 0"); err != nil {
		return err
	}
	if err := ensureColumnConn(ctx, conn, "hook_windows", "injected_topics_json", "TEXT"); err != nil {
		return err
	}
	if err := ensureColumnConn(ctx, conn, "hook_windows", "topic_claim_owner", "TEXT DEFAULT ''"); err != nil {
		return err
	}
	if err := ensureColumnConn(ctx, conn, "hook_windows", "topic_claim_event_id", "TEXT DEFAULT ''"); err != nil {
		return err
	}
	if err := ensureColumnConn(ctx, conn, "hook_windows", "topic_claim_expires_at", "TEXT DEFAULT ''"); err != nil {
		return err
	}
	if err := migrateHookWindowsCompositePKConn(ctx, conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return err
	}
	committed = true
	return nil
}

func migrateHookWindowsCompositePKConn(ctx context.Context, conn *sql.Conn) error {
	pkCols, err := tablePrimaryKeyColumnsConn(ctx, conn, "hook_windows")
	if err != nil {
		return err
	}
	if slices.Equal(pkCols, []string{"session_id", "scope"}) {
		return nil
	}
	const migrationSQL = `
CREATE TABLE hook_windows_v2 (
	session_id TEXT NOT NULL,
	scope TEXT NOT NULL DEFAULT '',
	tool_count INTEGER DEFAULT 0,
	error_count INTEGER DEFAULT 0,
	recent_files_json TEXT,
	recent_errors_json TEXT,
	last_injected_json TEXT,
	topic_routed INTEGER DEFAULT 0,
	injected_topics_json TEXT,
	topic_claim_owner TEXT DEFAULT '',
	topic_claim_event_id TEXT DEFAULT '',
	topic_claim_expires_at TEXT DEFAULT '',
	updated_at TEXT,
	PRIMARY KEY(session_id, scope)
);
INSERT OR REPLACE INTO hook_windows_v2 (
	session_id, scope, tool_count, error_count, recent_files_json, recent_errors_json,
	last_injected_json, topic_routed, injected_topics_json,
	topic_claim_owner, topic_claim_event_id, topic_claim_expires_at, updated_at
)
SELECT
	session_id,
	TRIM(COALESCE(scope, '')),
	COALESCE(tool_count, 0),
	COALESCE(error_count, 0),
	recent_files_json,
	recent_errors_json,
	last_injected_json,
	COALESCE(topic_routed, 0),
	injected_topics_json,
	COALESCE(topic_claim_owner, ''),
	COALESCE(topic_claim_event_id, ''),
	COALESCE(topic_claim_expires_at, ''),
	updated_at
FROM hook_windows;
DROP TABLE hook_windows;
ALTER TABLE hook_windows_v2 RENAME TO hook_windows;
`
	_, err = conn.ExecContext(ctx, migrationSQL)
	return err
}

func tablePrimaryKeyColumnsConn(ctx context.Context, conn *sql.Conn, table string) ([]string, error) {
	rows, err := conn.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	type pkCol struct {
		pos  int
		name string
	}
	var cols []pkCol
	for rows.Next() {
		var cid int
		var name, colType string
		var notNull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return nil, err
		}
		if pk > 0 {
			cols = append(cols, pkCol{pos: pk, name: name})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(cols, func(a, b pkCol) int { return a.pos - b.pos })
	out := make([]string, 0, len(cols))
	for _, c := range cols {
		out = append(out, c.name)
	}
	return out, nil
}

func ensureColumnConn(ctx context.Context, conn *sql.Conn, table, column, definition string) error {
	has, err := tableHasColumnConn(ctx, conn, table, column)
	if err != nil {
		return err
	}
	if has {
		return nil
	}
	if _, err := conn.ExecContext(ctx, "ALTER TABLE "+table+" ADD COLUMN "+column+" "+definition); err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "duplicate column name") {
			if ok, checkErr := tableHasColumnConn(ctx, conn, table, column); checkErr == nil && ok {
				return nil
			}
		}
		return err
	}
	return nil
}

func tableHasColumnConn(ctx context.Context, conn *sql.Conn, table, column string) (bool, error) {
	rows, err := conn.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	return scanTableHasColumn(rows, column)
}

func scanTableHasColumn(rows *sql.Rows, column string) (bool, error) {
	for rows.Next() {
		var cid int
		var name, colType string
		var notNull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

// RebuildAnchorsFTS recreates the search index from the anchors table, so the
// index is never a second source of truth: a schema change or a suspected
// drift is repaired by rebuilding.
func (s *Store) RebuildAnchorsFTS() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`DELETE FROM anchors_fts`); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO anchors_fts (anchor_id, memory_id, scope, signature, files_json)
		SELECT id, memory_id, scope, signature, COALESCE(files_json, '') FROM anchors`); err != nil {
		return err
	}
	return tx.Commit()
}

// AnchorHit is one match with its BM25 score, negative: the smaller, the
// better, as FTS5 returns it.
type AnchorHit struct {
	AnchorID string
	MemoryID string
	Scope    string
	Rank     float64
}

// SearchAnchorsFTS matches anchors in scope, best first. The query is split
// into words and each is quoted, so punctuation and FTS5 operators in a file
// path or error message are data, not syntax.
func (s *Store) SearchAnchorsFTS(scope, query string, limit int) ([]AnchorHit, error) {
	return s.searchAnchorsFTS(scope, "", query, limit, false, false)
}

// SearchLiveAnchorsFTS matches anchors in searchScope whose targets can still
// resolve under the caller's scope semantics, preventing dead anchors from
// exhausting LIMIT before live anchors are reached.
func (s *Store) SearchLiveAnchorsFTS(searchScope, callerScope, query string, limit int, allowCrossScope bool) ([]AnchorHit, error) {
	return s.searchAnchorsFTS(searchScope, callerScope, query, limit, true, allowCrossScope)
}

func (s *Store) searchAnchorsFTS(searchScope, callerScope, query string, limit int, liveOnly, allowCrossScope bool) ([]AnchorHit, error) {
	match := ftsQuery(query)
	if match == "" {
		return nil, nil
	}
	if limit <= 0 {
		limit = 20
	} else if limit > 200 {
		limit = 200
	}
	args := []any{match, searchScope, searchScope}
	sqlText := `SELECT anchors_fts.anchor_id, anchors_fts.memory_id, anchors_fts.scope, bm25(anchors_fts) AS rank
		FROM anchors_fts`
	where := `WHERE anchors_fts MATCH ? AND (? = '' OR anchors_fts.scope = ?)`
	if liveOnly {
		liveCond, liveArgs := liveAnchorSQLPredicate("a", callerScope, allowCrossScope)
		sqlText += ` JOIN anchors a ON a.id = anchors_fts.anchor_id`
		where += ` AND ` + liveCond
		args = append(args, liveArgs...)
	}
	args = append(args, limit)
	rows, err := s.db.Query(sqlText+` `+where+` ORDER BY rank LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var hits []AnchorHit
	for rows.Next() {
		var hit AnchorHit
		if err := rows.Scan(&hit.AnchorID, &hit.MemoryID, &hit.Scope, &hit.Rank); err != nil {
			return nil, err
		}
		hits = append(hits, hit)
	}
	return hits, rows.Err()
}

// liveAnchorSQLPredicate returns a SQL condition (and its bound arguments)
// filtering out dead anchors whose target revision is invalidated/archived or
// superseded without any uniquely resolvable active successor, so dead or
// ambiguous-fork anchors cannot exhaust FTS or LIKE LIMIT slots and starve live
// anchors ranked behind them.
func liveAnchorSQLPredicate(alias, callerScope string, allowCrossScope bool) (string, []any) {
	if allowCrossScope {
		cond := `(
			EXISTS (SELECT 1 FROM revisions r WHERE r.memory_id = ` + alias + `.memory_id AND r.status = 'active' AND r.scope IN (?, ?))
			OR EXISTS (SELECT 1 FROM revisions r WHERE r.id = ` + alias + `.revision_id AND r.status NOT IN ('invalidated', 'archived', 'superseded'))
			OR (
				WITH RECURSIVE chain(id, status) AS (
					SELECT id, status FROM revisions WHERE parent_id = ` + alias + `.revision_id
					UNION
					SELECT r.id, r.status FROM revisions r JOIN chain c ON r.parent_id = c.id
				)
				SELECT COUNT(*) FROM chain WHERE status = 'active'
			) = 1
		)`
		return cond, []any{callerScope, memoryGlobalScope}
	}
	cond := `(
		EXISTS (SELECT 1 FROM revisions r WHERE r.memory_id = ` + alias + `.memory_id AND r.status = 'active' AND r.scope IN (?, ?))
		OR EXISTS (SELECT 1 FROM revisions r WHERE r.id = ` + alias + `.revision_id AND r.status NOT IN ('invalidated', 'archived', 'superseded') AND r.scope IN (?, ?))
	)`
	return cond, []any{callerScope, memoryGlobalScope, callerScope, memoryGlobalScope}
}

// ftsQuery turns free text into a MATCH expression of quoted words: every word
// must appear, which keeps a noisy anchor from matching on one shared word.
// Punctuation separates words, so a path or an FTS5 operator inside an error
// message is data, not syntax.
func ftsQuery(query string) string {
	words := strings.FieldsFunc(query, func(r rune) bool {
		return r != '_' && (r < '0' || r > '9') &&
			(r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && r <= 0x7f
	})
	var quoted []string
	for _, word := range words {
		word = strings.TrimSpace(strings.ReplaceAll(word, `"`, ""))
		if word == "" {
			continue
		}
		quoted = append(quoted, `"`+word+`"`)
	}
	if len(quoted) == 0 {
		return ""
	}
	return strings.Join(quoted, " AND ")
}

// SafeFS writes inside an allowlist of roots and deletes only files Control
// created and nobody edited since: the memory directory may sit in a user's
// own repository, where a mistaken delete of a hand-written file is the
// expensive failure.
type SafeFS struct {
	roots []string
	store *Store
	now   func() time.Time
}

// newSafeFS binds the roots and the ownership store. Roots are resolved once,
// so a symlinked home directory does not make every path look like an escape.
func newSafeFS(store *Store, roots ...string) (*SafeFS, error) {
	resolved := make([]string, 0, len(roots))
	for _, root := range roots {
		absolute, err := filepath.Abs(root)
		if err != nil {
			return nil, err
		}
		if real, err := filepath.EvalSymlinks(absolute); err == nil {
			absolute = real
		}
		resolved = append(resolved, filepath.Clean(absolute))
	}
	return &SafeFS{roots: resolved, store: store, now: time.Now}, nil
}

var (
	errOutsideRoots = errors.New("路径不在允许写入的目录内")
	errNotOwned     = errors.New("拒绝删除：这个文件不是 Control 创建的")
	errModified     = errors.New("拒绝删除：文件在 Control 写入之后被手工修改过")
	errNotRegular   = errors.New("拒绝删除：不是普通文件")
	errSymlinkPath  = errors.New("拒绝通过符号链接操作受限目录或文件")
)

// resolve checks that path stays inside one of the roots, following symlinks
// of the deepest existing ancestor so a link cannot point outside. It returns
// the resolved path.
func (f *SafeFS) resolve(path string, mustExist bool) (string, error) {
	if strings.TrimSpace(path) == "" || strings.ContainsRune(path, 0) {
		return "", errOutsideRoots
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	absolute = filepath.Clean(absolute)
	resolved, err := evalExistingPrefix(absolute)
	if err != nil {
		return "", err
	}
	if !f.contains(resolved) {
		return "", errOutsideRoots
	}
	if mustExist {
		if _, err := os.Lstat(resolved); err != nil {
			return "", err
		}
	}
	return resolved, nil
}

// contains reports whether the resolved path is inside a root, comparing
// whole path segments so /a/bc is not inside /a/b.
func (f *SafeFS) contains(path string) bool {
	for _, root := range f.roots {
		if path == root {
			return true
		}
		if strings.HasPrefix(path, root+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

// evalExistingPrefix resolves the symlinks of the longest existing prefix and
// re-appends the rest, so a path that does not exist yet is still checked.
func evalExistingPrefix(path string) (string, error) {
	var tail []string
	current := path
	for {
		if real, err := filepath.EvalSymlinks(current); err == nil {
			slices.Reverse(tail)
			return filepath.Join(append([]string{real}, tail...)...), nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(current)
		if parent == current {
			return path, nil
		}
		tail = append(tail, filepath.Base(current))
		current = parent
	}
}

// ownedHash is the hash recorded when Control wrote path. The path is resolved
// the same way as on the write, so another spelling of it still matches.
func (f *SafeFS) ownedHash(path string) (string, bool, error) {
	if f.store == nil {
		return "", false, nil
	}
	target, err := f.resolve(path, false)
	if err != nil {
		return "", false, err
	}
	var sha string
	err = f.store.db.QueryRow(`SELECT sha256 FROM file_ownership WHERE path = ?`, target).Scan(&sha)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return sha, true, nil
}

// WriteMarkdown writes content at path atomically and records the new hash as
// Control's own. Writing over a file the user changed is allowed: the memory
// projection is Control's to refresh, and the record follows the bytes it
// wrote.
func (f *SafeFS) WriteMarkdown(path, content, owner string) error {
	target, err := f.resolve(path, false)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return err
	}
	data := []byte(content)
	if err := atomicWrite(target, data); err != nil {
		return err
	}
	if f.store == nil {
		return nil
	}
	sum := hashOf(data)
	now := f.now().UTC().Format(time.RFC3339)
	_, err = f.store.db.Exec(`INSERT INTO file_ownership (path, sha256, created_by, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(path) DO UPDATE SET sha256 = excluded.sha256, updated_at = excluded.updated_at`,
		target, sum, owner, now, now)
	return err
}

// DeleteFile removes a file Control created and nobody has edited since. An
// empty file is always removable: it carries nothing a user meant to keep.
func (f *SafeFS) DeleteFile(path string) error {
	target, err := f.resolve(path, true)
	if err != nil {
		return err
	}
	info, err := os.Stat(target)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errNotRegular
	}
	if info.Size() == 0 {
		return os.Remove(target)
	}
	data, err := os.ReadFile(target)
	if err != nil {
		return err
	}
	sum := hashOf(data)
	recorded, owned, err := f.ownedHash(target)
	if err != nil {
		return err
	}
	if !owned {
		return errNotOwned
	}
	if recorded != sum {
		return errModified
	}
	return os.Remove(target)
}

// resolveScopedDir verifies that relDir beneath baseRoot has no symlinked
// components and stays inside SafeFS roots. This prevents a symlinked
// core/topics or core/topics/archive directory from redirecting writes or
// deletes onto append-only source directories such as summaries/ or daily/.
func resolveNoSymlinkDir(baseRoot, relDir string) (string, error) {
	absRoot, err := filepath.Abs(baseRoot)
	if err != nil {
		return "", err
	}
	if realRoot, err := filepath.EvalSymlinks(absRoot); err == nil {
		absRoot = realRoot
	}
	absRoot = filepath.Clean(absRoot)
	current := absRoot
	for _, seg := range strings.Split(filepath.ToSlash(strings.Trim(relDir, "/")), "/") {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			return "", errOutsideRoots
		}
		current = filepath.Join(current, seg)
		info, err := os.Lstat(current)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", errSymlinkPath
		}
		if !info.IsDir() {
			return "", fmt.Errorf("受限路径不是目录：%s", current)
		}
	}
	return current, nil
}

// VerifyScopedRegularFile checks that fileName is a direct regular (non-symlink)
// file inside baseRoot/relDir and stays inside SafeFS roots.
func (f *SafeFS) VerifyScopedRegularFile(baseRoot, relDir, fileName string) (string, error) {
	if fileName == "" || fileName == "." || fileName == ".." || strings.ContainsAny(fileName, `/\`) {
		return "", errOutsideRoots
	}
	dir, err := resolveNoSymlinkDir(baseRoot, relDir)
	if err != nil {
		return "", err
	}
	if f != nil {
		resolvedDir, err := f.resolve(dir, true)
		if err != nil {
			return "", err
		}
		if resolvedDir != dir {
			return "", errSymlinkPath
		}
	}
	target := filepath.Join(dir, fileName)
	info, err := os.Lstat(target)
	if err != nil {
		return "", err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", errSymlinkPath
	}
	if !info.Mode().IsRegular() {
		return "", errNotRegular
	}
	if f != nil {
		resolved, err := f.resolve(target, true)
		if err != nil {
			return "", err
		}
		if resolved != target {
			return "", errSymlinkPath
		}
	}
	return target, nil
}

// WriteScopedMarkdown writes a regular file directly inside baseRoot/relDir,
// refusing symlinked directories or symlinked destination files.
func (f *SafeFS) WriteScopedMarkdown(baseRoot, relDir, fileName, content, owner string) error {
	if fileName == "" || fileName == "." || fileName == ".." || strings.ContainsAny(fileName, `/\`) {
		return errOutsideRoots
	}
	dir, err := resolveNoSymlinkDir(baseRoot, relDir)
	if err != nil {
		return err
	}
	if f != nil {
		if _, err := f.resolve(dir, false); err != nil {
			return err
		}
	}
	target := filepath.Join(dir, fileName)
	if info, err := os.Lstat(target); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return errSymlinkPath
		}
		if !info.Mode().IsRegular() {
			return errNotRegular
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if f != nil {
		return f.WriteMarkdown(target, content, owner)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	return atomicWrite(target, []byte(content))
}

// RemoveScopedRegularFile removes a verified direct regular file inside
// baseRoot/relDir (never following symlinks to other files in memory root) and
// cleans up its file_ownership entry.
func (f *SafeFS) RemoveScopedRegularFile(baseRoot, relDir, fileName string) error {
	target, err := f.VerifyScopedRegularFile(baseRoot, relDir, fileName)
	if err != nil {
		return err
	}
	if err := os.Remove(target); err != nil {
		return err
	}
	if f != nil && f.store != nil {
		_, _ = f.store.db.Exec(`DELETE FROM file_ownership WHERE path = ?`, target)
	}
	return nil
}

func hashOf(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// storePath is the database file inside the application's data root.
func storePath(root string) string {
	return filepath.Join(root, defaultDBFilename)
}

// openMemory prepares the Markdown layout and the store for one root.
func openMemory(memRoot, dbPath string) (*Store, *SafeFS, error) {
	if err := ensureMemoryDirs(memRoot); err != nil {
		return nil, nil, err
	}
	store, err := openStore(dbPath)
	if err != nil {
		return nil, nil, fmt.Errorf("打开记忆数据库：%w", err)
	}
	files, err := newSafeFS(store, memRoot)
	if err != nil {
		_ = store.close()
		return nil, nil, err
	}
	return store, files, nil
}
