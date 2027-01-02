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

// Markdown is the memory source. SQLite tracks evidence, cursors, ownership,
// and per-session delivery state.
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
	for _, dir := range []string{"daily", "summaries", "core/topics"} {
		path := filepath.Join(root, dir)
		if err := os.MkdirAll(path, 0700); err != nil {
			return err
		}
	}
	return nil
}

// Store is the open memory.db.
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
	if err := store.initSchema(); err != nil {
		return nil, errors.Join(err, db.Close())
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

CREATE TABLE IF NOT EXISTS file_ownership (
	path TEXT PRIMARY KEY,
	sha256 TEXT NOT NULL,
	created_by TEXT NOT NULL,
	created_at TEXT,
	updated_at TEXT
);

CREATE TABLE IF NOT EXISTS route_state (
	session_id TEXT NOT NULL PRIMARY KEY,
	scope TEXT NOT NULL,
	injected_json TEXT NOT NULL,
	last_prompt_hash TEXT NOT NULL,
	degraded_noticed INTEGER NOT NULL,
	skipped INTEGER NOT NULL DEFAULT 0,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS route_events (
 session_id TEXT NOT NULL REFERENCES route_state(session_id) ON DELETE CASCADE,
 scope TEXT NOT NULL,
 event_id TEXT NOT NULL,
 result_json TEXT NOT NULL,
 PRIMARY KEY (session_id, scope, event_id)
);
`

func (s *Store) initSchema() (err error) {
	ctx := context.Background()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	// Use BEGIN IMMEDIATE so concurrent processes opening an older database
	// honor busy_timeout instead of failing immediately on a DEFERRED->write
	// lock upgrade with SQLITE_BUSY.
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			_, rollbackErr := conn.ExecContext(ctx, "ROLLBACK")
			err = errors.Join(err, rollbackErr)
		}
	}()
	var legacy int
	if err := conn.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name NOT IN
		('events', 'watermarks', 'file_ownership', 'route_state', 'route_events') AND name NOT GLOB 'sqlite_*'
	)`).Scan(&legacy); err != nil {
		return err
	}
	if legacy != 0 {
		return errors.New("记忆数据库使用旧结构，请先移走 memory.db 并保留原有 Markdown 目录")
	}
	if _, err := conn.ExecContext(ctx, storeSchema); err != nil {
		return err
	}
	if err := migrateLastRouteResult(ctx, conn); err != nil {
		return fmt.Errorf("迁移会话路由回执: %w", err)
	}
	if err := migrateRouteStateSkipped(ctx, conn); err != nil {
		return fmt.Errorf("迁移会话跳过列: %w", err)
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return err
	}
	committed = true
	return nil
}

// migrateLastRouteResult runs inside the schema transaction. Use the scope from
// the saved result because later session-start hooks can update route_state.scope.
func migrateLastRouteResult(ctx context.Context, conn *sql.Conn) error {
	var legacy bool
	if err := conn.QueryRowContext(ctx, `SELECT EXISTS (
   SELECT 1 FROM pragma_table_info('route_state') WHERE name = 'last_event_id'
 )`).Scan(&legacy); err != nil || !legacy {
		return err
	}
	// Removing the old fields in the same transaction keeps a receipt that was
	// acknowledged and pruned from being restored on the next open.
	_, err := conn.ExecContext(ctx, `
  INSERT INTO route_events (session_id, scope, event_id, result_json)
  SELECT session_id, json_extract(last_result_json, '$.scope'), last_event_id, last_result_json
  FROM route_state WHERE last_event_id <> ''
  ON CONFLICT(session_id, scope, event_id) DO NOTHING;
  ALTER TABLE route_state DROP COLUMN last_event_id;
  ALTER TABLE route_state DROP COLUMN last_result_json;
 `)
	return err
}

// migrateRouteStateSkipped adds the sticky subagent-skip column to databases
// created before the column existed. It is idempotent inside initSchema's
// transaction.
func migrateRouteStateSkipped(ctx context.Context, conn *sql.Conn) error {
	var exists bool
	if err := conn.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM pragma_table_info('route_state') WHERE name = 'skipped'
	)`).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return nil
	}
	_, err := conn.ExecContext(ctx, `ALTER TABLE route_state ADD COLUMN skipped INTEGER NOT NULL DEFAULT 0`)
	return err
}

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
	errNotOwned     = errors.New("拒绝删除：这个文件不是 Dura 创建的")
	errModified     = errors.New("拒绝删除：文件在 Dura 写入之后被手工修改过")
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

// ownedHash is the hash recorded when Dura wrote path. The path is resolved
// the same way as on the write, so another spelling of it still matches.
func (f *SafeFS) ownedHash(path string) (string, bool, error) {
	return f.ownedHashContext(context.Background(), path)
}

func (f *SafeFS) ownedHashContext(ctx context.Context, path string) (string, bool, error) {
	if f.store == nil {
		return "", false, nil
	}
	ctx = contextOrBackground(ctx)
	target, err := f.resolve(path, false)
	if err != nil {
		return "", false, err
	}
	var sha string
	err = f.store.db.QueryRowContext(ctx, `SELECT sha256 FROM file_ownership WHERE path = ?`, target).Scan(&sha)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return sha, true, nil
}

// WriteMarkdown writes content at path atomically and records the new hash as
// Dura's own. Writing over a file the user changed is allowed: the memory
// projection is Dura's to refresh, and the record follows the bytes it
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

// WriteMarkdownIfChanged skips rewriting path when the on-disk bytes already
// match content AND file_ownership records the same SHA-256. It returns
// written=true only when it actually rewrote the file and refreshed ownership.
func (f *SafeFS) WriteMarkdownIfChanged(ctx context.Context, path, content, owner string) (bool, error) {
	ctx = contextOrBackground(ctx)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	target, err := f.resolve(path, false)
	if err != nil {
		return false, err
	}
	data := []byte(content)
	sum := hashOf(data)
	if f.store != nil {
		info, statErr := os.Stat(target)
		switch {
		case statErr == nil && info.Mode().IsRegular():
			existing, readErr := os.ReadFile(target)
			if readErr != nil {
				return false, readErr
			}
			if string(existing) == content {
				recorded, owned, ownErr := f.ownedHashContext(ctx, target)
				if ownErr != nil {
					return false, ownErr
				}
				if owned && recorded == sum {
					return false, nil
				}
			}
		case errors.Is(statErr, os.ErrNotExist):
			// New file: fall through to atomic write.
		case statErr != nil:
			return false, statErr
		}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return false, err
	}
	if err := atomicWrite(target, data); err != nil {
		return false, err
	}
	if f.store == nil {
		return true, nil
	}
	now := f.now().UTC().Format(time.RFC3339)
	if _, err := f.store.db.ExecContext(ctx, `INSERT INTO file_ownership (path, sha256, created_by, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(path) DO UPDATE SET sha256 = excluded.sha256, updated_at = excluded.updated_at`,
		target, sum, owner, now, now); err != nil {
		return false, err
	}
	return true, nil
}

// DeleteFile removes a file Dura created and nobody has edited since. An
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

// WriteScopedMarkdownIfChanged is WriteScopedMarkdown plus the SHA-256 no-op
// diff skip from WriteMarkdownIfChanged.
func (f *SafeFS) WriteScopedMarkdownIfChanged(ctx context.Context, baseRoot, relDir, fileName, content, owner string) (bool, error) {
	ctx = contextOrBackground(ctx)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if fileName == "" || fileName == "." || fileName == ".." || strings.ContainsAny(fileName, `/\`) {
		return false, errOutsideRoots
	}
	dir, err := resolveNoSymlinkDir(baseRoot, relDir)
	if err != nil {
		return false, err
	}
	if f != nil {
		if _, err := f.resolve(dir, false); err != nil {
			return false, err
		}
	}
	target := filepath.Join(dir, fileName)
	if info, err := os.Lstat(target); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return false, errSymlinkPath
		}
		if !info.Mode().IsRegular() {
			return false, errNotRegular
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if f != nil {
		return f.WriteMarkdownIfChanged(ctx, target, content, owner)
	}
	if existing, err := os.ReadFile(target); err == nil && string(existing) == content {
		return false, nil
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return false, err
	}
	if err := atomicWrite(target, []byte(content)); err != nil {
		return false, err
	}
	return true, nil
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
		return nil, nil, errors.Join(err, store.close())
	}
	return store, files, nil
}
