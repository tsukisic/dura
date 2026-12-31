package memory

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"
)

const (
	piRoamAgentName             = "pi-roam"
	piRoamWorkerKeyPrefix       = piRoamAgentName + "/worker/"
	piRoamStatusBaselinePending = "baseline_pending"
	piRoamThisDeviceKind        = "pi.environments.this-device"
)

// piRoamWatermarkState is persisted in watermarks.prefix_fingerprint alongside
// watermarks.cursor_offset (= LastEntryID) for Pi Roam Durable SQLite sessions.
type piRoamWatermarkState struct {
	CommitSeq     int64 `json:"commitSeq"`
	LastEntryID   int64 `json:"lastEntryId"`
	ActiveResetID int64 `json:"activeResetId,omitempty"`
}

func encodePiRoamWatermark(st piRoamWatermarkState) string {
	raw, _ := json.Marshal(st)
	return string(raw)
}

func decodePiRoamWatermark(raw string) (piRoamWatermarkState, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || !strings.HasPrefix(raw, "{") {
		return piRoamWatermarkState{}, false
	}
	var st piRoamWatermarkState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return piRoamWatermarkState{}, false
	}
	return st, true
}

func defaultPiRoamRoot(home string) string {
	if runtime.GOOS == "darwin" {
		return filepath.Join(home, "Library", "Application Support", "Pi", "pis")
	}
	if xdg := strings.TrimSpace(os.Getenv("XDG_DATA_HOME")); xdg != "" {
		return filepath.Join(xdg, "pi", "pis")
	}
	return filepath.Join(home, ".local", "share", "pi", "pis")
}

// piRoamSessionID mirrors pi-roam-dura-memory's session_id derivation so
// hook route_state rows and background write-back scans share one exact ID,
// including post-reset `-r<resetEntryID>` logical sessions.
func piRoamSessionID(workerID string, convID, resetID int64) string {
	base := workerID
	if convID != 1 {
		base = fmt.Sprintf("%s-c%d", workerID, convID)
	}
	if resetID > 0 {
		return fmt.Sprintf("%s-r%d", base, resetID)
	}
	return base
}

func piRoamWorkerWatermarkKey(workerID string) string {
	return piRoamWorkerKeyPrefix + workerID
}

func piRoamConvWatermarkKey(workerID string, convID int64) string {
	return piRoamAgentName + "/" + piRoamSessionID(workerID, convID, 0)
}

func piRoamWorkerID(storePath string) string {
	dir := filepath.Base(filepath.Dir(storePath))
	if dir != "" && dir != "." && dir != string(filepath.Separator) {
		return dir
	}
	return strings.TrimSuffix(filepath.Base(storePath), ".sqlite")
}

// discoverPiRoamSources enumerates Pi Roam worker SQLite stores under any of:
//  1. a `pis` parent directory (`<root>/<instance>/workers/<session>/store.sqlite`),
//  2. an individual instance directory (`<root>/workers/<session>/store.sqlite`),
//  3. a `workers` directory directly (`<root>/<session>/store.sqlite`).
func discoverPiRoamSources(roots []string) []sessionSource {
	seen := make(map[string]struct{})
	var sources []sessionSource
	addWorkersDir := func(workersDir, serverDB string) {
		entries, err := os.ReadDir(workersDir)
		if err != nil {
			return
		}
		for _, entry := range entries {
			if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
				continue
			}
			storePath := filepath.Join(workersDir, entry.Name(), "store.sqlite")
			info, err := os.Stat(storePath)
			if err != nil || !info.Mode().IsRegular() {
				continue
			}
			clean := filepath.Clean(storePath)
			if _, ok := seen[clean]; ok {
				continue
			}
			seen[clean] = struct{}{}
			sources = append(sources, sessionSource{
				Agent: piRoamAgentName,
				Path:  clean,
				Meta:  serverDB,
			})
		}
	}

	for _, root := range roots {
		info, err := os.Stat(root)
		if err != nil || !info.IsDir() {
			continue
		}
		// Case 2: `<root>/workers/<session>/store.sqlite`
		if wInfo, err := os.Stat(filepath.Join(root, "workers")); err == nil && wInfo.IsDir() {
			addWorkersDir(filepath.Join(root, "workers"), filepath.Join(root, "server", "store.sqlite"))
			continue
		}
		// Case 1 & Case 3: iterate immediate child directories.
		children, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		for _, child := range children {
			if !child.IsDir() || strings.HasPrefix(child.Name(), ".") {
				continue
			}
			childDir := filepath.Join(root, child.Name())
			if wInfo, err := os.Stat(filepath.Join(childDir, "workers")); err == nil && wInfo.IsDir() {
				addWorkersDir(filepath.Join(childDir, "workers"), filepath.Join(childDir, "server", "store.sqlite"))
				continue
			}
			storePath := filepath.Join(childDir, "store.sqlite")
			if sInfo, err := os.Stat(storePath); err == nil && sInfo.Mode().IsRegular() {
				clean := filepath.Clean(storePath)
				if _, ok := seen[clean]; ok {
					continue
				}
				seen[clean] = struct{}{}
				serverDB := ""
				if filepath.Base(root) == "workers" {
					serverDB = filepath.Join(filepath.Dir(root), "server", "store.sqlite")
				}
				sources = append(sources, sessionSource{
					Agent: piRoamAgentName,
					Path:  clean,
					Meta:  serverDB,
				})
			}
		}
	}
	return sources
}

type piRoamReadConn struct {
	db         *sql.DB
	tx         *sql.Tx
	resolved   string
	immutable  bool
	beforeSize int64
	beforeMod  time.Time
}

func (c *piRoamReadConn) close() {
	if c == nil {
		return
	}
	if c.tx != nil {
		_ = c.tx.Rollback()
	}
	if c.db != nil {
		_ = c.db.Close()
	}
}

// verifyConsistent guarantees that a closed-store `immutable=1` read did not
// race with a Pi Roam worker waking up and modifying the SQLite file mid-scan.
func (c *piRoamReadConn) verifyConsistent() error {
	if c == nil || !c.immutable {
		return nil
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Stat(c.resolved + suffix); err == nil || !errors.Is(err, os.ErrNotExist) {
			return errors.New("只读扫描期间 Pi Roam SQLite 被唤醒，稍后重试")
		}
	}
	afterInfo, err := os.Stat(c.resolved)
	if err != nil {
		return fmt.Errorf("校验 Pi Roam SQLite 一致性失败：%w", err)
	}
	if afterInfo.Size() != c.beforeSize || !afterInfo.ModTime().Equal(c.beforeMod) {
		return errors.New("只读扫描期间 Pi Roam SQLite 被修改，稍后重试")
	}
	return nil
}

func openSQLiteROTx(ctx context.Context, resolved, rawQuery string) (*sql.DB, *sql.Tx, error) {
	dsn := url.URL{
		Scheme:   "file",
		Path:     filepath.ToSlash(resolved),
		RawQuery: rawQuery,
	}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, nil, err
	}
	db.SetMaxOpenConns(1)
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	var probe int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM sqlite_master LIMIT 1`).Scan(&probe); err != nil && !errors.Is(err, sql.ErrNoRows) {
		_ = tx.Rollback()
		_ = db.Close()
		return nil, nil, err
	}
	return db, tx, nil
}

// openPiRoamSQLiteReadOnly opens a Pi Roam SQLite database strictly read-only
// with query_only=1 and a short busy_timeout so live Pi Roam workers are never
// blocked or modified.
//
// When no journal sidecars (-wal, -shm, -journal) exist on disk (cleanly closed
// parked workers), opens with mode=ro&immutable=1 paired with verifyConsistent()
// so scanning never creates -wal/-shm files in Pi Roam's directories and works
// even on read-only WAL databases. When a live writer holds -wal/-shm/-journal,
// uses standard mode=ro to read uncheckpointed WAL frames safely via MVCC.
func openPiRoamSQLiteReadOnly(ctx context.Context, path string) (*piRoamReadConn, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		resolved, err = filepath.Abs(path)
		if err != nil {
			return nil, err
		}
	}
	_, walErr := os.Stat(resolved + "-wal")
	_, shmErr := os.Stat(resolved + "-shm")
	_, journalErr := os.Stat(resolved + "-journal")
	noSidecars := errors.Is(walErr, os.ErrNotExist) &&
		errors.Is(shmErr, os.ErrNotExist) &&
		errors.Is(journalErr, os.ErrNotExist)

	if noSidecars {
		if beforeInfo, statErr := os.Stat(resolved); statErr == nil && beforeInfo.Mode().IsRegular() {
			if immDB, immTx, immErr := openSQLiteROTx(ctx, resolved, "mode=ro&immutable=1&_pragma=query_only%281%29"); immErr == nil {
				return &piRoamReadConn{
					db:         immDB,
					tx:         immTx,
					resolved:   resolved,
					immutable:  true,
					beforeSize: beforeInfo.Size(),
					beforeMod:  beforeInfo.ModTime(),
				}, nil
			}
		}
	}

	db, tx, err := openSQLiteROTx(ctx, resolved, "mode=ro&_pragma=query_only%281%29&_pragma=busy_timeout%28200%29")
	if err != nil {
		return nil, err
	}
	return &piRoamReadConn{db: db, tx: tx, resolved: resolved}, nil
}

func piRoamTableExists(ctx context.Context, tx *sql.Tx, name string) (bool, error) {
	var exists int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?`, name).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

type piRoamLocation struct {
	Machine string
	Folder  string
}

// piRoamServerMeta caches per-session workspace locations, local machine IDs,
// and subagent flags read from `<piDir>/server/store.sqlite`.
type piRoamServerMeta struct {
	localMachines map[string]bool
	agentLoc      map[string]piRoamLocation // session -> location
	convLoc       map[string]piRoamLocation // session/convKey -> location
	settingsSet   map[string]piRoamLocation // session/convKey -> location (empty when explicitly cleared to null)
	subagents     map[string]bool           // session/convKey -> true
}

type piRoamServerMetaResult struct {
	meta *piRoamServerMeta
	err  error
}

func emptyPiRoamServerMeta() *piRoamServerMeta {
	return &piRoamServerMeta{
		localMachines: make(map[string]bool),
		agentLoc:      make(map[string]piRoamLocation),
		convLoc:       make(map[string]piRoamLocation),
		settingsSet:   make(map[string]piRoamLocation),
		subagents:     make(map[string]bool),
	}
}

func (m *piRoamServerMeta) isSubagent(workerID, convKey string) bool {
	if m == nil {
		return false
	}
	return m.subagents[workerID+"/"+convKey]
}

func (m *piRoamServerMeta) locationFor(workerID, convKey string) (piRoamLocation, bool) {
	if m == nil {
		return piRoamLocation{}, false
	}
	k := workerID + "/" + convKey
	if loc, ok := m.settingsSet[k]; ok {
		if loc.Folder == "" && loc.Machine == "" {
			return piRoamLocation{}, false
		}
		return loc, true
	}
	if loc, ok := m.convLoc[k]; ok && (loc.Folder != "" || loc.Machine != "") {
		return loc, true
	}
	if loc, ok := m.agentLoc[workerID]; ok && (loc.Folder != "" || loc.Machine != "") {
		return loc, true
	}
	return piRoamLocation{}, false
}

func (m *piRoamServerMeta) isLocalMachine(machine string) bool {
	machine = strings.TrimSpace(machine)
	if machine == "" {
		return true
	}
	if m != nil && len(m.localMachines) > 0 {
		return m.localMachines[machine]
	}
	return machine == "this-device"
}

func parsePiRoamLocation(raw string) (piRoamLocation, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "null" {
		return piRoamLocation{}, false
	}
	var loc struct {
		Machine string `json:"machine"`
		Folder  string `json:"folder"`
	}
	if json.Unmarshal([]byte(raw), &loc) != nil {
		return piRoamLocation{}, false
	}
	return piRoamLocation{
		Machine: strings.TrimSpace(loc.Machine),
		Folder:  strings.TrimSpace(loc.Folder),
	}, true
}

func parsePiRoamLocationChoice(raw string) (loc piRoamLocation, isSet bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return piRoamLocation{}, false
	}
	var choice struct {
		Kind  string          `json:"kind"`
		Value json.RawMessage `json:"value"`
	}
	if json.Unmarshal([]byte(raw), &choice) != nil || choice.Kind != "set" {
		return piRoamLocation{}, false
	}
	parsed, _ := parsePiRoamLocation(string(choice.Value))
	return parsed, true
}

// loadPiRoamServerMeta distinguishes a genuinely absent server store (returns
// empty meta, nil) from a transiently unreadable/locked/corrupt server store
// (returns nil, err) so callers never silently bypass server subagent flags or
// remote-machine guards when server metadata fails to load.
func loadPiRoamServerMeta(ctx context.Context, serverDBPath string) (*piRoamServerMeta, error) {
	out := emptyPiRoamServerMeta()
	if strings.TrimSpace(serverDBPath) == "" {
		return out, nil
	}
	info, err := os.Stat(serverDBPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return out, nil
		}
		return nil, fmt.Errorf("检查 Pi Roam server store 失败：%w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("非普通文件，无法打开 Pi Roam server store：%s", serverDBPath)
	}
	conn, err := openPiRoamSQLiteReadOnly(ctx, serverDBPath)
	if err != nil {
		return nil, fmt.Errorf("打开 Pi Roam server store 失败：%w", err)
	}
	defer conn.close()

	hasThings, err := piRoamTableExists(ctx, conn.tx, "pi.things.store:pi.things.things")
	if err != nil {
		return nil, err
	}
	if hasThings {
		rows, err := conn.tx.QueryContext(ctx,
			`SELECT thing FROM "pi.things.store:pi.things.things" WHERE kind = ?`, piRoamThisDeviceKind)
		if err != nil {
			return nil, fmt.Errorf("读取本机标识失败：%w", err)
		}
		for rows.Next() {
			var thing string
			if err := rows.Scan(&thing); err != nil {
				_ = rows.Close()
				return nil, err
			}
			if thing = strings.TrimSpace(thing); thing != "" {
				out.localMachines[thing] = true
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, err
		}
	}

	agentToSession := make(map[string]string)
	hasAgents, err := piRoamTableExists(ctx, conn.tx, "pi.sessions.store:pi.sessions.agents")
	if err != nil {
		return nil, err
	}
	if hasAgents {
		rows, err := conn.tx.QueryContext(ctx, `SELECT agentThing, session, location FROM "pi.sessions.store:pi.sessions.agents"`)
		if err != nil {
			return nil, fmt.Errorf("读取 Pi Roam agents 元数据失败：%w", err)
		}
		for rows.Next() {
			var agentThing, session, locRaw string
			if err := rows.Scan(&agentThing, &session, &locRaw); err != nil {
				_ = rows.Close()
				return nil, err
			}
			if session == "" {
				continue
			}
			agentToSession[agentThing] = session
			if loc, ok := parsePiRoamLocation(locRaw); ok {
				out.agentLoc[session] = loc
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, err
		}
	}

	hasSettings, err := piRoamTableExists(ctx, conn.tx, "pi.sessions.store:pi.sessions.settings")
	if err != nil {
		return nil, err
	}
	if hasSettings {
		rows, err := conn.tx.QueryContext(ctx, `SELECT session, conversation, location, name FROM "pi.sessions.store:pi.sessions.settings"`)
		if err != nil {
			return nil, fmt.Errorf("读取 Pi Roam settings 元数据失败：%w", err)
		}
		for rows.Next() {
			var session, convKey, locRaw, name string
			if err := rows.Scan(&session, &convKey, &locRaw, &name); err != nil {
				_ = rows.Close()
				return nil, err
			}
			if session == "" || convKey == "" {
				continue
			}
			k := session + "/" + convKey
			if strings.TrimSpace(name) != "" {
				out.subagents[k] = true
			}
			if loc, isSet := parsePiRoamLocationChoice(locRaw); isSet {
				out.settingsSet[k] = loc
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, err
		}
	}

	hasConvs, err := piRoamTableExists(ctx, conn.tx, "pi.sessions.store:pi.sessions.conversations")
	if err != nil {
		return nil, err
	}
	if hasConvs {
		rows, err := conn.tx.QueryContext(ctx, `SELECT agentThing, conversation, location, subagent FROM "pi.sessions.store:pi.sessions.conversations"`)
		if err != nil {
			return nil, fmt.Errorf("读取 Pi Roam conversations 元数据失败：%w", err)
		}
		for rows.Next() {
			var agentThing, convKey, locRaw string
			var subagent int
			if err := rows.Scan(&agentThing, &convKey, &locRaw, &subagent); err != nil {
				_ = rows.Close()
				return nil, err
			}
			session := agentToSession[agentThing]
			if session == "" || convKey == "" {
				continue
			}
			k := session + "/" + convKey
			if subagent != 0 {
				out.subagents[k] = true
			}
			if loc, ok := parsePiRoamLocation(locRaw); ok {
				out.convLoc[k] = loc
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, err
		}
	}

	if err := conn.verifyConsistent(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *sessionScanner) lookupPiRoamServerMeta(ctx context.Context, serverDBPath string) (*piRoamServerMeta, error) {
	if serverDBPath == "" {
		return emptyPiRoamServerMeta(), nil
	}
	if s.piRoamMetaCache == nil {
		s.piRoamMetaCache = make(map[string]piRoamServerMetaResult)
	}
	if cached, ok := s.piRoamMetaCache[serverDBPath]; ok {
		return cached.meta, cached.err
	}
	meta, err := loadPiRoamServerMeta(ctx, serverDBPath)
	s.piRoamMetaCache[serverDBPath] = piRoamServerMetaResult{meta: meta, err: err}
	return meta, err
}

func isPiRoamScratchDir(dir string) bool {
	if dir == "" {
		return false
	}
	clean := filepath.ToSlash(filepath.Clean(dir))
	if strings.Contains(clean, "/Library/Application Support/Pi/scratch/") ||
		strings.HasSuffix(clean, "/Library/Application Support/Pi/scratch") ||
		strings.Contains(clean, "/.local/share/pi/scratch/") ||
		strings.HasSuffix(clean, "/.local/share/pi/scratch") {
		return true
	}
	if xdg := strings.TrimSpace(os.Getenv("XDG_DATA_HOME")); xdg != "" {
		prefix := filepath.ToSlash(filepath.Clean(filepath.Join(xdg, "pi", "scratch")))
		if clean == prefix || strings.HasPrefix(clean, prefix+"/") {
			return true
		}
	}
	return false
}

func isPiRoamInternalCwd(dir, workerStorePath string) bool {
	if isPiRoamScratchDir(dir) {
		return true
	}
	if dir == "" || workerStorePath == "" {
		return false
	}
	readonlyCwd := filepath.ToSlash(filepath.Clean(filepath.Join(filepath.Dir(workerStorePath), "readonly-cwd")))
	clean := filepath.ToSlash(filepath.Clean(dir))
	return clean == readonlyCwd || strings.HasPrefix(clean, readonlyCwd+"/")
}

func loadPiRoamBindingCwd(ctx context.Context, tx *sql.Tx, convKey string) string {
	hasDocs, err := piRoamTableExists(ctx, tx, "chord_documents")
	if err != nil || !hasDocs {
		return ""
	}
	hasRevs, err := piRoamTableExists(ctx, tx, "chord_revisions")
	if err != nil || !hasRevs {
		return ""
	}
	var content string
	err = tx.QueryRowContext(ctx, `
		SELECT r.content
		FROM chord_documents d
		JOIN chord_revisions r ON r.document_id = d.id
		WHERE d.kind = 'ext.harness.binding' AND d.retired_at IS NULL AND d.key = ? AND r.kind = 'base'
		ORDER BY r.seq DESC
		LIMIT 1`, convKey).Scan(&content)
	if err != nil {
		return ""
	}
	var binding struct {
		Cwd string `json:"cwd"`
	}
	if json.Unmarshal([]byte(content), &binding) != nil {
		return ""
	}
	return strings.TrimSpace(binding.Cwd)
}

type piRoamConversationRow struct {
	id                  int64
	ownerConversationID int64
	ownerTaskID         int64
}

func loadPiRoamConversations(ctx context.Context, tx *sql.Tx) ([]piRoamConversationRow, bool, error) {
	hasConvs, err := piRoamTableExists(ctx, tx, "pi.harness.durable:conversations")
	if err != nil {
		return nil, false, err
	}
	hasEntries, err := piRoamTableExists(ctx, tx, "pi.harness.durable:entries")
	if err != nil {
		return nil, false, err
	}
	if !hasConvs || !hasEntries {
		return nil, false, nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, owner_conversation_id, owner_task_id FROM "pi.harness.durable:conversations" ORDER BY id ASC`)
	if err != nil {
		return nil, true, err
	}
	defer func() { _ = rows.Close() }()
	var out []piRoamConversationRow
	for rows.Next() {
		var row piRoamConversationRow
		if err := rows.Scan(&row.id, &row.ownerConversationID, &row.ownerTaskID); err != nil {
			return nil, true, err
		}
		out = append(out, row)
	}
	return out, true, rows.Err()
}

func queryPiRoamConvBounds(ctx context.Context, tx *sql.Tx, convID int64) (maxEntryID, maxCommitSeq, latestResetID int64, err error) {
	err = tx.QueryRowContext(ctx,
		`SELECT
			COALESCE(MAX(id), 0),
			COALESCE(MAX(commit_seq), 0),
			COALESCE(MAX(CASE WHEN json_extract(record, '$.kind') = 'pi.reset' THEN id ELSE 0 END), 0)
		FROM "pi.harness.durable:entries" WHERE conversation_id = ?`,
		convID).Scan(&maxEntryID, &maxCommitSeq, &latestResetID)
	return
}

func (s *sessionScanner) baselinePiRoamWorker(ctx context.Context, source sessionSource, stamp string) ([]SessionScanItem, error) {
	workerID := piRoamWorkerID(source.Path)
	workerKey := piRoamWorkerWatermarkKey(workerID)

	markPending := func(cause error) ([]SessionScanItem, error) {
		if err := s.putWatermark(ctx, watermark{
			JobID:     sessionScanJob,
			Key:       workerKey,
			CursorTS:  stamp,
			Status:    piRoamStatusBaselinePending,
			LastError: truncateBytes(oneLineText(cause.Error()), 500),
			UpdatedAt: stamp,
		}); err != nil {
			return nil, err
		}
		return []SessionScanItem{{
			Agent:     piRoamAgentName,
			SessionID: workerID,
			Path:      source.Path,
			Status:    sessionStatusRetry,
			Error:     cause.Error(),
		}}, nil
	}

	meta, metaErr := s.lookupPiRoamServerMeta(ctx, source.Meta)
	if metaErr != nil {
		return markPending(metaErr)
	}
	conn, err := openPiRoamSQLiteReadOnly(ctx, source.Path)
	if err != nil {
		return markPending(err)
	}
	defer conn.close()

	convs, ready, err := loadPiRoamConversations(ctx, conn.tx)
	if err != nil {
		return markPending(err)
	}
	if !ready {
		if err := conn.verifyConsistent(); err != nil {
			return markPending(err)
		}
		if existing, ok, err := s.getWatermark(ctx, workerKey); err != nil {
			return nil, err
		} else if ok && existing.Status == piRoamStatusBaselinePending {
			if err := s.putWatermark(ctx, watermark{
				JobID:     sessionScanJob,
				Key:       workerKey,
				CursorTS:  stamp,
				Status:    sessionStatusOK,
				UpdatedAt: stamp,
			}); err != nil {
				return nil, err
			}
		}
		// Brand-new uninitialized worker store has no history to skip.
		return nil, nil
	}

	type plannedBaseline struct {
		wm  watermark
		sid string
	}
	var planned []plannedBaseline
	for _, conv := range convs {
		convKey := strconv.FormatInt(conv.id, 10)
		if conv.ownerConversationID != 0 || conv.ownerTaskID != 0 || meta.isSubagent(workerID, convKey) {
			continue
		}
		maxEntryID, maxCommitSeq, latestResetID, err := queryPiRoamConvBounds(ctx, conn.tx, conv.id)
		if err != nil {
			return markPending(err)
		}
		wmKey := piRoamConvWatermarkKey(workerID, conv.id)
		if existing, ok, err := s.getWatermark(ctx, wmKey); err != nil {
			return nil, err
		} else if ok && existing.Status == sessionStatusOK {
			continue
		}
		wmState := piRoamWatermarkState{
			CommitSeq:     maxCommitSeq,
			LastEntryID:   maxEntryID,
			ActiveResetID: latestResetID,
		}
		planned = append(planned, plannedBaseline{
			sid: piRoamSessionID(workerID, conv.id, latestResetID),
			wm: watermark{
				JobID:             sessionScanJob,
				Key:               wmKey,
				CursorOffset:      maxEntryID,
				CursorTS:          stamp,
				PrefixFingerprint: encodePiRoamWatermark(wmState),
				Status:            sessionStatusOK,
				UpdatedAt:         stamp,
			},
		})
	}
	if err := conn.verifyConsistent(); err != nil {
		return markPending(err)
	}

	var items []SessionScanItem
	for _, p := range planned {
		if err := s.putWatermark(ctx, p.wm); err != nil {
			return nil, err
		}
		items = append(items, SessionScanItem{
			Agent:     piRoamAgentName,
			SessionID: p.sid,
			Path:      source.Path,
			Status:    sessionStatusBaseline,
		})
	}
	if existing, ok, err := s.getWatermark(ctx, workerKey); err != nil {
		return nil, err
	} else if ok && existing.Status == piRoamStatusBaselinePending {
		if err := s.putWatermark(ctx, watermark{
			JobID:     sessionScanJob,
			Key:       workerKey,
			CursorTS:  stamp,
			Status:    sessionStatusOK,
			UpdatedAt: stamp,
		}); err != nil {
			return nil, err
		}
	}
	return items, nil
}

func (s *sessionScanner) scanPiRoamWorker(ctx context.Context, source sessionSource) []SessionScanItem {
	workerID := piRoamWorkerID(source.Path)
	workerKey := piRoamWorkerWatermarkKey(workerID)

	failWorker := func(err error, record bool) []SessionScanItem {
		item := SessionScanItem{Agent: piRoamAgentName, SessionID: workerID, Path: source.Path, Status: sessionStatusRetry}
		if record {
			if recErr := recordWatermarkFailure(ctx, s.engine.store, sessionScanJob,
				workerKey, sessionStatusRetry, err, s.now); recErr != nil {
				err = errors.Join(err, recErr)
			} else if s.watermarksLoaded {
				if updated, ok, loadErr := loadWatermark(ctx, s.engine.store, sessionScanJob, workerKey); loadErr == nil && ok {
					s.watermarks[workerKey] = updated
				}
			}
		}
		item.Error = err.Error()
		return []SessionScanItem{item}
	}

	workerWM, workerFound, err := s.getWatermark(ctx, workerKey)
	if err != nil {
		return failWorker(err, false)
	}
	if workerFound && !s.force && workerWM.Status == piRoamStatusBaselinePending {
		items, baseErr := s.baselinePiRoamWorker(ctx, source, s.now.UTC().Format(time.RFC3339))
		if baseErr != nil {
			return failWorker(baseErr, false)
		}
		if len(items) == 0 {
			return []SessionScanItem{{
				Agent:     piRoamAgentName,
				SessionID: workerID,
				Path:      source.Path,
				Status:    sessionStatusSame,
			}}
		}
		return items
	}
	if workerFound && !s.force &&
		(workerWM.Status == sessionStatusGaveUp || (workerWM.Status == sessionStatusRetry && workerWM.RetryCount >= sessionMaxRetry)) {
		return []SessionScanItem{{
			Agent:     piRoamAgentName,
			SessionID: workerID,
			Path:      source.Path,
			Status:    sessionStatusGaveUp,
			Error:     workerWM.LastError,
		}}
	}

	meta, metaErr := s.lookupPiRoamServerMeta(ctx, source.Meta)
	if metaErr != nil {
		return failWorker(metaErr, true)
	}

	info, err := os.Stat(source.Path)
	if err != nil {
		return failWorker(err, true)
	}
	conn, err := openPiRoamSQLiteReadOnly(ctx, source.Path)
	if err != nil {
		return failWorker(err, true)
	}
	defer conn.close()

	convs, ready, err := loadPiRoamConversations(ctx, conn.tx)
	if err != nil {
		return failWorker(err, true)
	}
	if err := conn.verifyConsistent(); err != nil {
		return failWorker(err, true)
	}

	// Worker DB opened and read cleanly: clear any prior worker-level failure status.
	if workerFound && workerWM.Status != sessionStatusOK {
		if clearErr := s.putWatermark(ctx, watermark{
			JobID:     sessionScanJob,
			Key:       workerKey,
			CursorTS:  s.now.UTC().Format(time.RFC3339),
			Status:    sessionStatusOK,
			UpdatedAt: s.now.UTC().Format(time.RFC3339),
		}); clearErr != nil {
			return failWorker(clearErr, false)
		}
	}

	if !ready {
		return []SessionScanItem{{
			Agent:     piRoamAgentName,
			SessionID: workerID,
			Path:      source.Path,
			Status:    sessionStatusSame,
		}}
	}

	var items []SessionScanItem
	for _, conv := range convs {
		convKey := strconv.FormatInt(conv.id, 10)
		if conv.ownerConversationID != 0 || conv.ownerTaskID != 0 || meta.isSubagent(workerID, convKey) {
			continue
		}
		items = append(items, s.scanPiRoamConversation(ctx, conn, source, info, meta, workerID, conv.id))
	}
	if len(items) == 0 {
		return []SessionScanItem{{
			Agent:     piRoamAgentName,
			SessionID: workerID,
			Path:      source.Path,
			Status:    sessionStatusSame,
		}}
	}
	return items
}

type piRoamTrackedTurn struct {
	turn         SessionTurn
	firstEntryID int64
	lastEntryID  int64
}

type piRoamTurnBuilder struct {
	turns []piRoamTrackedTurn
	seq   int
	start int
}

func newPiRoamTurnBuilder(startSeq int) *piRoamTurnBuilder {
	return &piRoamTurnBuilder{start: max(startSeq, 0)}
}

func (b *piRoamTurnBuilder) add(entryID int64, role, text string, at time.Time) int {
	b.seq++
	b.turns = append(b.turns, piRoamTrackedTurn{
		turn: SessionTurn{
			TurnSeq: b.start + b.seq,
			Role:    role,
			Text:    limitRunes(strings.TrimSpace(text), sessionTurnTextLimit),
			At:      at,
		},
		firstEntryID: entryID,
		lastEntryID:  entryID,
	})
	return len(b.turns) - 1
}

func (b *piRoamTurnBuilder) touchEntry(idx int, entryID int64) {
	if idx < 0 || idx >= len(b.turns) || entryID <= 0 {
		return
	}
	if b.turns[idx].firstEntryID == 0 || entryID < b.turns[idx].firstEntryID {
		b.turns[idx].firstEntryID = entryID
	}
	if entryID > b.turns[idx].lastEntryID {
		b.turns[idx].lastEntryID = entryID
	}
}

func (b *piRoamTurnBuilder) addToolsWithFiles(entryID int64, names, files []string, at time.Time) {
	names = dedupeStrings(names)
	files = dedupeStrings(files)
	if len(names) == 0 && len(files) == 0 {
		return
	}
	index := -1
	for i := len(b.turns) - 1; i >= 0; i-- {
		if b.turns[i].turn.Role == "assistant" {
			index = i
			break
		}
		if b.turns[i].turn.Role == "user" || b.turns[i].turn.Role == "handoff" {
			break
		}
	}
	if index < 0 {
		index = b.add(entryID, "assistant", "", at)
	}
	b.touchEntry(index, entryID)
	if len(names) > 0 {
		b.turns[index].turn.ToolNames = dedupeStrings(append(b.turns[index].turn.ToolNames, names...))
	}
	if len(files) > 0 {
		b.turns[index].turn.Files = dedupeStrings(append(b.turns[index].turn.Files, files...))
	}
}

func (b *piRoamTurnBuilder) addError(entryID int64, role, snippet string, files []string, at time.Time) {
	snippet = truncateBytes(oneLineText(snippet), sessionErrorLimit*4)
	if snippet == "" {
		return
	}
	index := -1
	for i := len(b.turns) - 1; i >= 0; i-- {
		if b.turns[i].turn.Role == "assistant" || b.turns[i].turn.Role == "tool" {
			index = i
			break
		}
	}
	if index < 0 || b.turns[index].turn.ErrorSnippet != "" {
		index = b.add(entryID, role, "", at)
	}
	b.touchEntry(index, entryID)
	b.turns[index].turn.ErrorSnippet = snippet
	b.turns[index].turn.Files = dedupeStrings(append(b.turns[index].turn.Files, files...))
}

func (b *piRoamTurnBuilder) addAssistant(entryID int64, text string, names, files []string, at time.Time) {
	if strings.TrimSpace(text) != "" {
		b.add(entryID, "assistant", text, at)
	}
	b.addToolsWithFiles(entryID, names, files, at)
}

func (b *piRoamTurnBuilder) finished() []piRoamTrackedTurn {
	out := make([]piRoamTrackedTurn, 0, len(b.turns))
	for _, item := range b.turns {
		t := item.turn
		if t.Text == "" && len(t.ToolNames) == 0 && len(t.Files) == 0 && t.ErrorSnippet == "" {
			continue
		}
		out = append(out, item)
	}
	return out
}

type piRoamSegment struct {
	resetID int64
	turns   []piRoamTrackedTurn
}

func (s *sessionScanner) scanPiRoamConversation(
	ctx context.Context,
	conn *piRoamReadConn,
	source sessionSource,
	fileInfo os.FileInfo,
	meta *piRoamServerMeta,
	workerID string,
	convID int64,
) SessionScanItem {
	baseSID := piRoamSessionID(workerID, convID, 0)
	convKey := strconv.FormatInt(convID, 10)
	key := piRoamConvWatermarkKey(workerID, convID)
	item := SessionScanItem{Agent: piRoamAgentName, SessionID: baseSID, Path: source.Path}

	failItem := func(err error, record bool) SessionScanItem {
		item.Status = sessionStatusRetry
		if record {
			if recErr := recordWatermarkFailure(ctx, s.engine.store, sessionScanJob,
				key, sessionStatusRetry, err, s.now); recErr != nil {
				err = errors.Join(err, recErr)
			} else if s.watermarksLoaded {
				if updated, ok, loadErr := loadWatermark(ctx, s.engine.store, sessionScanJob, key); loadErr == nil && ok {
					s.watermarks[key] = updated
				}
			}
		}
		item.Error = err.Error()
		return item
	}

	previous, found, err := s.getWatermark(ctx, key)
	if err != nil {
		return failItem(err, false)
	}
	if found && !s.force &&
		(previous.Status == sessionStatusGaveUp || (previous.Status == sessionStatusRetry && previous.RetryCount >= sessionMaxRetry)) {
		item.Status = sessionStatusGaveUp
		item.Error = previous.LastError
		return item
	}

	maxEntryID, maxCommitSeq, _, err := queryPiRoamConvBounds(ctx, conn.tx, convID)
	if err != nil {
		return failItem(err, true)
	}
	if maxEntryID == 0 {
		item.Status = sessionStatusSame
		return item
	}

	prevState, prevOK := decodePiRoamWatermark(previous.PrefixFingerprint)
	if prevOK && prevState.ActiveResetID > 0 {
		item.SessionID = piRoamSessionID(workerID, convID, prevState.ActiveResetID)
	}
	if found && prevOK && !s.force && prevState.LastEntryID >= maxEntryID && prevState.CommitSeq >= maxCommitSeq {
		if previous.Status == sessionStatusDelegated {
			item.Status = sessionStatusDelegated
			return item
		}
		if previous.Status == sessionStatusOK {
			item.Status = sessionStatusSame
			return item
		}
	}

	if found && previous.Status == sessionStatusDelegated && prevOK && !s.force {
		if err := conn.verifyConsistent(); err != nil {
			return failItem(err, true)
		}
		wmState := piRoamWatermarkState{
			CommitSeq:     maxCommitSeq,
			LastEntryID:   maxEntryID,
			ActiveResetID: prevState.ActiveResetID,
		}
		if err := s.putWatermark(ctx, watermark{
			JobID:             sessionScanJob,
			Key:               key,
			CursorOffset:      maxEntryID,
			CursorTS:          fileInfo.ModTime().UTC().Format(time.RFC3339),
			PrefixFingerprint: encodePiRoamWatermark(wmState),
			Status:            sessionStatusDelegated,
			UpdatedAt:         s.now.UTC().Format(time.RFC3339),
		}); err != nil {
			return failItem(err, false)
		}
		item.Status = sessionStatusDelegated
		return item
	}

	// Preserve the last committed cursor + active reset boundary across retries so
	// transient failures resume incrementally instead of re-scanning from zero.
	startAfterID := int64(0)
	currentResetID := int64(0)
	if found && prevOK && !s.force && (previous.Status == sessionStatusOK || previous.Status == sessionStatusRetry) {
		startAfterID = prevState.LastEntryID
		currentResetID = prevState.ActiveResetID
	}

	priorCount := 0
	if startAfterID > 0 {
		_ = conn.tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM "pi.harness.durable:entries" WHERE conversation_id = ? AND id > ? AND id <= ?`,
			convID, currentResetID, startAfterID).Scan(&priorCount)
	}

	rows, err := conn.tx.QueryContext(ctx,
		`SELECT id, record FROM "pi.harness.durable:entries" WHERE conversation_id = ? AND id > ? ORDER BY id ASC`,
		convID, startAfterID)
	if err != nil {
		return failItem(err, true)
	}

	var segments []piRoamSegment
	builder := newPiRoamTurnBuilder(priorCount)
	var lastEntryTime time.Time
	flushSegment := func() {
		if finished := builder.finished(); len(finished) > 0 {
			segments = append(segments, piRoamSegment{
				resetID: currentResetID,
				turns:   finished,
			})
		}
	}

	for rows.Next() {
		var entryID int64
		var rawRecord string
		if err := rows.Scan(&entryID, &rawRecord); err != nil {
			_ = rows.Close()
			return failItem(err, true)
		}
		kind, entryAt, handoffTexts, err := inspectPiRoamEntryHeader([]byte(rawRecord))
		if err != nil {
			_ = rows.Close()
			return failItem(err, true)
		}
		if entryAt.After(lastEntryTime) {
			lastEntryTime = entryAt
		}
		if kind == "pi.reset" {
			flushSegment()
			currentResetID = entryID
			builder = newPiRoamTurnBuilder(0)
			for _, ht := range handoffTexts {
				builder.add(entryID, "handoff", ht, entryAt)
			}
			continue
		}
		if parsedAt, err := parsePiRoamEntry(entryID, []byte(rawRecord), builder); err != nil {
			_ = rows.Close()
			return failItem(err, true)
		} else if parsedAt.After(lastEntryTime) {
			lastEntryTime = parsedAt
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return failItem(err, true)
	}
	flushSegment()

	if err := conn.verifyConsistent(); err != nil {
		return failItem(err, true)
	}

	item.SessionID = piRoamSessionID(workerID, convID, currentResetID)

	var totalTurns int
	var firstSegmentPlainTurns []SessionTurn
	var lastTurnAt time.Time
	for i, seg := range segments {
		totalTurns += len(seg.turns)
		for _, tt := range seg.turns {
			if tt.turn.At.After(lastTurnAt) {
				lastTurnAt = tt.turn.At
			}
			if i == 0 {
				firstSegmentPlainTurns = append(firstSegmentPlainTurns, tt.turn)
			}
		}
	}
	if lastEntryTime.After(lastTurnAt) {
		lastTurnAt = lastEntryTime
	}
	if lastTurnAt.IsZero() {
		lastTurnAt = fileInfo.ModTime()
		if prevTime := parseSessionTime(previous.CursorTS); prevTime.After(lastTurnAt) {
			lastTurnAt = prevTime
		}
	}

	if startAfterID == 0 && len(firstSegmentPlainTurns) > 0 && isDelegatedSubagentTranscript(firstSegmentPlainTurns) {
		wmState := piRoamWatermarkState{
			CommitSeq:     maxCommitSeq,
			LastEntryID:   maxEntryID,
			ActiveResetID: currentResetID,
		}
		if err := s.putWatermark(ctx, watermark{
			JobID:             sessionScanJob,
			Key:               key,
			CursorOffset:      maxEntryID,
			CursorTS:          lastTurnAt.UTC().Format(time.RFC3339),
			PrefixFingerprint: encodePiRoamWatermark(wmState),
			Status:            sessionStatusDelegated,
			UpdatedAt:         s.now.UTC().Format(time.RFC3339),
		}); err != nil {
			return failItem(err, false)
		}
		item.Status = sessionStatusDelegated
		return item
	}

	if s.quiet > 0 && !lastTurnAt.IsZero() && s.now.Sub(lastTurnAt) < s.quiet {
		item.Status = sessionStatusActive
		return item
	}

	loc, hasLoc := meta.locationFor(workerID, convKey)
	isRemote := hasLoc && !meta.isLocalMachine(loc.Machine)
	cwd := ""
	localScope := ""
	if !isRemote {
		cwd = strings.TrimSpace(loc.Folder)
		if cwd == "" || isPiRoamInternalCwd(cwd, source.Path) {
			if bindingCwd := loadPiRoamBindingCwd(ctx, conn.tx, convKey); bindingCwd != "" && !isPiRoamInternalCwd(bindingCwd, source.Path) {
				cwd = bindingCwd
			} else {
				cwd = ""
			}
		}
		if cwd != "" {
			if s.engine != nil {
				if resolved, scopeErr := s.engine.resolveMemoryScope(cwd, ""); scopeErr == nil {
					localScope = resolved.Scope
				}
			}
			if localScope == "" {
				localScope = s.lookupScopeForCwd(cwd)
			}
		}
	}

	resolveSegmentScope := func(segSID string) string {
		if localScope != "" {
			return localScope
		}
		if s.engine != nil && s.engine.store != nil {
			var hookScope string
			if err := s.engine.store.db.QueryRowContext(ctx,
				`SELECT scope FROM route_state WHERE session_id = ?`,
				segSID).Scan(&hookScope); err == nil && strings.TrimSpace(hookScope) != "" {
				return strings.TrimSpace(hookScope)
			}
		}
		return memoryGlobalScope
	}

	item.Scope = resolveSegmentScope(item.SessionID)

	wmState := piRoamWatermarkState{
		CommitSeq:     maxCommitSeq,
		LastEntryID:   maxEntryID,
		ActiveResetID: currentResetID,
	}
	nextWM := watermark{
		JobID:             sessionScanJob,
		Key:               key,
		CursorOffset:      maxEntryID,
		CursorTS:          lastTurnAt.UTC().Format(time.RFC3339),
		PrefixFingerprint: encodePiRoamWatermark(wmState),
		Status:            sessionStatusOK,
		UpdatedAt:         s.now.UTC().Format(time.RFC3339),
	}

	if !isRemote && s.filterTransient && isTransientSessionPath(cwd, item.Scope) {
		if err := s.putWatermark(ctx, nextWM); err != nil {
			return failItem(err, false)
		}
		item.Status = sessionStatusTransient
		return item
	}

	item.Turns = totalTurns
	var prepared []piRoamPreparedEvent
	for _, seg := range segments {
		segSID := piRoamSessionID(workerID, convID, seg.resetID)
		segScope := resolveSegmentScope(segSID)
		prepared = append(prepared, buildPiRoamSegmentEvents(segSID, segScope, cwd, seg.turns, lastTurnAt, s.now)...)
	}

	events, err := s.commitPiRoamEventsAndWatermark(ctx, prepared, nextWM)
	if err != nil {
		return failItem(err, true)
	}
	item.Events = events
	item.Status = sessionStatusScanned
	return item
}

type piRoamPreparedEvent struct {
	id         string
	scope      string
	repo       string
	cwd        string
	sessionID  string
	turnSeq    int
	ts         string
	payloadRef string
	body       string
}

func renderPiRoamTurnLine(turn SessionTurn) string {
	var b strings.Builder
	stamp := ""
	if !turn.At.IsZero() {
		stamp = turn.At.UTC().Format("2006-01-02T15:04Z") + " "
	}
	fmt.Fprintf(&b, "%sturn %d %s", stamp, turn.TurnSeq, turn.Role)
	if len(turn.ToolNames) > 0 {
		b.WriteString(" [tools: " + strings.Join(turn.ToolNames, ", ") + "]")
	}
	if len(turn.Files) > 0 {
		files := dedupeStrings(turn.Files)
		if len(files) > sessionFilesLimit {
			files = files[:sessionFilesLimit]
		}
		b.WriteString(" [files: " + strings.Join(files, ", ") + "]")
	}
	b.WriteString(": ")
	if turn.Text != "" {
		b.WriteString(oneLineText(turn.Text))
	}
	if turn.ErrorSnippet != "" {
		if turn.Text != "" {
			b.WriteString(" ")
		}
		b.WriteString("ERROR " + oneLineText(turn.ErrorSnippet))
	}
	b.WriteString("\n")
	return b.String()
}

// buildPiRoamSegmentEvents chunks one logical session segment by both turn
// count and rendered UTF-8 byte budget so long turns never silently push later
// turns past the 6 KiB snippet ceiling. Event IDs bind to exact source entry
// spans `(sessionID, firstEntryID, lastEntryID)`.
func buildPiRoamSegmentEvents(
	segSID, scope, cwd string,
	turns []piRoamTrackedTurn,
	lastTurnAt, now time.Time,
) []piRoamPreparedEvent {
	if len(turns) == 0 {
		return nil
	}
	if scope == "" {
		scope = memoryGlobalScope
	}
	repo := strings.TrimPrefix(scope, "project:")
	repo = strings.TrimPrefix(repo, "dir:")
	header := fmt.Sprintf("[session %s/%s] cwd=%s\n", piRoamAgentName, segSID, cwd)
	const footerReserve = 64
	maxTurnBody := max(sessionSnippetBytes-len(header)-footerReserve, 256)

	var out []piRoamPreparedEvent
	var chunkTurns []piRoamTrackedTurn
	var chunkLines []string
	chunkBytes := 0

	flushChunk := func() {
		if len(chunkTurns) == 0 {
			return
		}
		first := chunkTurns[0]
		last := chunkTurns[len(chunkTurns)-1]
		var body strings.Builder
		body.WriteString(header)
		for _, line := range chunkLines {
			body.WriteString(line)
		}
		fmt.Fprintf(&body, "(turns %d-%d, cursor %d)\n", first.turn.TurnSeq, last.turn.TurnSeq, last.lastEntryID)

		sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d\x00%d",
			piRoamAgentName, segSID, first.firstEntryID, last.lastEntryID)))
		id := "s_" + hex.EncodeToString(sum[:8])
		ts := last.turn.At
		if ts.IsZero() {
			ts = lastTurnAt
		}
		if ts.IsZero() {
			ts = now
		}
		stamp := ts.UTC().Format(time.RFC3339)
		payloadRef := fmt.Sprintf("session:pi-roam/%s#%d-%d", segSID, first.firstEntryID, last.lastEntryID)
		out = append(out, piRoamPreparedEvent{
			id:         id,
			scope:      scope,
			repo:       repo,
			cwd:        cwd,
			sessionID:  segSID,
			turnSeq:    last.turn.TurnSeq,
			ts:         stamp,
			payloadRef: payloadRef,
			body:       truncateBytes(body.String(), sessionSnippetBytes),
		})
		chunkTurns = nil
		chunkLines = nil
		chunkBytes = 0
	}

	for _, tracked := range turns {
		line := renderPiRoamTurnLine(tracked.turn)
		if len(line) > maxTurnBody {
			line = truncateBytes(strings.TrimRight(line, "\n"), maxTurnBody-1) + "\n"
		}
		if len(chunkTurns) > 0 && (len(chunkTurns) >= sessionTurnsPerEvent || chunkBytes+len(line) > maxTurnBody) {
			flushChunk()
		}
		chunkTurns = append(chunkTurns, tracked)
		chunkLines = append(chunkLines, line)
		chunkBytes += len(line)
	}
	flushChunk()
	return out
}

// commitPiRoamEventsAndWatermark atomically inserts all events and advances the
// conversation watermark in one SQLite transaction so a crash or failure can
// never leave committed events ahead of an uncommitted cursor.
func (s *sessionScanner) commitPiRoamEventsAndWatermark(
	ctx context.Context,
	events []piRoamPreparedEvent,
	wm watermark,
) (written int, retErr error) {
	tx, err := s.engine.store.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			rollbackTx(tx, &retErr)
		}
	}()

	if len(events) > 0 {
		stmt, err := tx.PrepareContext(ctx, `INSERT OR IGNORE INTO events
				(id, source, kind, scope, repo, cwd, branch, commit_sha, session_id, turn_seq, ts, payload_ref, body, created_at)
			VALUES (?, 'session:pi-roam', 'transcript', ?, ?, ?, '', '', ?, ?, ?, ?, ?, ?)`)
		if err != nil {
			return 0, err
		}
		defer func() { _ = stmt.Close() }()

		for _, ev := range events {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			res, err := stmt.ExecContext(ctx,
				ev.id, ev.scope, ev.repo, ev.cwd, ev.sessionID,
				ev.turnSeq, ev.ts, ev.payloadRef, ev.body, ev.ts)
			if err != nil {
				return 0, err
			}
			affected, err := res.RowsAffected()
			if err != nil {
				return 0, err
			}
			written += int(affected)
		}
	}

	if _, err := tx.ExecContext(ctx, `INSERT INTO watermarks
			(job_id, key, cursor_ts, cursor_offset, prefix_fingerprint, status, retry_count, last_error, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(job_id, key) DO UPDATE SET cursor_ts = excluded.cursor_ts,
			cursor_offset = excluded.cursor_offset, prefix_fingerprint = excluded.prefix_fingerprint,
			status = excluded.status, retry_count = excluded.retry_count,
			last_error = excluded.last_error, updated_at = excluded.updated_at`,
		wm.JobID, wm.Key, wm.CursorTS, wm.CursorOffset, wm.PrefixFingerprint,
		wm.Status, wm.RetryCount, wm.LastError, wm.UpdatedAt); err != nil {
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, err
	}
	committed = true
	if s.watermarksLoaded && wm.JobID == sessionScanJob {
		s.watermarks[wm.Key] = wm
	}
	return written, nil
}

var piRoamSenderPrefixPattern = regexp.MustCompile(`^(?:<sender\b[^>]*/>\s*)+`)

func cleanPiRoamUserText(text string) string {
	value := strings.TrimSpace(text)
	if value == "" {
		return ""
	}
	value = piRoamSenderPrefixPattern.ReplaceAllString(value, "")
	value = stripTagBlocks(value, false, "dura_memory_recall")
	return strings.TrimSpace(value)
}

func piRoamEpochMs(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func firstNonEmptyLine(text string) string {
	for _, line := range strings.Split(text, "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			return truncateBytes(oneLineText(trimmed), sessionErrorLimit*4)
		}
	}
	return ""
}

func inspectPiRoamEntryHeader(raw []byte) (kind string, latest time.Time, handoffTexts []string, err error) {
	var entry struct {
		Kind  string            `json:"kind"`
		Model []json.RawMessage `json:"model"`
	}
	if err := json.Unmarshal(raw, &entry); err != nil {
		return "", time.Time{}, nil, fmt.Errorf("无法解析 Pi Roam Durable 条目：%w", err)
	}
	if entry.Kind != "pi.reset" {
		return entry.Kind, time.Time{}, nil, nil
	}
	for _, msgRaw := range entry.Model {
		var msg struct {
			Content   json.RawMessage `json:"content"`
			Timestamp int64           `json:"timestamp"`
		}
		if json.Unmarshal(msgRaw, &msg) != nil {
			continue
		}
		if at := piRoamEpochMs(msg.Timestamp); at.After(latest) {
			latest = at
		}
		parsed := extractMessageContent(msg.Content)
		if cleaned := cleanPiRoamUserText(parsed.text); cleaned != "" {
			handoffTexts = append(handoffTexts, cleaned)
		}
	}
	return entry.Kind, latest, handoffTexts, nil
}

// parsePiRoamEntry projects one Durable entry from `pi.harness.durable:entries`
// into turns, covering both native Pi Roam model messages and `ext.harness.step`
// external harness activity in one chronological stream.
func parsePiRoamEntry(entryID int64, raw []byte, builder *piRoamTurnBuilder) (time.Time, error) {
	var entry struct {
		Kind  string            `json:"kind"`
		Model []json.RawMessage `json:"model"`
		Data  json.RawMessage   `json:"data"`
	}
	if err := json.Unmarshal(raw, &entry); err != nil {
		return time.Time{}, fmt.Errorf("无法解析 Pi Roam Durable 条目：%w", err)
	}
	var latest time.Time
	recordAt := func(at time.Time) {
		if at.After(latest) {
			latest = at
		}
	}

	switch entry.Kind {
	case "pi.user", "pi.assistant", "pi.tool-result":
		for _, msgRaw := range entry.Model {
			var msg struct {
				Role         string          `json:"role"`
				Content      json.RawMessage `json:"content"`
				IsError      bool            `json:"isError"`
				StopReason   string          `json:"stopReason"`
				ErrorMessage string          `json:"errorMessage"`
				Timestamp    int64           `json:"timestamp"`
			}
			if json.Unmarshal(msgRaw, &msg) != nil {
				continue
			}
			at := piRoamEpochMs(msg.Timestamp)
			recordAt(at)
			parsed := extractMessageContent(msg.Content)
			switch msg.Role {
			case "user":
				if cleaned := cleanPiRoamUserText(parsed.text); cleaned != "" {
					builder.add(entryID, "user", cleaned, at)
				}
			case "assistant":
				builder.addAssistant(entryID, parsed.text, parsed.names, parsed.files, at)
				if msg.StopReason == "error" && strings.TrimSpace(msg.ErrorMessage) != "" {
					builder.addError(entryID, "tool", msg.ErrorMessage, parsed.files, at)
				}
			case "toolResult":
				snippet := errorSnippet(parsed.text)
				if msg.IsError && snippet == "" {
					snippet = parsed.text
				}
				if snippet != "" {
					builder.addError(entryID, "tool", snippet, parsed.files, at)
				}
			}
		}

	case "ext.harness.step":
		recordAt(parsePiRoamExtStep(entryID, entry.Data, builder))
	}
	return latest, nil
}

func parsePiRoamExtStep(entryID int64, raw json.RawMessage, builder *piRoamTurnBuilder) time.Time {
	if len(raw) == 0 {
		return time.Time{}
	}
	var step struct {
		Variant      string `json:"variant"`
		Kind         string `json:"kind"`
		ToolName     string `json:"toolName"`
		Title        string `json:"title"`
		Path         string `json:"path"`
		Command      string `json:"command"`
		Status       string `json:"status"`
		ExitCode     *int   `json:"exitCode"`
		ErrorMessage string `json:"errorMessage"`
		Output       string `json:"outputPreview"`
		StartedAt    int64  `json:"startedAt"`
		FinishedAt   int64  `json:"finishedAt"`
		Diffs        []struct {
			Path string `json:"path"`
		} `json:"diffs"`
		Items []struct {
			ToolName string `json:"toolName"`
			Title    string `json:"title"`
			Path     string `json:"path"`
			Status   string `json:"status"`
		} `json:"items"`
	}
	if json.Unmarshal(raw, &step) != nil {
		return time.Time{}
	}
	at := piRoamEpochMs(step.FinishedAt)
	if at.IsZero() {
		at = piRoamEpochMs(step.StartedAt)
	}

	switch step.Variant {
	case "step":
		var names, files []string
		toolLabel := firstNonEmpty(step.ToolName, step.Title, step.Kind)
		if toolLabel != "" {
			names = append(names, toolLabel)
		}
		if p := strings.TrimSpace(step.Path); p != "" {
			files = append(files, p)
		}
		for _, d := range step.Diffs {
			if p := strings.TrimSpace(d.Path); p != "" {
				files = append(files, p)
			}
		}
		if step.Command != "" {
			files = append(files, pathsFromText(step.Command)...)
		}
		builder.addToolsWithFiles(entryID, names, files, at)

		failed := step.Status == "failed" || step.Status == "denied" || (step.ExitCode != nil && *step.ExitCode != 0)
		snippet := strings.TrimSpace(step.ErrorMessage)
		if snippet == "" && failed {
			snippet = errorSnippet(step.Output)
			if snippet == "" {
				snippet = firstNonEmptyLine(step.Output)
			}
			if snippet == "" && step.ExitCode != nil && *step.ExitCode != 0 {
				snippet = fmt.Sprintf("%s exit code %d", firstNonEmpty(toolLabel, "tool"), *step.ExitCode)
			}
			if snippet == "" {
				statusLabel := firstNonEmpty(step.Status, "failed")
				label := firstNonEmpty(toolLabel, "tool")
				if target := strings.TrimSpace(step.Path); target != "" {
					snippet = fmt.Sprintf("%s %s (%s)", label, statusLabel, target)
				} else {
					snippet = fmt.Sprintf("%s %s", label, statusLabel)
				}
			}
		}
		if snippet != "" {
			builder.addError(entryID, "tool", snippet, files, at)
		}

	case "read_group":
		var names, files []string
		for _, item := range step.Items {
			if name := firstNonEmpty(item.ToolName, item.Title); name != "" {
				names = append(names, name)
			}
			if p := strings.TrimSpace(item.Path); p != "" {
				files = append(files, p)
			}
		}
		builder.addToolsWithFiles(entryID, names, files, at)
		for _, item := range step.Items {
			if item.Status != "failed" && item.Status != "denied" {
				continue
			}
			label := firstNonEmpty(item.ToolName, item.Title, "read")
			target := firstNonEmpty(item.Path, item.Title)
			msg := fmt.Sprintf("%s %s", label, item.Status)
			if target != "" && target != label {
				msg += ": " + target
			}
			var itemFiles []string
			if p := strings.TrimSpace(item.Path); p != "" {
				itemFiles = append(itemFiles, p)
			}
			builder.addError(entryID, "tool", msg, itemFiles, at)
		}
	}
	return at
}
