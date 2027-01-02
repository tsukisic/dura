package memory

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// The session readers are the read-only half of the memory补漏: every harness
// writes its own transcript under its own schema, and Dura reads those files
// as they are, never writes them and never asks the harness for a hook. A file
// is only ingested once it has been quiet for a while, because a session that
// is still open keeps appending, and a half-read turn is worse than a late one.
//
// The double-key watermark is (prefix fingerprint, byte offset): the offset says
// where reading stopped, the fingerprint of the first 4 KiB says whether the
// file is still the same file. A rewritten or rotated file changes the
// fingerprint and is read from zero again. Every failure is stored as
// retryable_error with an incremented counter; only a complete parse writes ok,
// so a transient read error can never hide a session forever.

const (
	sessionScanJob = "session_scan"

	sessionQuietPeriod = 10 * time.Minute
	sessionMaxRetry    = 5
	sessionPrefixBytes = 4 << 10

	sessionTurnTextLimit = 600
	sessionErrorLimit    = 300
	sessionErrorChars    = sessionErrorLimit * 4
	sessionSnippetBytes  = 6 << 10
	sessionTurnsPerEvent = 25
	sessionFilesLimit    = 12

	sessionTurnSnippetBytes  = 2048
	sessionErrorSnippetBytes = 1024

	sessionStatusOK        = "ok"
	sessionStatusRetry     = "retryable_error"
	sessionStatusScanned   = "scanned"
	sessionStatusActive    = "skipped_active"
	sessionStatusSame      = "skipped_unchanged"
	sessionStatusBaseline  = "skipped_baseline"
	sessionStatusTransient = "skipped_transient"
	sessionStatusDelegated = "skipped_delegated"
	sessionStatusGaveUp    = "gave_up"

	sessionBaselineKey = "_baseline"
)

// SessionTurn is one core turn of a transcript after noise removal: the words
// that were said, the tools that ran and, when it failed, the error head.
type SessionTurn struct {
	TurnSeq      int       `json:"turnSeq"`
	Role         string    `json:"role"`
	Text         string    `json:"text,omitempty"`
	ToolNames    []string  `json:"toolNames,omitempty"`
	Files        []string  `json:"files,omitempty"`
	ErrorSnippet string    `json:"errorSnippet,omitempty"`
	At           time.Time `json:"at,omitempty"`
}

// SessionTranscript is one session file reduced to its readable turns. Scope is
// resolved from Cwd with the same rules the CLI uses, so a session and an
// explicit memory from the same checkout land in one scope.
type SessionTranscript struct {
	Agent             string        `json:"agent"`
	SessionID         string        `json:"sessionId"`
	Path              string        `json:"path"`
	Cwd               string        `json:"cwd,omitempty"`
	Scope             string        `json:"scope,omitempty"`
	IsSubagent        bool          `json:"isSubagent,omitempty"`
	LastTurnAt        time.Time     `json:"lastTurnAt,omitempty"`
	FileSize          int64         `json:"fileSize"`
	PrefixFingerprint string        `json:"prefixFingerprint"`
	Turns             []SessionTurn `json:"turns,omitempty"`
}

// SessionSourceRoots is where the four file-backed harnesses keep their
// transcripts (Codex, Antigravity, Pi, Dura). It is a value, not a hard-coded
// path list, so a test points it at a temporary directory and never touches the
// real home directory. Pi Roam writes through /memory/ingest-turn instead of
// being scanned as a fifth SQLite transcript source.
type SessionSourceRoots struct {
	// Codex is ~/.codex/sessions (T3 Codex writes rollout-*.jsonl there too).
	Codex []string
	// Antigravity holds brain directories directly, both
	// ~/.gemini/antigravity-cli/brain and any T3 brain directory.
	Antigravity []string
	// AntigravityProvider holds provider roots whose children contain
	// */antigravity-acp/brain, as T3 keeps them.
	AntigravityProvider []string
	// Pi is ~/.pi/agent/sessions.
	Pi []string
	// Dura holds native Dura durable SQLite session roots (*.sqlite).
	Dura []string
}

// DefaultSessionSourceRoots is the real machine layout. A missing directory is
// simply skipped, so a harness that is not installed costs nothing.
func DefaultSessionSourceRoots() (SessionSourceRoots, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return SessionSourceRoots{}, err
	}
	t3Provider := filepath.Join(home, ".t3", "userdata", "providers", "antigravity")
	antigravity := []string{
		filepath.Join(home, ".gemini", "antigravity-cli", "brain"),
		filepath.Join(home, ".gemini", "antigravity-acp", "brain"),
	}
	// T3 keeps one provider identity per install; glob it now so the default
	// works with nothing else configured, and keep the provider root so a new
	// identity is picked up later.
	if entries, err := os.ReadDir(t3Provider); err == nil {
		for _, entry := range entries {
			if entry.IsDir() {
				antigravity = append(antigravity, filepath.Join(t3Provider, entry.Name(), "antigravity-acp", "brain"))
			}
		}
	}
	return SessionSourceRoots{
		Codex:               []string{filepath.Join(home, ".codex", "sessions")},
		Antigravity:         antigravity,
		AntigravityProvider: []string{t3Provider},
		// Pi CLI pushes completed turns directly via `dura hook pi turn-end`
		// (Mode A /memory/ingest-turn), so default background scans skip
		// ~/.pi/agent/sessions to avoid duplicate collection. Callers may still
		// populate SessionSourceRoots.Pi explicitly for manual backfills.
		Dura: []string{filepath.Join(home, ".dura", "sessions")},
	}, nil
}

// SessionScanOptions tunes one scan. Roots overrides the machine layout; a zero
// QuietPeriod ingests every session immediately, which is what a test and a
// manual `--scan-sessions` run want. Force reads a file that already reached
// the retry limit once more.
type SessionScanOptions struct {
	QuietPeriod        time.Duration
	Roots              *SessionSourceRoots
	Force              bool
	BaselineOnFirstRun bool
	FilterTransient    bool
	Now                time.Time
}

// SessionScanItem is one file's outcome, so a caller can explain what happened
// to a session instead of guessing from a count.
type SessionScanItem struct {
	Agent     string `json:"agent"`
	SessionID string `json:"sessionId"`
	Path      string `json:"path"`
	Scope     string `json:"scope,omitempty"`
	Status    string `json:"status"`
	Turns     int    `json:"turns,omitempty"`
	Events    int    `json:"events,omitempty"`
	Error     string `json:"error,omitempty"`
}

// SessionScanReport is the aggregate of one scan.
type SessionScanReport struct {
	Scanned          int               `json:"scanned"`
	SkippedActive    int               `json:"skippedActive"`
	SkippedUnchanged int               `json:"skippedUnchanged"`
	SkippedBaseline  int               `json:"skippedBaseline,omitempty"`
	SkippedTransient int               `json:"skippedTransient,omitempty"`
	SkippedDelegated int               `json:"skippedDelegated,omitempty"`
	GaveUp           int               `json:"gaveUp"`
	Retryable        int               `json:"retryable"`
	Events           int               `json:"events"`
	Sessions         []SessionScanItem `json:"sessions,omitempty"`
}

// watermark is one row of the watermarks table. The same shape serves the
// session cursor and the consolidator's three streams.
type watermark struct {
	JobID             string
	Key               string
	CursorTS          string
	CursorOffset      int64
	PrefixFingerprint string
	Status            string
	RetryCount        int
	LastError         string
	UpdatedAt         string
}

func loadWatermark(ctx context.Context, store *Store, jobID, key string) (watermark, bool, error) {
	if store == nil {
		return watermark{}, false, nil
	}
	row := watermark{JobID: jobID, Key: key}
	err := store.db.QueryRowContext(ctx, `SELECT COALESCE(cursor_ts, ''), COALESCE(cursor_offset, 0),
			COALESCE(prefix_fingerprint, ''), status, COALESCE(retry_count, 0),
			COALESCE(last_error, ''), COALESCE(updated_at, '')
		FROM watermarks WHERE job_id = ? AND key = ?`, jobID, key).
		Scan(&row.CursorTS, &row.CursorOffset, &row.PrefixFingerprint, &row.Status,
			&row.RetryCount, &row.LastError, &row.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return row, false, nil
	}
	if err != nil {
		return watermark{}, false, err
	}
	return row, true, nil
}

func saveWatermark(ctx context.Context, store *Store, row watermark) error {
	if store == nil {
		return nil
	}
	_, err := store.db.ExecContext(ctx, `INSERT INTO watermarks
			(job_id, key, cursor_ts, cursor_offset, prefix_fingerprint, status, retry_count, last_error, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(job_id, key) DO UPDATE SET cursor_ts = excluded.cursor_ts,
			cursor_offset = excluded.cursor_offset, prefix_fingerprint = excluded.prefix_fingerprint,
			status = excluded.status, retry_count = excluded.retry_count,
			last_error = excluded.last_error, updated_at = excluded.updated_at`,
		row.JobID, row.Key, row.CursorTS, row.CursorOffset, row.PrefixFingerprint,
		row.Status, row.RetryCount, row.LastError, row.UpdatedAt)
	return err
}

// recordWatermarkFailure updates retry metadata while preserving the last
// successful cursor, including when another scan advanced it in the meantime.
func recordWatermarkFailure(ctx context.Context, store *Store, jobID, key, status string, cause error, now time.Time) error {
	if store == nil {
		return nil
	}
	_, err := store.db.ExecContext(ctx, `INSERT INTO watermarks (job_id, key, status, retry_count, last_error, updated_at)
  VALUES (?, ?, ?, 1, ?, ?)
  ON CONFLICT(job_id, key) DO UPDATE SET status = excluded.status,
   retry_count = COALESCE(watermarks.retry_count, 0) + 1, last_error = excluded.last_error,
   updated_at = excluded.updated_at`, jobID, key, status, truncateBytes(oneLineText(cause.Error()), 500),
		now.UTC().Format(time.RFC3339))
	if err != nil {
		return fmt.Errorf("记录 %s/%s 的失败状态: %w", jobID, key, err)
	}
	return nil
}

// sessionSource is one file to read, with the agent whose schema it follows.
type sessionSource struct {
	Agent string
	Path  string
	// Meta is an optional sidecar that carries the session's cwd when the
	// transcript itself does not, as Antigravity's conversation metadata does.
	Meta string
}

// sessionSources enumerates every transcript under the roots. Roots that do not
// exist are skipped so a missing client does not break scans.
func (r SessionSourceRoots) sessionSources() ([]sessionSource, error) {
	var sources []sessionSource
	appendWalk := func(roots []string, agent string, match func(path string, entry fs.DirEntry) bool) error {
		for _, root := range roots {
			info, err := os.Stat(root)
			if err != nil || !info.IsDir() {
				continue
			}
			err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
				if err != nil {
					// A directory that vanished mid-walk is not fatal; a file that
					// cannot be read is reported by the reader instead.
					if entry != nil && entry.IsDir() {
						return filepath.SkipDir
					}
					return nil
				}
				if entry.IsDir() || !match(path, entry) {
					return nil
				}
				sources = append(sources, sessionSource{Agent: agent, Path: path})
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	}
	walkSpecs := []struct {
		roots  []string
		agent  string
		prefix string
	}{
		{r.Codex, "codex", "rollout-"},
		{r.Pi, "pi", ""},
	}
	for _, spec := range walkSpecs {
		if err := appendWalk(spec.roots, spec.agent, func(path string, entry fs.DirEntry) bool {
			base := entry.Name()
			return strings.HasPrefix(base, spec.prefix) && strings.HasSuffix(base, ".jsonl")
		}); err != nil {
			return nil, err
		}
	}
	for _, root := range r.Dura {
		info, err := os.Stat(root)
		if err != nil || !info.IsDir() {
			continue
		}
		err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				if entry != nil && entry.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			if entry.IsDir() {
				if entry.Name() == ".subagents" || strings.HasSuffix(entry.Name(), ".subagents") {
					return filepath.SkipDir
				}
				return nil
			}
			if strings.HasSuffix(entry.Name(), ".sqlite") {
				sources = append(sources, sessionSource{Agent: "dura", Path: path})
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	brainRoots := slices.Clone(r.Antigravity)
	for _, provider := range r.AntigravityProvider {
		matches, err := filepath.Glob(filepath.Join(provider, "*", "antigravity-acp", "brain"))
		if err != nil {
			continue
		}
		brainRoots = append(brainRoots, matches...)
	}
	slices.Sort(brainRoots)
	brainRoots = slices.Compact(brainRoots)
	for _, brain := range brainRoots {
		entries, err := os.ReadDir(brain)
		if err != nil {
			continue
		}
		// The metadata cache sits beside the brain directory and lists each
		// conversation's workspace. Most transcripts do not repeat the cwd, so
		// this is the only place a scope can come from for those sessions.
		cacheMeta := filepath.Join(filepath.Dir(brain), "cache", "conversation_metadata.json")
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			path := filepath.Join(brain, entry.Name(), ".system_generated", "logs", "transcript_full.jsonl")
			if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() {
				sources = append(sources, sessionSource{Agent: "antigravity", Path: path, Meta: cacheMeta})
			}
		}
	}
	sort.Slice(sources, func(i, j int) bool {
		if sources[i].Agent != sources[j].Agent {
			return sources[i].Agent < sources[j].Agent
		}
		return sources[i].Path < sources[j].Path
	})
	return sources, nil
}

// ScanSessions reads every quiet session file and journals the new turns as
// events. It is the entry point the CLI and the consolidator use.
func (e *MemoryEngine) ScanSessions(ctx context.Context, opts SessionScanOptions) (SessionScanReport, error) {
	if e == nil || e.store == nil {
		return SessionScanReport{}, errors.New("记忆存储未打开")
	}
	var roots SessionSourceRoots
	if opts.Roots != nil {
		roots = *opts.Roots
	} else {
		defaults, err := DefaultSessionSourceRoots()
		if err != nil {
			return SessionScanReport{}, err
		}
		roots = defaults
	}
	now := opts.Now
	if now.IsZero() {
		now = e.now()
	}
	scanner := sessionScanner{
		engine:             e,
		roots:              roots,
		now:                now,
		quiet:              opts.QuietPeriod,
		force:              opts.Force,
		baselineOnFirstRun: opts.BaselineOnFirstRun,
		filterTransient:    opts.FilterTransient,
	}
	return scanner.scan(ctx)
}

type sessionScanner struct {
	engine               *MemoryEngine
	roots                SessionSourceRoots
	now                  time.Time
	quiet                time.Duration
	force                bool
	baselineOnFirstRun   bool
	filterTransient      bool
	filterCacheTransient bool
	duraSource           DuraSessionSource
	agMetaCache          map[string]map[string]string
	scopeCache           map[string]string
	watermarks           map[string]watermark
	watermarksLoaded     bool
	pendingRoutes        map[string]struct{}
	routesLoaded         bool
}

func (s *sessionScanner) preloadScanState(ctx context.Context) error {
	if s.engine == nil || s.engine.store == nil {
		return nil
	}
	rows, err := s.engine.store.db.QueryContext(ctx, `SELECT key, COALESCE(cursor_ts, ''), COALESCE(cursor_offset, 0),
			COALESCE(prefix_fingerprint, ''), status, COALESCE(retry_count, 0),
			COALESCE(last_error, ''), COALESCE(updated_at, '')
		FROM watermarks WHERE job_id = ?`, sessionScanJob)
	if err != nil {
		return err
	}
	wms := make(map[string]watermark)
	for rows.Next() {
		row := watermark{JobID: sessionScanJob}
		if err := rows.Scan(&row.Key, &row.CursorTS, &row.CursorOffset, &row.PrefixFingerprint,
			&row.Status, &row.RetryCount, &row.LastError, &row.UpdatedAt); err != nil {
			_ = rows.Close()
			return err
		}
		wms[row.Key] = row
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	s.watermarks = wms
	s.watermarksLoaded = true

	rRows, err := s.engine.store.db.QueryContext(ctx, `SELECT DISTINCT session_id FROM route_events`)
	if err != nil {
		return err
	}
	pending := make(map[string]struct{})
	for rRows.Next() {
		var sid string
		if err := rRows.Scan(&sid); err != nil {
			_ = rRows.Close()
			return err
		}
		pending[sid] = struct{}{}
	}
	if err := errors.Join(rRows.Err(), rRows.Close()); err != nil {
		return err
	}
	s.pendingRoutes = pending
	s.routesLoaded = true
	return nil
}

func (s *sessionScanner) getWatermark(ctx context.Context, key string) (watermark, bool, error) {
	if s.watermarksLoaded {
		wm, ok := s.watermarks[key]
		return wm, ok, nil
	}
	return loadWatermark(ctx, s.engine.store, sessionScanJob, key)
}

func (s *sessionScanner) putWatermark(ctx context.Context, row watermark) error {
	if err := saveWatermark(ctx, s.engine.store, row); err != nil {
		return err
	}
	if s.watermarksLoaded && row.JobID == sessionScanJob {
		s.watermarks[row.Key] = row
	}
	return nil
}

func (s *sessionScanner) hasPendingRouteEvents(ctx context.Context, sessionID string) (bool, error) {
	if s.routesLoaded {
		_, ok := s.pendingRoutes[sessionID]
		return ok, nil
	}
	var pending bool
	err := s.engine.store.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM route_events WHERE session_id = ?)`,
		sessionID).Scan(&pending)
	return pending, err
}

func (s *sessionScanner) lookupAgMetaCwd(metaPath, sessionID string) string {
	if metaPath == "" || sessionID == "" {
		return ""
	}
	if s.agMetaCache == nil {
		s.agMetaCache = make(map[string]map[string]string)
	}
	table, loaded := s.agMetaCache[metaPath]
	if !loaded {
		table = loadAntigravityMetaMap(metaPath)
		s.agMetaCache[metaPath] = table
	}
	return table[sessionID]
}

func (s *sessionScanner) lookupScopeForCwd(cwd string) string {
	cwd = strings.TrimSpace(cwd)
	if cwd == "" {
		return ""
	}
	if s.scopeCache == nil {
		s.scopeCache = make(map[string]string)
	}
	if cached, ok := s.scopeCache[cwd]; ok {
		return cached
	}
	resolved := scopeForCwd(cwd)
	s.scopeCache[cwd] = resolved
	return resolved
}

func (s *sessionScanner) scan(ctx context.Context) (SessionScanReport, error) {
	report := SessionScanReport{}
	sources, err := s.roots.sessionSources()
	if err != nil {
		return report, err
	}
	if s.duraSessionSource() == nil {
		sources = slices.DeleteFunc(sources, func(source sessionSource) bool {
			return source.Agent == "dura"
		})
	}
	if err := s.preloadScanState(ctx); err != nil {
		return report, fmt.Errorf("预加载会话扫描状态: %w", err)
	}
	if s.baselineOnFirstRun && !s.force {
		_, found, err := s.getWatermark(ctx, sessionBaselineKey)
		if err != nil {
			return report, fmt.Errorf("读取会话扫描基线: %w", err)
		}
		if !found {
			return s.establishBaseline(ctx, sources)
		}
	}
	recordItem := func(item SessionScanItem) {
		switch item.Status {
		case sessionStatusScanned:
			report.Scanned++
		case sessionStatusActive:
			report.SkippedActive++
		case sessionStatusSame:
			report.SkippedUnchanged++
		case sessionStatusBaseline:
			report.SkippedBaseline++
		case sessionStatusTransient:
			report.SkippedTransient++
		case sessionStatusDelegated:
			report.SkippedDelegated++
		case sessionStatusGaveUp:
			report.GaveUp++
		case sessionStatusRetry:
			report.Retryable++
		}
		report.Events += item.Events
		report.Sessions = append(report.Sessions, item)
	}
	for _, source := range sources {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		recordItem(s.scanFile(ctx, source))
	}
	return report, nil
}

// establishBaseline marks every transcript that already existed when session
// scanning was first enabled as read up to its current byte offset, so turning
// on scanning never replays months of historical conversations.
func (s *sessionScanner) establishBaseline(ctx context.Context, sources []sessionSource) (SessionScanReport, error) {
	report := SessionScanReport{}
	stamp := s.now.UTC().Format(time.RFC3339)
	for _, source := range sources {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if source.Agent == "dura" {
			if s.duraSessionSource() == nil {
				continue
			}
			item, ok, err := s.baselineDuraSession(ctx, source, stamp)
			if err != nil {
				return report, err
			}
			if ok {
				report.SkippedBaseline++
				report.Sessions = append(report.Sessions, item)
			}
			continue
		}
		item := SessionScanItem{Agent: source.Agent, Path: source.Path, SessionID: sessionIDForPath(source.Agent, source.Path)}
		info, err := os.Stat(source.Path)
		if err != nil {
			continue
		}
		fingerprint, err := prefixFingerprint(source.Path)
		if err != nil {
			continue
		}
		key := source.Agent + "/" + item.SessionID
		cursorTS := info.ModTime().UTC().Format(time.RFC3339)
		if err := saveWatermark(ctx, s.engine.store, watermark{
			JobID:             sessionScanJob,
			Key:               key,
			CursorOffset:      info.Size(),
			CursorTS:          cursorTS,
			PrefixFingerprint: fingerprint,
			Status:            sessionStatusOK,
			UpdatedAt:         stamp,
		}); err != nil {
			return report, err
		}
		item.Status = sessionStatusBaseline
		report.SkippedBaseline++
		report.Sessions = append(report.Sessions, item)
	}
	if err := saveWatermark(ctx, s.engine.store, watermark{
		JobID:     sessionScanJob,
		Key:       sessionBaselineKey,
		CursorTS:  stamp,
		Status:    sessionStatusOK,
		UpdatedAt: stamp,
	}); err != nil {
		return report, err
	}
	return report, nil
}

// isDelegatedSubagentMessage identifies prompts dispatched by an orchestrator
// (such as T3 Code delegate_task) to a worker/review subagent rather than a
// human user. Subagent sessions duplicate the parent session's work and often
// record intermediate snapshots before the parent completes, so Stage 1 skips
// them instead of ingesting them as standalone user sessions.
func isDelegatedSubagentMessage(text string) bool {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return false
	}
	return strings.Contains(trimmed, "[T3 Code: the agent in T3 thread ") &&
		strings.Contains(trimmed, "sent this message, not the user.]")
}

// isSystemOriginPrompt reports whether raw or normalized text came from a
// delegated subagent, task wakeup, PR/title callback, or subagent notification
// (not a human prompt). Session-level delegation skips use this predicate so a
// human session that starts with a bare slash command is never permanently
// discarded as delegated.
func isSystemOriginPrompt(raw, normalized string) bool {
	for _, text := range []string{raw, normalized} {
		trimmed := strings.TrimSpace(text)
		if trimmed == "" {
			continue
		}
		if isDelegatedSubagentMessage(trimmed) {
			return true
		}
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, "delegated task ") {
			return true
		}
		if strings.Contains(lower, "[completed]") &&
			(strings.Contains(lower, "t3-thread://") || strings.Contains(lower, "task_status") || strings.Contains(lower, "node:delegated-task:")) {
			return true
		}
		if strings.Contains(lower, "update on pull request #") ||
			strings.Contains(lower, "generate a title for this conversation:") ||
			strings.Contains(lower, "<subagent_notification>") {
			return true
		}
	}
	return false
}

// isNonHumanOrSystemPrompt recognizes system-origin prompts plus bare single-
// token slash control commands (e.g. /compact, /clear) that should skip
// per-turn hook routing without opening memory. Slash commands carrying a
// request body (e.g. "/plan refactor router") remain human prompts.
func isNonHumanOrSystemPrompt(raw, normalized string) bool {
	if isSystemOriginPrompt(raw, normalized) {
		return true
	}
	for _, text := range []string{raw, normalized} {
		if isSlashControlCommand(text) {
			return true
		}
	}
	return false
}

func isSlashControlCommand(text string) bool {
	trimmed := strings.TrimSpace(text)
	if len(trimmed) < 2 || strings.ContainsAny(trimmed, "\r\n") || trimmed[0] != '/' {
		return false
	}
	next := trimmed[1]
	if (next < 'a' || next > 'z') && (next < 'A' || next > 'Z') {
		return false
	}
	for i := 2; i < len(trimmed); i++ {
		ch := trimmed[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			continue
		}
		return false
	}
	return true
}

// isDelegatedSubagentTranscript reports whether the session's first non-empty
// user turn is a delegated subagent or system callback transcript.
func isDelegatedSubagentTranscript(turns []SessionTurn) bool {
	for _, turn := range turns {
		if turn.Role != "user" {
			continue
		}
		text := strings.TrimSpace(turn.Text)
		if text == "" {
			continue
		}
		return isSystemOriginPrompt(text, normalizeHostPrompt("", text))
	}
	return false
}

func cleanSlashPath(path string) string {
	return filepath.ToSlash(filepath.Clean(strings.TrimSpace(path)))
}

func isAlwaysTransientPathString(clean string) bool {
	if clean == "" || clean == "." {
		return false
	}
	if strings.Contains(clean, "/scratchpad/") || strings.HasSuffix(clean, "/scratchpad") {
		return true
	}
	if strings.Contains(clean, "/.t3/caches/") || strings.HasSuffix(clean, "/.t3/caches") {
		return true
	}
	if strings.Contains(clean, "/.t3/scratch/") || strings.HasSuffix(clean, "/.t3/scratch") {
		return true
	}
	return false
}

func isTempPathString(clean string) bool {
	for _, prefix := range []string{"/tmp", "/private/tmp", "/var/folders", "/private/var/folders"} {
		if clean == prefix || strings.HasPrefix(clean, prefix+"/") {
			return true
		}
	}
	return false
}

// isTransientSessionPath reports scratch and temp workspaces that should never
// become long-term project scopes when scanning real machine transcripts.
func isTransientSessionPath(cwd, scope string) bool {
	check := func(p string) bool {
		if strings.TrimSpace(p) == "" {
			return false
		}
		clean := cleanSlashPath(p)
		return isAlwaysTransientPathString(clean) || isTempPathString(clean)
	}
	if check(cwd) {
		return true
	}
	if dir, ok := strings.CutPrefix(scope, "project:dir:"); ok {
		return check(dir)
	}
	return false
}

// isAlwaysTransientSessionPath matches only scratch/cache workspaces that stay
// transient even when a hook opts into temp-directory sessions.
func isAlwaysTransientSessionPath(cwd, scope string) bool {
	check := func(p string) bool {
		if strings.TrimSpace(p) == "" {
			return false
		}
		return isAlwaysTransientPathString(cleanSlashPath(p))
	}
	if check(cwd) {
		return true
	}
	if dir, ok := strings.CutPrefix(scope, "project:dir:"); ok {
		return check(dir)
	}
	return false
}

// scanFile is the whole double-key protocol for one file.
func (s *sessionScanner) scanFile(ctx context.Context, source sessionSource) SessionScanItem {
	return s.scanOpenFile(ctx, source, nil, nil)
}

// scanOpenFile executes the double-key scan protocol using an already-opened
// *os.File when provided (eliminating re-open TOCTOU for Stop-hook tail reads).
func (s *sessionScanner) scanOpenFile(ctx context.Context, source sessionSource, openFile *os.File, openInfo os.FileInfo) SessionScanItem {
	if source.Agent == "dura" {
		if s.duraSessionSource() == nil {
			return SessionScanItem{Agent: "dura", Path: source.Path, SessionID: sessionIDForPath("dura", source.Path)}
		}
		return s.scanDuraSession(ctx, source)
	}
	item := SessionScanItem{Agent: source.Agent, Path: source.Path, SessionID: sessionIDForPath(source.Agent, source.Path)}
	key := source.Agent + "/" + item.SessionID
	if s.engine != nil {
		unlock := s.engine.lockSessionScan(key)
		defer unlock()
	}
	failItem := func(err error, record bool) SessionScanItem {
		item.Status = sessionStatusRetry
		if record {
			err = errors.Join(err, recordWatermarkFailure(ctx, s.engine.store, sessionScanJob,
				item.Agent+"/"+item.SessionID, sessionStatusRetry, err, s.now))
		}
		item.Error = err.Error()
		return item
	}
	file := openFile
	if file == nil {
		opened, err := os.Open(source.Path)
		if err != nil {
			return failItem(err, true)
		}
		defer func() { _ = opened.Close() }()
		file = opened
	}
	info := openInfo
	if info == nil {
		var err error
		info, err = file.Stat()
		if err != nil {
			return failItem(err, true)
		}
	}
	size := info.Size()
	fingerprint, err := prefixFingerprintFromFile(file, sessionPrefixBytes)
	if err != nil {
		return failItem(err, true)
	}
	previous, found, err := s.getWatermark(ctx, key)
	if err != nil {
		return failItem(err, false)
	}
	if found && previous.Status == sessionStatusRetry && previous.RetryCount >= sessionMaxRetry && !s.force {
		item.Status = sessionStatusGaveUp
		item.Error = previous.LastError
		return item
	}
	if s.engine != nil && s.engine.store != nil {
		skipped, skipErr := s.engine.routeStateSkipped(ctx, item.SessionID)
		if skipErr != nil {
			return failItem(skipErr, true)
		}
		if skipped {
			next := watermark{
				JobID:             sessionScanJob,
				Key:               key,
				CursorOffset:      size,
				CursorTS:          info.ModTime().UTC().Format(time.RFC3339),
				PrefixFingerprint: fingerprint,
				Status:            sessionStatusDelegated,
				UpdatedAt:         s.now.UTC().Format(time.RFC3339),
			}
			if err := s.putWatermark(ctx, next); err != nil {
				return failItem(err, false)
			}
			item.Status = sessionStatusDelegated
			return item
		}
		if source.Agent == "pi" {
			hasDirect, dupErr := s.hasDirectTurnEvents(ctx, "session:pi", item.SessionID)
			if dupErr != nil {
				return failItem(dupErr, true)
			}
			if hasDirect {
				next := watermark{
					JobID:             sessionScanJob,
					Key:               key,
					CursorOffset:      size,
					CursorTS:          info.ModTime().UTC().Format(time.RFC3339),
					PrefixFingerprint: fingerprint,
					Status:            sessionStatusOK,
					UpdatedAt:         s.now.UTC().Format(time.RFC3339),
				}
				if err := s.putWatermark(ctx, next); err != nil {
					return failItem(err, false)
				}
				item.Status = sessionStatusSame
				return item
			}
		}
	}
	prefixSame, err := prefixMatchesPrevious(file, size, fingerprint, previous)
	if err != nil {
		return failItem(err, true)
	}
	if found && previous.Status == sessionStatusDelegated && prefixSame && !s.force {
		if previous.CursorOffset >= size && !info.ModTime().Truncate(time.Second).After(parseSessionTime(previous.CursorTS)) {
			item.Status = sessionStatusDelegated
			return item
		}
		next := watermark{
			JobID:             sessionScanJob,
			Key:               key,
			CursorOffset:      size,
			CursorTS:          info.ModTime().UTC().Format(time.RFC3339),
			PrefixFingerprint: fingerprint,
			Status:            sessionStatusDelegated,
			UpdatedAt:         s.now.UTC().Format(time.RFC3339),
		}
		if err := s.putWatermark(ctx, next); err != nil {
			return failItem(err, false)
		}
		item.Status = sessionStatusDelegated
		return item
	}
	startAt := previous.CursorOffset
	if !found || !prefixSame || previous.Status == sessionStatusRetry || s.force {
		// A new file, a rewritten file or a file that failed before is read from
		// the beginning: the earlier bytes may say something different now.
		startAt = 0
	}
	if found && previous.Status == sessionStatusOK && prefixSame &&
		previous.CursorOffset >= size && !info.ModTime().Truncate(time.Second).After(parseSessionTime(previous.CursorTS)) {
		item.Status = sessionStatusSame
		return item
	}
	transcript, err := readSessionFromFile(file, source.Agent, source.Path, source.Meta, startAt, info, fingerprint, s.lookupAgMetaCwd, s.lookupScopeForCwd)
	if err != nil {
		return failItem(err, true)
	}
	if s.engine != nil && s.engine.store != nil && transcript.SessionID != "" && transcript.SessionID != item.SessionID {
		skipped, skipErr := s.engine.routeStateSkipped(ctx, transcript.SessionID)
		if skipErr != nil {
			return failItem(skipErr, true)
		}
		if skipped {
			lastTurnAt := transcript.LastTurnAt
			if lastTurnAt.IsZero() {
				lastTurnAt = info.ModTime()
			}
			next := watermark{
				JobID:             sessionScanJob,
				Key:               key,
				CursorOffset:      transcript.FileSize,
				CursorTS:          lastTurnAt.UTC().Format(time.RFC3339),
				PrefixFingerprint: transcript.PrefixFingerprint,
				Status:            sessionStatusDelegated,
				UpdatedAt:         s.now.UTC().Format(time.RFC3339),
			}
			if err := s.putWatermark(ctx, next); err != nil {
				return failItem(err, false)
			}
			item.Status = sessionStatusDelegated
			return item
		}
		if source.Agent == "pi" {
			hasDirect, dupErr := s.hasDirectTurnEvents(ctx, "session:pi", transcript.SessionID)
			if dupErr != nil {
				return failItem(dupErr, true)
			}
			if hasDirect {
				lastTurnAt := transcript.LastTurnAt
				if lastTurnAt.IsZero() {
					lastTurnAt = info.ModTime()
				}
				next := watermark{
					JobID:             sessionScanJob,
					Key:               key,
					CursorOffset:      transcript.FileSize,
					CursorTS:          lastTurnAt.UTC().Format(time.RFC3339),
					PrefixFingerprint: transcript.PrefixFingerprint,
					Status:            sessionStatusOK,
					UpdatedAt:         s.now.UTC().Format(time.RFC3339),
				}
				if err := s.putWatermark(ctx, next); err != nil {
					return failItem(err, false)
				}
				item.Status = sessionStatusSame
				return item
			}
		}
	}
	if transcript.IsSubagent || (startAt == 0 && isDelegatedSubagentTranscript(transcript.Turns)) {
		lastTurnAt := transcript.LastTurnAt
		if lastTurnAt.IsZero() {
			lastTurnAt = info.ModTime()
		}
		next := watermark{
			JobID:             sessionScanJob,
			Key:               key,
			CursorOffset:      transcript.FileSize,
			CursorTS:          lastTurnAt.UTC().Format(time.RFC3339),
			PrefixFingerprint: transcript.PrefixFingerprint,
			Status:            sessionStatusDelegated,
			UpdatedAt:         s.now.UTC().Format(time.RFC3339),
		}
		if err := s.putWatermark(ctx, next); err != nil {
			return failItem(err, false)
		}
		item.Status = sessionStatusDelegated
		return item
	}
	if transcript.Scope == "" && s.engine != nil && s.engine.store != nil {
		// Hooks already resolved the exact repository scope when the session ran;
		// reuse it when a tail read or stale metadata cache left scope empty.
		var hookScope string
		if err := s.engine.store.db.QueryRowContext(ctx,
			`SELECT scope FROM route_state WHERE session_id = ?`,
			item.SessionID).Scan(&hookScope); err == nil && strings.TrimSpace(hookScope) != "" {
			transcript.Scope = strings.TrimSpace(hookScope)
		}
	}
	item.Scope = transcript.Scope
	lastTurnAt := transcript.LastTurnAt
	if lastTurnAt.IsZero() {
		// A tail read with no new turn still has to move the cursor's time
		// forward, or the next scan would read the same empty tail again.
		lastTurnAt = info.ModTime()
		if previousTime := parseSessionTime(previous.CursorTS); previousTime.After(lastTurnAt) {
			lastTurnAt = previousTime
		}
	}
	if s.quiet > 0 && s.now.Sub(lastTurnAt) < s.quiet {
		item.Status = sessionStatusActive
		return item
	}
	next := watermark{JobID: sessionScanJob, Key: key, CursorOffset: transcript.FileSize,
		CursorTS: lastTurnAt.UTC().Format(time.RFC3339), PrefixFingerprint: transcript.PrefixFingerprint,
		Status: sessionStatusOK, UpdatedAt: s.now.UTC().Format(time.RFC3339)}
	transient := s.filterTransient && isTransientSessionPath(transcript.Cwd, transcript.Scope)
	if !transient && s.filterCacheTransient && isAlwaysTransientSessionPath(transcript.Cwd, transcript.Scope) {
		transient = true
	}
	if transient {
		if err := s.putWatermark(ctx, next); err != nil {
			return failItem(err, false)
		}
		item.Status = sessionStatusTransient
		return item
	}
	item.Turns = len(transcript.Turns)
	written, stale, err := s.commitScannedSession(ctx, transcript, startAt, previous, found, next)
	if err != nil {
		return failItem(err, true)
	}
	if stale {
		item.Turns = 0
		item.Status = sessionStatusSame
		return item
	}
	item.Events = written
	item.Status = sessionStatusScanned
	return item
}

type txRollbacker interface {
	Rollback() error
}

func rollbackTx(tx txRollbacker, retErr *error) {
	if rbErr := tx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
		*retErr = errors.Join(*retErr, fmt.Errorf("rollback event write transaction: %w", rbErr))
	}
}

func (s *sessionScanner) hasDirectTurnEvents(ctx context.Context, source, sessionID string) (bool, error) {
	if s.engine == nil || s.engine.store == nil || sessionID == "" {
		return false, nil
	}
	var exists int
	err := s.engine.store.db.QueryRowContext(ctx,
		`SELECT 1 FROM events WHERE source = ? AND session_id = ? AND id LIKE 'turn_%' LIMIT 1`,
		source, sessionID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return exists == 1, nil
}

// commitScannedSession atomically checks that no concurrent scanner advanced
// past startOffset, writes chunked events, and advances the watermark in one
// SQLite transaction.
func (s *sessionScanner) commitScannedSession(
	ctx context.Context,
	transcript SessionTranscript,
	startOffset int64,
	previous watermark,
	hadPrevious bool,
	next watermark,
) (written int, stale bool, retErr error) {
	if s.engine == nil || s.engine.store == nil {
		return 0, false, nil
	}
	tx, err := s.engine.store.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	committed := false
	defer func() {
		if !committed {
			rollbackTx(tx, &retErr)
		}
	}()

	if !s.force {
		var curStatus, curFP string
		var curOffset int64
		rowErr := tx.QueryRowContext(ctx,
			`SELECT COALESCE(status, ''), COALESCE(cursor_offset, 0), COALESCE(prefix_fingerprint, '') FROM watermarks WHERE job_id = ? AND key = ?`,
			next.JobID, next.Key).Scan(&curStatus, &curOffset, &curFP)
		if rowErr != nil && !errors.Is(rowErr, sql.ErrNoRows) {
			return 0, false, rowErr
		}
		if rowErr == nil {
			if curStatus == sessionStatusDelegated {
				return 0, true, nil
			}
			if curStatus == sessionStatusOK {
				prevOffset := int64(0)
				if hadPrevious {
					prevOffset = previous.CursorOffset
				}
				if curOffset > prevOffset && curOffset > startOffset {
					return 0, true, nil
				}
				if curOffset >= next.CursorOffset && curFP == next.PrefixFingerprint && len(transcript.Turns) > 0 && startOffset < curOffset {
					return 0, true, nil
				}
			}
		}
	}

	chunks := chunkTurnsForEvents(transcript)
	if len(chunks) > 0 {
		stmt, err := tx.PrepareContext(ctx, `INSERT OR IGNORE INTO events
				(id, source, kind, scope, repo, cwd, branch, commit_sha, session_id, turn_seq, ts, payload_ref, body, created_at)
			VALUES (?, ?, 'transcript', ?, ?, ?, '', '', ?, ?, ?, ?, ?, ?)`)
		if err != nil {
			return 0, false, err
		}
		defer func() { _ = stmt.Close() }()

		for index, turns := range chunks {
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}
			body := renderSessionSnippet(transcript, turns)
			if body == "" {
				continue
			}
			id := sessionEventID(transcript, startOffset, index)
			scope := transcript.Scope
			if scope == "" {
				scope = memoryGlobalScope
			}
			ts := turns[len(turns)-1].At
			if ts.IsZero() {
				ts = transcript.LastTurnAt
			}
			if ts.IsZero() {
				ts = s.now
			}
			stamp := ts.UTC().Format(time.RFC3339)
			payloadRef := fmt.Sprintf("session:%s/%s#%d", transcript.Agent, transcript.SessionID, startOffset)
			if len(chunks) > 1 {
				payloadRef = fmt.Sprintf("%s/%d", payloadRef, index)
			}
			repo := strings.TrimPrefix(scope, "project:")
			repo = strings.TrimPrefix(repo, "dir:")
			result, err := stmt.ExecContext(ctx,
				id, "session:"+transcript.Agent, scope, repo, transcript.Cwd,
				transcript.SessionID, turns[len(turns)-1].TurnSeq, stamp, payloadRef, body, stamp)
			if err != nil {
				return 0, false, err
			}
			affected, err := result.RowsAffected()
			if err != nil {
				return 0, false, err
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
		next.JobID, next.Key, next.CursorTS, next.CursorOffset, next.PrefixFingerprint,
		next.Status, next.RetryCount, next.LastError, next.UpdatedAt); err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	committed = true
	if s.watermarksLoaded && next.JobID == sessionScanJob {
		s.watermarks[next.Key] = next
	}
	return written, false, nil
}

// chunkTurnsForEvents groups turns into events bounded by both turn count
// (sessionTurnsPerEvent) and rendered snippet byte budget (sessionSnippetBytes)
// so a dense burst of turns does not drop trailing user inputs before Stage 1.
func chunkTurnsForEvents(transcript SessionTranscript) [][]SessionTurn {
	if len(transcript.Turns) == 0 {
		return nil
	}
	var chunks [][]SessionTurn
	start := 0
	for start < len(transcript.Turns) {
		end := start + 1
		limit := min(len(transcript.Turns), start+sessionTurnsPerEvent)
		for end < limit {
			candidate := transcript.Turns[start : end+1]
			if len(renderSessionSnippetRaw(transcript, candidate)) > sessionSnippetBytes {
				break
			}
			end++
		}
		chunks = append(chunks, transcript.Turns[start:end])
		start = end
	}
	return chunks
}

func sessionEventID(transcript SessionTranscript, startOffset int64, chunk int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%d\x00%d",
		transcript.Agent, transcript.SessionID, transcript.PrefixFingerprint, startOffset, chunk)))
	return "s_" + hex.EncodeToString(sum[:8])
}

// renderSessionSnippet is the text a later consolidation reads: who said what,
// which tools ran and how a turn failed, with the long tool output gone.
func renderSessionSnippet(transcript SessionTranscript, turns []SessionTurn) string {
	return truncateBytes(renderSessionSnippetRaw(transcript, turns), sessionSnippetBytes)
}

func renderSessionSnippetRaw(transcript SessionTranscript, turns []SessionTurn) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[session %s/%s] cwd=%s\n", transcript.Agent, transcript.SessionID, transcript.Cwd)
	for _, turn := range turns {
		if turn.Text == "" && len(turn.ToolNames) == 0 && turn.ErrorSnippet == "" {
			continue
		}
		stamp := ""
		if !turn.At.IsZero() {
			stamp = turn.At.UTC().Format("2006-01-02T15:04Z") + " "
		}
		fmt.Fprintf(&b, "%sturn %d %s", stamp, turn.TurnSeq, turn.Role)
		if len(turn.ToolNames) > 0 {
			b.WriteString(" [tools: " + strings.Join(turn.ToolNames, ", ") + "]")
		}
		b.WriteString(": ")
		if turn.Text != "" {
			text := sanitizeMemoryPayload(turn.Text)
			text = truncateHeadTailBytes(text, sessionTurnSnippetBytes)
			b.WriteString(oneLineText(text))
		}
		if turn.ErrorSnippet != "" {
			if turn.Text != "" {
				b.WriteString(" ")
			}
			errSnippet := sanitizeMemoryPayload(turn.ErrorSnippet)
			errSnippet = truncateHeadTailBytes(errSnippet, sessionErrorSnippetBytes)
			b.WriteString("ERROR " + oneLineText(errSnippet))
		}
		b.WriteString("\n")
	}
	if len(turns) > 0 {
		fmt.Fprintf(&b, "(turns %d-%d, cursor %d)\n", turns[0].TurnSeq, turns[len(turns)-1].TurnSeq,
			transcript.FileSize)
	}
	return b.String()
}

// prefixFingerprint hashes the first 4 KiB of a file: a rotation or rewrite
// changes it, and appending to a file does not.
func prefixFingerprint(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = file.Close() }()
	return prefixFingerprintFromFile(file, sessionPrefixBytes)
}

func prefixFingerprintFromFile(file *os.File, maxBytes int64) (string, error) {
	if maxBytes <= 0 || maxBytes > sessionPrefixBytes {
		maxBytes = sessionPrefixBytes
	}
	buffer := make([]byte, maxBytes)
	r := io.NewSectionReader(file, 0, maxBytes)
	n, err := io.ReadFull(r, buffer)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return "", err
	}
	sum := sha256.Sum256(buffer[:n])
	return hex.EncodeToString(sum[:]), nil
}

// prefixMatchesPrevious checks whether the file prefix still matches a saved
// watermark. When the previous scan ended before sessionPrefixBytes (4 KiB),
// appending extends the 4 KiB hash, so we verify the previously hashed prefix
// of length previous.CursorOffset instead of forcing a full re-read from 0.
func prefixMatchesPrevious(file *os.File, size int64, currentFingerprint string, previous watermark) (bool, error) {
	if previous.PrefixFingerprint == "" {
		return false, nil
	}
	if previous.PrefixFingerprint == currentFingerprint {
		return true, nil
	}
	if previous.CursorOffset > 0 && previous.CursorOffset < sessionPrefixBytes && size >= previous.CursorOffset {
		priorPrefix, err := prefixFingerprintFromFile(file, previous.CursorOffset)
		if err != nil {
			return false, err
		}
		return priorPrefix == previous.PrefixFingerprint, nil
	}
	return false, nil
}

// uuidSuffixPattern is the trailing uuid of a rollout file name.
var uuidSuffixPattern = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func sessionIDForPath(agent, path string) string {
	switch agent {
	case "antigravity":
		// <brain>/<id>/.system_generated/logs/transcript_full.jsonl
		dir := filepath.Dir(filepath.Dir(filepath.Dir(path)))
		if id := filepath.Base(dir); id != "" && id != "." && id != string(filepath.Separator) {
			return id
		}
		return strings.TrimSuffix(filepath.Base(path), ".jsonl")
	case "codex":
		// rollout-<date>T<time>-<uuid>.jsonl carries the uuid last, but the uuid
		// itself has dashes, so the id is matched as a whole.
		base := strings.TrimSuffix(filepath.Base(path), ".jsonl")
		if match := uuidSuffixPattern.FindString(base); match != "" {
			return match
		}
		return strings.TrimPrefix(base, "rollout-")
	case "pi":
		base := strings.TrimSuffix(filepath.Base(path), ".jsonl")
		if match := uuidSuffixPattern.FindString(base); match != "" {
			return match
		}
		return base
	case "dura":
		return strings.TrimSuffix(filepath.Base(path), ".sqlite")
	}
	return strings.TrimSuffix(filepath.Base(path), ".jsonl")
}

// readSession reads one transcript from offset. A reader is chosen by agent and
// returns the turns found after that offset plus the offset of the last complete
// line, so a half-written trailing line is read again next time.
func readSession(agent, path string, offset int64) (SessionTranscript, error) {
	return readSessionWithMeta(agent, path, "", offset)
}

// readSessionWithMeta is readSession plus the optional sidecar metadata file.
func readSessionWithMeta(agent, path, metaPath string, offset int64) (SessionTranscript, error) {
	return readSessionWithMetaCached(agent, path, metaPath, offset, nil, "", antigravityMetaCwd, scopeForCwd)
}

func readSessionWithMetaCached(
	agent, path, metaPath string,
	offset int64,
	info os.FileInfo,
	fingerprint string,
	lookupAgMeta func(metaPath, sessionID string) string,
	lookupScope func(cwd string) string,
) (SessionTranscript, error) {
	file, err := os.Open(path)
	if err != nil {
		return SessionTranscript{}, err
	}
	defer func() { _ = file.Close() }()
	return readSessionFromFile(file, agent, path, metaPath, offset, info, fingerprint, lookupAgMeta, lookupScope)
}

func readSessionFromFile(
	file *os.File,
	agent, path, metaPath string,
	offset int64,
	info os.FileInfo,
	fingerprint string,
	lookupAgMeta func(metaPath, sessionID string) string,
	lookupScope func(cwd string) string,
) (SessionTranscript, error) {
	if info == nil {
		var err error
		info, err = file.Stat()
		if err != nil {
			return SessionTranscript{}, err
		}
	}
	if fingerprint == "" {
		var err error
		fingerprint, err = prefixFingerprintFromFile(file, sessionPrefixBytes)
		if err != nil {
			return SessionTranscript{}, err
		}
	}
	transcript := SessionTranscript{Agent: agent, SessionID: sessionIDForPath(agent, path), Path: path,
		FileSize: info.Size(), PrefixFingerprint: fingerprint}
	priorLines, err := lineNumberAtOffsetFromFile(file, offset)
	if err != nil {
		return transcript, err
	}
	lineHandler, ok := sessionLineHandlers[agent]
	if !ok {
		return transcript, fmt.Errorf("未知的会话来源 %q", agent)
	}
	builder := newTurnBuilder(priorLines)
	var headLines [][]byte
	captureHead := offset == 0
	consumed, err := scanJSONLinesFromFile(file, offset, func(line []byte) error {
		if captureHead && len(headLines) < 7 {
			headLines = append(headLines, bytes.Clone(line))
		}
		return lineHandler(line, builder, &transcript)
	})
	if err != nil {
		return transcript, err
	}
	transcript.FileSize = consumed
	if consumed == 0 {
		transcript.PrefixFingerprint = ""
	} else if (consumed < sessionPrefixBytes || info.Size() < sessionPrefixBytes) && consumed != info.Size() {
		consumedFP, err := prefixFingerprintFromFile(file, min(consumed, sessionPrefixBytes))
		if err != nil {
			return transcript, err
		}
		transcript.PrefixFingerprint = consumedFP
	}
	transcript.Turns = builder.finished()
	transcript.LastTurnAt = lastTurnTime(transcript.Turns)
	var meta sessionMeta
	if captureHead {
		meta = parseSessionMetaLines(agent, headLines)
	} else {
		meta, err = readSessionMetaFromFile(file, agent)
		if err != nil {
			return transcript, err
		}
	}
	transcript.SessionID = meta.sessionID
	if transcript.SessionID == "" {
		transcript.SessionID = sessionIDForPath(agent, path)
	}
	transcript.IsSubagent = meta.isSubagent
	if meta.cwd != "" {
		transcript.Cwd = meta.cwd
	}
	if transcript.Cwd == "" && metaPath != "" && agent == "antigravity" {
		transcript.Cwd = lookupAgMeta(metaPath, transcript.SessionID)
	}
	transcript.Scope = lookupScope(transcript.Cwd)
	return transcript, nil
}

func loadAntigravityMetaMap(metaPath string) map[string]string {
	data, err := os.ReadFile(metaPath)
	if err != nil {
		return nil
	}
	var meta struct {
		Conversations map[string]struct {
			Summary struct {
				WorkspaceURIs []string `json:"WorkspaceURIs"`
			} `json:"summary"`
		} `json:"conversations"`
	}
	if json.Unmarshal(data, &meta) != nil {
		return nil
	}
	out := make(map[string]string, len(meta.Conversations))
	for id, entry := range meta.Conversations {
		for _, uri := range entry.Summary.WorkspaceURIs {
			if path, ok := strings.CutPrefix(uri, "file://"); ok && path != "" {
				out[id] = path
				break
			}
		}
	}
	return out
}

// antigravityMetaCwd reads one conversation's workspace from the metadata
// cache. A metadata file that is missing or unreadable is not an error: the
// session still has its turns, it simply has no scope.
func antigravityMetaCwd(metaPath, sessionID string) string {
	if sessionID == "" {
		return ""
	}
	return loadAntigravityMetaMap(metaPath)[sessionID]
}

// scopeForCwd resolves a session's scope with the same rules `memory add` uses,
// so a session and an explicit entry from the same checkout land in one scope.
// A session whose cwd is unknown keeps an empty scope and is filed under global.
func scopeForCwd(cwd string) string {
	cwd = strings.TrimSpace(cwd)
	if cwd == "" {
		return ""
	}
	dir, err := resolveCwd(cwd)
	if err != nil {
		return ""
	}
	if checkout := detectGitCheckout(dir); checkout != nil {
		if scope := normalizeRemoteURL(checkout.Remote); scope != "" {
			return scope
		}
		return "project:dir:" + checkout.RepoRoot
	}
	return "project:dir:" + dir
}

func lastTurnTime(turns []SessionTurn) time.Time {
	var last time.Time
	for _, turn := range turns {
		if turn.At.After(last) {
			last = turn.At
		}
	}
	return last
}

// scanJSONLines calls handle for every complete JSON line after offset and
// returns the offset just past the last complete line. A trailing partial line
// is not consumed: a session file is written while it grows, and a torn line is
// not corruption.
func scanJSONLinesFromFile(file *os.File, offset int64, handle func(line []byte) error) (int64, error) {
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return offset, err
	}
	reader := bufio.NewReaderSize(file, 64<<10)
	consumed := offset
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 && line[len(line)-1] == '\n' {
			content := bytes.TrimSpace(line)
			if len(content) > 0 {
				if err := handle(content); err != nil {
					return consumed, err
				}
			}
			consumed += int64(len(line))
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return consumed, nil
			}
			return consumed, readErr
		}
	}
}

// sessionMeta is the file-level identity every schema spells differently.
type sessionMeta struct {
	sessionID  string
	cwd        string
	isSubagent bool
}

func isCodexSubagentSourceRaw(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	var s string
	if json.Unmarshal(trimmed, &s) == nil {
		return isSubagentThreadSource(s)
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(trimmed, &obj) == nil {
		for key := range obj {
			if isSubagentThreadSource(key) {
				return true
			}
		}
	}
	return false
}

func parseCodexSessionMeta(line []byte) sessionMeta {
	var record struct {
		Type    string `json:"type"`
		Payload struct {
			SessionID    string          `json:"session_id"`
			ID           string          `json:"id"`
			Cwd          string          `json:"cwd"`
			Timestamp    string          `json:"timestamp"`
			ThreadSource string          `json:"thread_source"`
			Source       json.RawMessage `json:"source"`
		} `json:"payload"`
	}
	if json.Unmarshal(line, &record) != nil || record.Type != "session_meta" {
		return sessionMeta{}
	}
	id := record.Payload.SessionID
	if id == "" {
		id = record.Payload.ID
	}
	subagent := isSubagentThreadSource(record.Payload.ThreadSource) ||
		isCodexSubagentSourceRaw(record.Payload.Source)
	return sessionMeta{
		sessionID:  id,
		cwd:        strings.TrimSpace(record.Payload.Cwd),
		isSubagent: subagent,
	}
}

func readSessionMetaFromFile(file *os.File, agent string) (sessionMeta, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return sessionMeta{}, err
	}
	reader := bufio.NewReaderSize(file, 64<<10)
	maxLines := 1
	if agent == "antigravity" {
		maxLines = 7
	}
	var lines [][]byte
	for len(lines) < maxLines {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			if trimmed := bytes.TrimSpace(line); len(trimmed) > 0 {
				lines = append(lines, trimmed)
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return sessionMeta{}, readErr
		}
	}
	return parseSessionMetaLines(agent, lines), nil
}

func parseSessionMetaLines(agent string, lines [][]byte) sessionMeta {
	if len(lines) == 0 {
		return sessionMeta{}
	}
	line := lines[0]
	switch agent {
	case "antigravity":
		extractLineCwd := func(raw []byte) string {
			var rec struct {
				Content string `json:"content"`
			}
			if json.Unmarshal(raw, &rec) != nil || rec.Content == "" {
				return ""
			}
			return antigravityCwd(rec.Content)
		}
		for _, raw := range lines {
			if cwd := extractLineCwd(raw); cwd != "" {
				return sessionMeta{cwd: cwd}
			}
		}
		return sessionMeta{}
	case "codex":
		return parseCodexSessionMeta(line)
	case "pi":
		var header struct {
			Type      string `json:"type"`
			ID        string `json:"id"`
			Cwd       string `json:"cwd"`
			Timestamp string `json:"timestamp"`
		}
		if json.Unmarshal(line, &header) == nil && header.Type == "session" {
			return sessionMeta{sessionID: header.ID, cwd: strings.TrimSpace(header.Cwd)}
		}
	}
	return sessionMeta{}
}

func parseSessionTime(value string) time.Time {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05.000Z", "2006-01-02T15:04:05"} {
		if at, err := time.Parse(layout, value); err == nil {
			return at
		}
	}
	return time.Time{}
}

// turnBuilder collects turns and folds repeated tool activity into the turn
// that caused it.
type turnBuilder struct {
	turns []SessionTurn
	seq   int
	start int
}

func newTurnBuilder(startSeq int) *turnBuilder {
	return &turnBuilder{start: max(startSeq, 0)}
}

func (b *turnBuilder) add(role, text string, at time.Time) int {
	b.seq++
	b.turns = append(b.turns, SessionTurn{TurnSeq: b.start + b.seq, Role: role,
		Text: limitRunes(strings.TrimSpace(text), sessionTurnTextLimit), At: at})
	return len(b.turns) - 1
}

// addTools attaches tool names to the last assistant turn, creating an empty
// assistant turn when a call arrives with no prose before it.
func (b *turnBuilder) addTools(names []string, at time.Time) {
	names = dedupeStrings(names)
	if len(names) == 0 {
		return
	}
	index := -1
	for i := len(b.turns) - 1; i >= 0; i-- {
		if b.turns[i].Role == "assistant" {
			index = i
			break
		}
		if b.turns[i].Role == "user" {
			break
		}
	}
	if index < 0 {
		index = b.add("assistant", "", at)
	}
	b.turns[index].ToolNames = dedupeStrings(append(b.turns[index].ToolNames, names...))
}

// addError attaches an error to the last turn of any role, creating a tool turn
// when the failure arrives without a preceding message.
func (b *turnBuilder) addError(role string, snippet string, files []string, at time.Time) {
	snippet = truncateBytes(oneLineText(snippet), sessionErrorLimit*4)
	if snippet == "" {
		return
	}
	index := -1
	for i := len(b.turns) - 1; i >= 0; i-- {
		if b.turns[i].Role == "assistant" || b.turns[i].Role == "tool" {
			index = i
			break
		}
	}
	if index < 0 || b.turns[index].ErrorSnippet != "" {
		index = b.add("tool", "", at)
	}
	b.turns[index].ErrorSnippet = snippet
	b.turns[index].Files = dedupeStrings(append(b.turns[index].Files, files...))
}

func (b *turnBuilder) finished() []SessionTurn {
	out := make([]SessionTurn, 0, len(b.turns))
	for _, turn := range b.turns {
		if turn.Text == "" && len(turn.ToolNames) == 0 && turn.ErrorSnippet == "" {
			continue
		}
		out = append(out, turn)
	}
	return out
}

func (b *turnBuilder) attachFiles(files []string) {
	if len(files) == 0 {
		return
	}
	for i := len(b.turns) - 1; i >= 0; i-- {
		if b.turns[i].Role == "assistant" {
			b.turns[i].Files = dedupeStrings(append(b.turns[i].Files, files...))
			return
		}
	}
}

func (b *turnBuilder) addToolsWithFiles(names, files []string, at time.Time) {
	if len(names) > 0 {
		b.addTools(names, at)
		b.attachFiles(files)
	}
}

func (b *turnBuilder) addAssistant(text string, names, files []string, at time.Time) {
	if strings.TrimSpace(text) != "" {
		b.add("assistant", text, at)
	}
	b.addToolsWithFiles(names, files, at)
}

type sessionLineHandler func(line []byte, b *turnBuilder, transcript *SessionTranscript) error

var sessionLineHandlers = map[string]sessionLineHandler{
	"codex":       parseCodexLine,
	"antigravity": parseAntigravityLine,
	"pi":          parsePiLine,
}

// ---- Codex / T3 Codex -------------------------------------------------------

func parseCodexLine(line []byte, builder *turnBuilder, transcript *SessionTranscript) error {
	var record struct {
		Timestamp string          `json:"timestamp"`
		Type      string          `json:"type"`
		Payload   json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(line, &record); err != nil {
		return fmt.Errorf("无法解析 Codex 会话行：%w", err)
	}
	at := parseSessionTime(record.Timestamp)
	switch record.Type {
	case "turn_context":
		var payload struct {
			Cwd string `json:"cwd"`
		}
		if json.Unmarshal(record.Payload, &payload) == nil && payload.Cwd != "" && transcript.Cwd == "" {
			transcript.Cwd = payload.Cwd
		}
	case "response_item":
		var payload struct {
			Type      string          `json:"type"`
			Role      string          `json:"role"`
			Content   json.RawMessage `json:"content"`
			Name      string          `json:"name"`
			Output    json.RawMessage `json:"output"`
			Input     string          `json:"input"`
			Arguments string          `json:"arguments"`
		}
		if err := json.Unmarshal(record.Payload, &payload); err != nil {
			return nil //nolint:nilerr // ignore response_item records whose payload does not match object schema
		}
		switch payload.Type {
		case "message":
			text := contentText(payload.Content)
			switch payload.Role {
			case "user":
				if cleaned := cleanCodexUserText(text); cleaned != "" {
					builder.add("user", cleaned, at)
				}
			case "assistant":
				if strings.TrimSpace(text) != "" {
					builder.add("assistant", text, at)
				}
			}
		case "function_call", "custom_tool_call", "local_shell_call":
			name := payload.Name
			if name == "" {
				name = "shell"
			}
			builder.addToolsWithFiles([]string{name}, pathsFromText(payload.Arguments+" "+payload.Input), at)
		case "function_call_output", "custom_tool_call_output":
			if snippet := errorSnippet(contentText(payload.Output)); snippet != "" {
				builder.addError("tool", snippet, nil, at)
			}
		}
	}
	return nil
}

// cleanCodexUserText drops the injected instruction envelopes Codex records as
// user messages, keeping only what the person actually typed.
func cleanCodexUserText(text string) string {
	return normalizeHostPrompt(hookHostCodex, text)
}

// ---- Antigravity (agy and T3 Gemini) ---------------------------------------

func parseAntigravityLine(line []byte, builder *turnBuilder, transcript *SessionTranscript) error {
	var record struct {
		Type      string          `json:"type"`
		CreatedAt string          `json:"created_at"`
		Content   string          `json:"content"`
		ToolCalls json.RawMessage `json:"tool_calls"`
	}
	if err := json.Unmarshal(line, &record); err != nil {
		return fmt.Errorf("无法解析 Antigravity 会话行：%w", err)
	}
	at := parseSessionTime(record.CreatedAt)
	if transcript.Cwd == "" {
		if found := antigravityCwd(record.Content); found != "" {
			transcript.Cwd = found
		}
	}
	names, files := extractToolCalls(record.ToolCalls)
	switch record.Type {
	case "USER_INPUT":
		if text := cleanAntigravityUserText(record.Content); text != "" {
			builder.add("user", text, at)
		}
	case "PLANNER_RESPONSE":
		builder.addAssistant(record.Content, names, files, at)
		if snippet := errorSnippet(record.Content); snippet != "" {
			builder.addError("tool", snippet, files, at)
		}
	case "GENERIC":
		// Step results: keep only a failure head, because the body is the
		// long tool output the design explicitly discards.
		if snippet := errorSnippet(record.Content); snippet != "" {
			builder.addError("tool", snippet, files, at)
		}
	default:
		builder.addToolsWithFiles(names, files, at)
	}
	return nil
}

// cleanAntigravityUserText keeps the real request and drops the T3 wrappers via
// the shared linear envelope stripper.
func cleanAntigravityUserText(text string) string {
	return normalizeHostPrompt(hookHostAntigravity, text)
}

// tagBlock returns the first <tag>...</tag> body.
func tagBlock(text, tag string) (string, bool) {
	open, close := "<"+tag+">", "</"+tag+">"
	start := strings.Index(text, open)
	if start < 0 {
		return "", false
	}
	rest := text[start+len(open):]
	end := strings.Index(rest, close)
	if end < 0 {
		return "", false
	}
	return rest[:end], true
}

func antigravityCwd(text string) string {
	block, ok := tagBlock(text, "workspace_folders")
	if !ok {
		return ""
	}
	for _, line := range strings.Split(block, "\n") {
		lower := strings.ToLower(line)
		for _, marker := range []string{"working directory:", "工作目录：", "工作目录:"} {
			if index := strings.Index(lower, marker); index >= 0 {
				value := strings.TrimSpace(line[index+len(marker):])
				value = strings.Trim(value, "`*")
				if value != "" {
					return value
				}
			}
		}
	}
	return ""
}

// ---- Pi ------------------------------------------------------

func parsePiLine(line []byte, builder *turnBuilder, _ *SessionTranscript) error {
	var record struct {
		Type      string          `json:"type"`
		Timestamp string          `json:"timestamp"`
		Message   json.RawMessage `json:"message"`
	}
	if err := json.Unmarshal(line, &record); err != nil {
		return fmt.Errorf("无法解析 Pi 会话行：%w", err)
	}
	if record.Type != "message" || len(record.Message) == 0 {
		return nil
	}
	var message struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
		IsError bool            `json:"isError"`
	}
	if err := json.Unmarshal(record.Message, &message); err != nil {
		return fmt.Errorf("无法解析 Pi 消息：%w", err)
	}
	at := parseSessionTime(record.Timestamp)
	parsed := extractMessageContent(message.Content)
	switch message.Role {
	case "user":
		if cleaned := normalizeHostPrompt(hookHostPi, parsed.text); cleaned != "" {
			builder.add("user", cleaned, at)
		}
	case "assistant":
		builder.addAssistant(parsed.text, parsed.names, parsed.files, at)
	case "toolResult":
		snippet := errorSnippet(parsed.text)
		if message.IsError && snippet == "" {
			snippet = parsed.text
		}
		if snippet != "" {
			builder.addError("tool", snippet, parsed.files, at)
		}
	}
	return nil
}

// ---- shared content block extractors ---------------------------------------

type contentBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text"`
	Name      string          `json:"name"`
	Args      json.RawMessage `json:"args"`
	Arguments json.RawMessage `json:"arguments"`
}

type parsedContent struct {
	text  string
	names []string
	files []string
}

func parseContentBlocks(raw json.RawMessage) (string, []contentBlock) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return "", nil
	}
	if trimmed[0] == '"' {
		var text string
		if json.Unmarshal(trimmed, &text) == nil {
			return text, nil
		}
		return "", nil
	}
	var blocks []contentBlock
	if json.Unmarshal(trimmed, &blocks) != nil {
		return "", nil
	}
	return "", blocks
}

// extractMessageContent reads Pi prose, tool names and referenced paths.
func extractMessageContent(raw json.RawMessage) parsedContent {
	text, blocks := parseContentBlocks(raw)
	if len(blocks) == 0 {
		return parsedContent{text: text}
	}
	var parts, names, files []string
	for _, item := range blocks {
		switch item.Type {
		case "text":
			if item.Text != "" {
				parts = append(parts, item.Text)
			}
		case "toolCall", "tool_call":
			if item.Name != "" {
				names = append(names, item.Name)
			}
			files = append(files, pathsFromText(string(item.Arguments))...)

		}
	}
	return parsedContent{
		text:  strings.Join(parts, "\n"),
		names: dedupeStrings(names),
		files: dedupeStrings(files),
	}
}

func extractToolCalls(raw json.RawMessage) ([]string, []string) {
	_, blocks := parseContentBlocks(raw)
	if len(blocks) == 0 {
		return nil, nil
	}
	var names, files []string
	for _, call := range blocks {
		if name := strings.TrimSpace(call.Name); name != "" {
			names = append(names, name)
		}
		args := call.Args
		if len(args) == 0 {
			args = call.Arguments
		}
		files = append(files, pathsFromText(string(args))...)
	}
	return dedupeStrings(names), dedupeStrings(files)
}

// contentText reads the OpenAI-style content union: a plain string or an array
// of {type, text} parts.
func contentText(raw json.RawMessage) string {
	text, blocks := parseContentBlocks(raw)
	if len(blocks) == 0 {
		return text
	}
	var parts []string
	for _, item := range blocks {
		if item.Text != "" {
			parts = append(parts, item.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// errorPatterns are the heads that mean a tool failed. They are matched against
// a single line, so an ordinary sentence that merely mentions the word is not
// turned into an anchor candidate by itself.
var errorPatterns = []string{
	"panic:", "Traceback (most recent call last)", "exit status", "exit code",
	"command not found", "no such file or directory", "permission denied",
	"fatal:", "FAILED", "FAIL\t", "error:", "Error:", "ERROR", "Exception",
	"失败", "报错", "错误", "异常", "失败：",
}

// errorSnippet returns the first line that looks like a failure, trimmed to a
// short head. "" means the text carries no failure signal.
func errorSnippet(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || len(line) > sessionErrorChars*2 {
			// A minified or base64 body is data, not a symptom head.
			continue
		}
		for _, pattern := range errorPatterns {
			if strings.Contains(line, pattern) {
				return truncateBytes(oneLineText(line), sessionErrorLimit*4)
			}
		}
	}
	return ""
}

// absolutePathPattern captures absolute POSIX paths inside tool arguments and
// error text, so a turn carries the files it touched without a parser per tool.
var absolutePathPattern = regexp.MustCompile(`(?:/[\w.@+~-]+){2,}`)

func pathsFromText(text string) []string {
	if text == "" {
		return nil
	}
	matches := absolutePathPattern.FindAllString(text, sessionFilesLimit*2)
	var out []string
	for _, match := range matches {
		match = strings.TrimRight(match, ".,;:)]}\"'")
		if utf8.RuneCountInString(match) < 4 || slices.Contains(out, match) {
			continue
		}
		out = append(out, match)
		if len(out) >= sessionFilesLimit {
			break
		}
	}
	return out
}

func dedupeStrings(values []string) []string {
	var out []string
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" || slices.Contains(out, value) {
			continue
		}
		out = append(out, value)
	}
	return out
}

// lineNumberAtOffsetFromFile counts the complete lines before offset on an
// open descriptor, so a tail read keeps the turn numbers of the whole file.
func lineNumberAtOffsetFromFile(file *os.File, offset int64) (int, error) {
	if offset <= 0 {
		return 0, nil
	}
	r := io.NewSectionReader(file, 0, offset)
	buf := make([]byte, 32<<10)
	lines := 0
	nl := []byte{'\n'}
	for {
		n, readErr := r.Read(buf)
		if n > 0 {
			lines += bytes.Count(buf[:n], nl)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return lines, nil
			}
			return lines, readErr
		}
	}
}
