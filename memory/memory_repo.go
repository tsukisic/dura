package memory

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"
)

const (
	revisionSelectCols = `id, memory_id, COALESCE(parent_id, ''), scope, COALESCE(kind, ''),
		COALESCE(title, ''), content, COALESCE(evidence_refs, ''), status,
		COALESCE(valid_from, ''), COALESCE(invalid_at, ''), COALESCE(created_at, '')`

	revisionSelectColsR = `r.id, r.memory_id, COALESCE(r.parent_id, ''), r.scope, COALESCE(r.kind, ''),
		COALESCE(r.title, ''), r.content, COALESCE(r.evidence_refs, ''), r.status,
		COALESCE(r.valid_from, ''), COALESCE(r.invalid_at, ''), COALESCE(r.created_at, '')`

	anchorSelectCols = `id, revision_id, memory_id, scope, COALESCE(anchor_type, ''),
		signature, COALESCE(files_json, ''), COALESCE(weight, 1), COALESCE(created_at, '')`

	anchorSelectColsA = `a.id, a.revision_id, a.memory_id, a.scope, COALESCE(a.anchor_type, ''),
		a.signature, COALESCE(a.files_json, ''), COALESCE(a.weight, 1), COALESCE(a.created_at, '')`

	latestActiveJoinSQL = `JOIN (
		SELECT memory_id, MAX(COALESCE(valid_from, created_at)) AS newest
		FROM revisions WHERE scope = ? AND status = 'active' GROUP BY memory_id
	) pick ON pick.memory_id = r.memory_id AND pick.newest = COALESCE(r.valid_from, r.created_at)`
)

type rowQuerier interface {
	QueryRow(query string, args ...any) *sql.Row
}

type sqlCtxQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// revisionRepo centralizes revision chain queries, state transitions, and
// anchor reads so every subsystem shares one column projection and scan path.
type revisionRepo struct {
	store *Store
}

func (e *MemoryEngine) revisions() revisionRepo {
	if e == nil {
		return revisionRepo{}
	}
	return revisionRepo{store: e.store}
}

func (r revisionRepo) queryRevisions(query string, args ...any) ([]MemoryRevision, error) {
	return r.queryRevisionsContext(context.Background(), query, args...)
}

func (r revisionRepo) queryRevisionsContext(ctx context.Context, query string, args ...any) ([]MemoryRevision, error) {
	if r.store == nil {
		return nil, nil
	}
	rows, err := r.store.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []MemoryRevision
	for rows.Next() {
		rev, err := scanRevision(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rev)
	}
	return out, rows.Err()
}

func queryRevisionRow(q rowQuerier, query string, args ...any) (MemoryRevision, bool, error) {
	rev, err := scanRevision(q.QueryRow(query, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return MemoryRevision{}, false, nil
	}
	if err != nil {
		return MemoryRevision{}, false, err
	}
	return rev, true, nil
}

func (r revisionRepo) loadChainContext(ctx context.Context, memoryID string) ([]MemoryRevision, error) {
	return r.queryRevisionsContext(ctx, `SELECT `+revisionSelectCols+`
		FROM revisions WHERE memory_id = ?
		ORDER BY COALESCE(valid_from, created_at) ASC, rowid ASC`, memoryID)
}

func (r revisionRepo) byID(id string) (MemoryRevision, bool, error) {
	if r.store == nil {
		return MemoryRevision{}, false, nil
	}
	return queryRevisionRow(r.store.db, `SELECT `+revisionSelectCols+` FROM revisions WHERE id = ?`, id)
}

func (r revisionRepo) scopedHead(memoryID, scope string) (MemoryRevision, bool, error) {
	if r.store == nil {
		return MemoryRevision{}, false, nil
	}
	return queryRevisionRow(r.store.db, `SELECT `+revisionSelectCols+`
		FROM revisions WHERE memory_id = ? AND status = 'active' AND scope IN (?, ?)
		ORDER BY (scope = ?) DESC, COALESCE(valid_from, created_at) DESC LIMIT 1`,
		memoryID, scope, memoryGlobalScope, scope)
}

func activeHeadQuery(q rowQuerier, memoryID string) (MemoryRevision, bool, error) {
	return queryRevisionRow(q, `SELECT `+revisionSelectCols+`
		FROM revisions WHERE memory_id = ? AND status = 'active'
		ORDER BY COALESCE(valid_from, created_at) DESC LIMIT 1`, memoryID)
}

func (r revisionRepo) listScopeActive(scope string, limit int) ([]MemoryRevision, error) {
	return r.queryRevisions(`SELECT `+revisionSelectCols+`
		FROM revisions WHERE scope = ? AND status = 'active'
		ORDER BY COALESCE(valid_from, created_at) DESC LIMIT ?`, scope, limit)
}

func (r revisionRepo) listLatestScopeActiveContext(ctx context.Context, scope string) ([]MemoryRevision, error) {
	return r.queryRevisionsContext(ctx, `SELECT `+revisionSelectColsR+`
		FROM revisions r `+latestActiveJoinSQL+`
		WHERE r.scope = ? AND r.status = 'active'
		ORDER BY COALESCE(r.valid_from, r.created_at) DESC`, scope, scope)
}

// uniqueActiveSuccessor walks forward along parent_id edges starting from
// startRevisionID to find a unique reachable status='active' successor. If more
// than one distinct active successor is reachable, or if traversal hits
// maxVisited before draining the reachable subgraph, ambiguous is true so
// callers skip instead of guessing.
func (r revisionRepo) uniqueActiveSuccessor(startRevisionID string) (head MemoryRevision, ok bool, ambiguous bool, err error) {
	start := strings.TrimSpace(startRevisionID)
	if start == "" || r.store == nil {
		return MemoryRevision{}, false, false, nil
	}
	visited := map[string]bool{start: true}
	queue := []string{start}
	var active []MemoryRevision
	const maxVisited = 256
	for len(queue) > 0 && len(visited) < maxVisited {
		curr := queue[0]
		queue = queue[1:]
		children, qErr := r.queryRevisions(`SELECT `+revisionSelectCols+` FROM revisions WHERE parent_id = ?`, curr)
		if qErr != nil {
			return MemoryRevision{}, false, false, qErr
		}
		for _, child := range children {
			if visited[child.ID] {
				continue
			}
			visited[child.ID] = true
			if child.Status == "active" {
				active = append(active, child)
				if len(active) > 1 {
					return MemoryRevision{}, false, true, nil
				}
			}
			queue = append(queue, child.ID)
		}
	}
	if len(queue) > 0 {
		return MemoryRevision{}, false, true, nil
	}
	if len(active) == 1 {
		return active[0], true, false, nil
	}
	return MemoryRevision{}, false, false, nil
}

func supersedeRevisionTx(tx *sql.Tx, current MemoryRevision, newRevisionID, newScope string, action memoryAction, stamp string) error {
	oldScope := current.Scope
	if oldScope == "" {
		oldScope = newScope
	}
	if _, err := tx.Exec(`UPDATE revisions SET status = 'superseded', invalid_at = ? WHERE id = ?`, stamp, current.ID); err != nil {
		return err
	}
	if err := insertRevision(tx, newRevisionID, current.MemoryID, current.ID, newScope, action, stamp); err != nil {
		return err
	}
	return insertAnchors(tx, current.MemoryID, current.ID, oldScope, []memoryAnchorSpec{derivedAnchor(current)}, stamp)
}

func supersedeMemoryTx(tx *sql.Tx, memoryID, stamp string) error {
	_, err := tx.Exec(`UPDATE revisions SET status = 'superseded', invalid_at = ? WHERE memory_id = ? AND status = 'active'`, stamp, memoryID)
	return err
}

func (r revisionRepo) queryAnchors(query string, args ...any) ([]MemoryAnchor, error) {
	return r.queryAnchorsContext(context.Background(), query, args...)
}

func (r revisionRepo) queryAnchorsContext(ctx context.Context, query string, args ...any) ([]MemoryAnchor, error) {
	if r.store == nil {
		return nil, nil
	}
	rows, err := r.store.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []MemoryAnchor
	for rows.Next() {
		anchor, err := scanAnchor(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, anchor)
	}
	return out, rows.Err()
}

func (r revisionRepo) anchorsByMemoryContext(ctx context.Context, memoryID string) ([]MemoryAnchor, error) {
	return r.queryAnchorsContext(ctx, `SELECT `+anchorSelectCols+`
		FROM anchors WHERE memory_id = ? ORDER BY COALESCE(created_at, '') ASC, rowid ASC`, memoryID)
}

// ---- Cursor & dual-key incremental scan helpers ----------------------------

type timeKeyCursor struct {
	TS       time.Time
	AfterKey string
	Raw      watermark
	Found    bool
}

func loadTimeKeyCursor(store *Store, jobID, key, fallbackTS string) (timeKeyCursor, error) {
	wm, found, err := loadWatermark(store, jobID, key)
	if err != nil {
		return timeKeyCursor{}, err
	}
	if !found && fallbackTS != "" {
		wm = watermark{CursorTS: fallbackTS}
	}
	return timeKeyCursor{
		TS:       parseSessionTime(wm.CursorTS),
		AfterKey: wm.PrefixFingerprint,
		Raw:      wm,
		Found:    found,
	}, nil
}

func saveTimeKeyCursor(store *Store, jobID, key, cursorTS, afterKey, stamp string) error {
	return saveWatermark(store, watermark{
		JobID:             jobID,
		Key:               key,
		CursorTS:          cursorTS,
		PrefixFingerprint: afterKey,
		Status:            sessionStatusOK,
		UpdatedAt:         stamp,
	})
}

func afterTimeKeyCursor(ts time.Time, key string, cutoff time.Time, afterKey string) bool {
	if cutoff.IsZero() || ts.IsZero() {
		return true
	}
	if ts.Before(cutoff) {
		return false
	}
	if ts.Equal(cutoff) && (afterKey == "" || key <= afterKey) {
		return false
	}
	return true
}

func filterSinceCursor[T any](items []T, tsOf func(T) time.Time, keyOf func(T) string, cutoff time.Time, afterKey string, limit int, latestOnly bool) []T {
	sort.SliceStable(items, func(i, j int) bool {
		ti, tj := tsOf(items[i]), tsOf(items[j])
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		return keyOf(items[i]) < keyOf(items[j])
	})
	var kept []T
	for _, item := range items {
		if !afterTimeKeyCursor(tsOf(item), keyOf(item), cutoff, afterKey) {
			continue
		}
		kept = append(kept, item)
	}
	if limit > 0 && len(kept) > limit {
		if latestOnly {
			kept = kept[len(kept)-limit:]
		} else {
			kept = kept[:limit]
		}
	}
	return kept
}

// ---- hook_event_cache SQL primitives ---------------------------------------
// All transactional helpers receive and reuse the caller's *sql.Conn so they
// never re-enter *sql.DB under SQLite MaxOpenConns(1).

func hookCacheGet(ctx context.Context, q sqlCtxQuerier, session, eventKind, eventID string) (rawJSON, createdAt string, found bool, err error) {
	err = q.QueryRowContext(ctx,
		`SELECT response_json, COALESCE(created_at, '') FROM hook_event_cache
		 WHERE session_id = ? AND event_kind = ? AND event_id = ?`,
		session, eventKind, eventID,
	).Scan(&rawJSON, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return rawJSON, createdAt, true, nil
}

func hookCachePut(ctx context.Context, conn *sql.Conn, session, eventKind, eventID, rawJSON, createdAt string) error {
	_, err := conn.ExecContext(ctx, `INSERT OR REPLACE INTO hook_event_cache
		(session_id, event_kind, event_id, response_json, created_at)
		VALUES (?, ?, ?, ?, ?)`,
		session, eventKind, eventID, rawJSON, createdAt)
	return err
}

func hookCachePutJSON(ctx context.Context, conn *sql.Conn, session, eventKind, eventID string, value any, createdAt string) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return hookCachePut(ctx, conn, session, eventKind, eventID, string(raw), createdAt)
}

func hookCacheDelete(ctx context.Context, conn *sql.Conn, session, eventKind, eventID string) error {
	_, err := conn.ExecContext(ctx,
		`DELETE FROM hook_event_cache WHERE session_id = ? AND event_kind = ? AND event_id = ?`,
		session, eventKind, eventID)
	return err
}

// hookCacheLookupRO reads a scoped cache row (and optionally falls back to a
// legacy unprefixed row without mutating storage, preserving read-only waiter
// semantics).
func hookCacheLookupRO[T any](
	ctx context.Context, db *sql.DB,
	session, eventKind, cacheKey, rawEventID string,
	decode func(string) (T, bool),
) (T, bool, error) {
	var zero T
	if db == nil || cacheKey == "" {
		return zero, false, nil
	}
	rawJSON, _, found, err := hookCacheGet(ctx, db, session, eventKind, cacheKey)
	if err != nil {
		return zero, false, err
	}
	if found {
		if val, ok := decode(rawJSON); ok {
			return val, true, nil
		}
	}
	if rawEventID == "" || rawEventID == cacheKey {
		return zero, false, nil
	}
	legacyJSON, _, found, err := hookCacheGet(ctx, db, session, eventKind, rawEventID)
	if err != nil {
		return zero, false, err
	}
	if found {
		if val, ok := decode(legacyJSON); ok {
			return val, true, nil
		}
	}
	return zero, false, nil
}

// hookCacheGetOrMigrateLegacy checks the scoped cacheKey on conn; if absent and
// legacyEventKind != "" (with rawEventID != "" && rawEventID != cacheKey), it
// checks the PR #4 unprefixed row and lazily migrates it in place on the same
// conn ONLY when decode proves scope ownership.
func hookCacheGetOrMigrateLegacy[T any](
	ctx context.Context, conn *sql.Conn,
	session, eventKind, cacheKey, legacyEventKind, rawEventID, nowStr string,
	decode func(string) (T, bool),
) (T, bool, error) {
	var zero T
	if cacheKey == "" {
		return zero, false, nil
	}
	rawJSON, _, found, err := hookCacheGet(ctx, conn, session, eventKind, cacheKey)
	if err != nil {
		return zero, false, err
	}
	if found {
		if val, ok := decode(rawJSON); ok {
			return val, true, nil
		}
		return zero, false, nil
	}
	if legacyEventKind == "" || rawEventID == "" || rawEventID == cacheKey {
		return zero, false, nil
	}
	legacyJSON, legacyCreated, found, err := hookCacheGet(ctx, conn, session, legacyEventKind, rawEventID)
	if err != nil || !found {
		return zero, false, err
	}
	val, ok := decode(legacyJSON)
	if !ok {
		return zero, false, nil
	}
	if legacyCreated == "" {
		legacyCreated = nowStr
	}
	if err := hookCachePut(ctx, conn, session, eventKind, cacheKey, legacyJSON, legacyCreated); err != nil {
		return zero, false, err
	}
	_ = hookCacheDelete(ctx, conn, session, legacyEventKind, rawEventID)
	return val, true, nil
}
