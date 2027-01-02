package memory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// duraWatermarkState is the structured watermark stored in
// watermarks.prefix_fingerprint alongside watermarks.cursor_offset (= WatermarkSeq)
// for native Dura SQLite sessions. It never relies on file size, mtime, or
// byte offsets.
type duraWatermarkState struct {
	SchemaVersion  int    `json:"schemaVersion"`
	WatermarkSeq   int64  `json:"watermarkSeq"`
	LastEntryID    string `json:"lastEntryId"`
	ActiveBranchID string `json:"activeBranchId,omitempty"`
}

func encodeDuraWatermark(st duraWatermarkState) string {
	raw, _ := json.Marshal(st)
	return string(raw)
}

func decodeDuraWatermark(raw string) (duraWatermarkState, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || !strings.HasPrefix(raw, "{") {
		return duraWatermarkState{}, false
	}
	var st duraWatermarkState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return duraWatermarkState{}, false
	}
	return st, true
}

func duraSessionID(snap DuraTranscriptSnapshot, path string) string {
	return duraSessionIDFromFields(snap.SessionID, snap.MetadataID, path)
}

func duraSessionIDFromFields(sessionID, metaID, path string) string {
	if id := strings.TrimSpace(sessionID); id != "" {
		return id
	}
	if id := strings.TrimSpace(metaID); id != "" {
		return id
	}
	return sessionIDForPath("dura", path)
}

// duraSessionEventID derives a stable deterministic event ID from
// (session_id, entry_id) so rescanning or branch switches never duplicate events.
func duraSessionEventID(sessionID, entryID string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("dura\x00%s\x00%s", sessionID, entryID)))
	return "s_" + hex.EncodeToString(sum[:8])
}

// baselineDuraSession establishes a first-run baseline for a Dura SQLite
// session strictly via DuraSessionSource.ReadSnapshot. Uninitialized DBs
// (PRAGMA user_version == 0) are skipped cleanly without saving a watermark.
func (s *sessionScanner) baselineDuraSession(ctx context.Context, source sessionSource, stamp string) (SessionScanItem, bool, error) {
	item := SessionScanItem{Agent: "dura", Path: source.Path, SessionID: sessionIDForPath("dura", source.Path)}
	src := s.duraSessionSource()
	if src == nil {
		return item, false, nil
	}
	snap, err := src.ReadSnapshot(ctx, source.Path)
	if err != nil {
		return item, false, nil //nolint:nilerr // skip unreadable session DB during first-run baseline without aborting other sources
	}
	if snap.Uninitialized {
		// Brand-new DB before schema init commits: skip cleanly without advancing watermark.
		return item, false, nil
	}
	item.SessionID = duraSessionID(snap, source.Path)
	if err := s.pruneDuraRouteEvents(ctx, src, source.Path, item.SessionID); err != nil {
		return item, false, fmt.Errorf("清理已确认的路由事件: %w", err)
	}
	lastTurnAt := snap.LastTurnTime
	cursorTS := stamp
	if !lastTurnAt.IsZero() {
		cursorTS = lastTurnAt.UTC().Format(time.RFC3339)
	}
	wmState := duraWatermarkState{
		SchemaVersion:  snap.SchemaVersion,
		WatermarkSeq:   snap.WatermarkSeq,
		LastEntryID:    snap.HeadEntryID,
		ActiveBranchID: snap.ActiveBranchID,
	}
	key := "dura/" + item.SessionID
	if err := s.putWatermark(ctx, watermark{
		JobID:             sessionScanJob,
		Key:               key,
		CursorOffset:      snap.WatermarkSeq,
		CursorTS:          cursorTS,
		PrefixFingerprint: encodeDuraWatermark(wmState),
		Status:            sessionStatusOK,
		UpdatedAt:         stamp,
	}); err != nil {
		return item, false, err
	}
	item.Status = sessionStatusBaseline
	return item, true, nil
}

// pruneDuraRouteEvents removes only hooks acknowledged by the durable checkpoint.
// A transcript entry alone can already be visible before BeforePrompt commits.
func (s *sessionScanner) pruneDuraRouteEvents(ctx context.Context, src DuraSessionSource, path, sessionID string) error {
	pending, err := s.hasPendingRouteEvents(ctx, sessionID)
	if err != nil || !pending {
		return err
	}
	if src == nil {
		return nil
	}
	routed, err := src.ReadRoutedUserEntryIDs(ctx, path)
	if err != nil {
		return err
	}
	if len(routed) == 0 {
		return nil
	}
	raw, err := json.Marshal(routed)
	if err != nil {
		return err
	}
	db := s.engine.store.db
	_, err = db.ExecContext(ctx, `DELETE FROM route_events WHERE session_id = ?
  AND event_id IN (SELECT value FROM json_each(?))`, sessionID, string(raw))
	return err
}

// scanDuraSession incrementally scans a native Dura SQLite session using
// DuraSessionSource (never file size, mtime, or byte offsets).
func (s *sessionScanner) scanDuraSession(ctx context.Context, source sessionSource) SessionScanItem {
	item := SessionScanItem{Agent: "dura", Path: source.Path, SessionID: sessionIDForPath("dura", source.Path)}
	src := s.duraSessionSource()
	if src == nil {
		// No Dura session source is registered in this process (for example a
		// standalone memory binary). Skip cleanly without recording retries.
		return item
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

	fallbackKey := "dura/" + item.SessionID
	prev, prevFound, err := s.getWatermark(ctx, fallbackKey)
	if err != nil {
		return failItem(err, false)
	}
	if prevFound && !s.force &&
		(prev.Status == sessionStatusGaveUp || (prev.Status == sessionStatusRetry && prev.RetryCount >= sessionMaxRetry)) {
		item.Status = sessionStatusGaveUp
		item.Error = prev.LastError
		return item
	}

	meta, err := src.ReadMeta(ctx, source.Path)
	if err != nil {
		if errors.Is(err, ErrUnsupportedSessionSchema) {
			item.Status = sessionStatusGaveUp
			err = errors.Join(err, recordWatermarkFailure(ctx, s.engine.store, sessionScanJob,
				fallbackKey, sessionStatusGaveUp, err, s.now))
			item.Error = err.Error()
			return item
		}
		return failItem(err, true)
	}
	if meta.Uninitialized {
		// PRAGMA user_version == 0: brand-new empty DB before schema init.
		// Skip cleanly without advancing watermark or recording an error.
		item.Status = sessionStatusSame
		return item
	}

	item.SessionID = duraSessionIDFromFields(meta.SessionID, meta.MetadataID, source.Path)
	if err := s.pruneDuraRouteEvents(ctx, src, source.Path, item.SessionID); err != nil {
		return failItem(fmt.Errorf("清理已确认的路由事件: %w", err), false)
	}
	key := "dura/" + item.SessionID
	previous, found := prev, prevFound
	if key != fallbackKey {
		previous, found, err = s.getWatermark(ctx, key)
		if err != nil {
			return failItem(err, false)
		}
	}
	if found && !s.force && (previous.Status == sessionStatusGaveUp || (previous.Status == sessionStatusRetry && previous.RetryCount >= sessionMaxRetry)) {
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
			nextWM := watermark{
				JobID:        sessionScanJob,
				Key:          key,
				CursorOffset: meta.WatermarkSeq,
				CursorTS:     s.now.UTC().Format(time.RFC3339),
				PrefixFingerprint: encodeDuraWatermark(duraWatermarkState{
					SchemaVersion: meta.SchemaVersion,
					WatermarkSeq:  meta.WatermarkSeq,
					LastEntryID:   meta.HeadEntryID,
				}),
				Status:    sessionStatusDelegated,
				UpdatedAt: s.now.UTC().Format(time.RFC3339),
			}
			if err := s.putWatermark(ctx, nextWM); err != nil {
				return failItem(err, false)
			}
			item.Status = sessionStatusDelegated
			return item
		}
	}

	prevState, prevOK := decodeDuraWatermark(previous.PrefixFingerprint)
	// Fast unchanged path: root conversation mutations (entries or documents)
	// always advance WatermarkSeq, so matching (SchemaVersion, WatermarkSeq,
	// HeadEntryID) guarantees identical ActiveBranchID without loading entries.
	if found && prevOK && !s.force &&
		prevState.SchemaVersion == meta.SchemaVersion &&
		prevState.WatermarkSeq == meta.WatermarkSeq &&
		prevState.LastEntryID == meta.HeadEntryID {
		if previous.Status == sessionStatusDelegated {
			item.Status = sessionStatusDelegated
			return item
		}
		if previous.Status == sessionStatusOK {
			item.Status = sessionStatusSame
			return item
		}
	}

	snap, err := src.ReadSnapshot(ctx, source.Path)
	if err != nil {
		if errors.Is(err, ErrUnsupportedSessionSchema) {
			item.Status = sessionStatusGaveUp
			err = errors.Join(err, recordWatermarkFailure(ctx, s.engine.store, sessionScanJob,
				key, sessionStatusGaveUp, err, s.now))
			item.Error = err.Error()
			return item
		}
		return failItem(err, true)
	}
	if snap.Uninitialized {
		item.Status = sessionStatusSame
		return item
	}

	// ReadMeta and ReadSnapshot are independent read transactions. If the
	// durable runtime persisted its authoritative SessionID between the two
	// reads, rebind every subsequent decision, event write, and watermark
	// update to the snapshot ID so rescanning never duplicates events under the
	// old path-derived fallback ID.
	if snapSessionID := duraSessionIDFromFields(snap.SessionID, snap.MetadataID, source.Path); snapSessionID != item.SessionID {
		item.SessionID = snapSessionID
		if err := s.pruneDuraRouteEvents(ctx, src, source.Path, item.SessionID); err != nil {
			return failItem(fmt.Errorf("清理已确认的路由事件: %w", err), false)
		}
		key = "dura/" + item.SessionID
		previous, found, err = s.getWatermark(ctx, key)
		if err != nil {
			return failItem(err, false)
		}
		if found && !s.force && (previous.Status == sessionStatusGaveUp || (previous.Status == sessionStatusRetry && previous.RetryCount >= sessionMaxRetry)) {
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
				wmState := duraWatermarkState{
					SchemaVersion:  snap.SchemaVersion,
					WatermarkSeq:   snap.WatermarkSeq,
					LastEntryID:    snap.HeadEntryID,
					ActiveBranchID: snap.ActiveBranchID,
				}
				lastTurnAt := snap.LastTurnTime
				cursorTS := s.now.UTC().Format(time.RFC3339)
				if !lastTurnAt.IsZero() {
					cursorTS = lastTurnAt.UTC().Format(time.RFC3339)
				}
				if err := s.putWatermark(ctx, watermark{
					JobID:             sessionScanJob,
					Key:               key,
					CursorOffset:      snap.WatermarkSeq,
					CursorTS:          cursorTS,
					PrefixFingerprint: encodeDuraWatermark(wmState),
					Status:            sessionStatusDelegated,
					UpdatedAt:         s.now.UTC().Format(time.RFC3339),
				}); err != nil {
					return failItem(err, false)
				}
				item.Status = sessionStatusDelegated
				return item
			}
		}
		prevState, prevOK = decodeDuraWatermark(previous.PrefixFingerprint)
	}

	if found && previous.Status == sessionStatusDelegated && prevOK && !s.force {
		if prevState.SchemaVersion == snap.SchemaVersion &&
			prevState.WatermarkSeq == snap.WatermarkSeq &&
			prevState.LastEntryID == snap.HeadEntryID &&
			prevState.ActiveBranchID == snap.ActiveBranchID {
			item.Status = sessionStatusDelegated
			return item
		}
		wmState := duraWatermarkState{
			SchemaVersion:  snap.SchemaVersion,
			WatermarkSeq:   snap.WatermarkSeq,
			LastEntryID:    snap.HeadEntryID,
			ActiveBranchID: snap.ActiveBranchID,
		}
		lastTurnAt := snap.LastTurnTime
		cursorTS := s.now.UTC().Format(time.RFC3339)
		if !lastTurnAt.IsZero() {
			cursorTS = lastTurnAt.UTC().Format(time.RFC3339)
		}
		if err := s.putWatermark(ctx, watermark{
			JobID:             sessionScanJob,
			Key:               key,
			CursorOffset:      snap.WatermarkSeq,
			CursorTS:          cursorTS,
			PrefixFingerprint: encodeDuraWatermark(wmState),
			Status:            sessionStatusDelegated,
			UpdatedAt:         s.now.UTC().Format(time.RFC3339),
		}); err != nil {
			return failItem(err, false)
		}
		item.Status = sessionStatusDelegated
		return item
	}
	if found && previous.Status == sessionStatusOK && prevOK && !s.force &&
		prevState.SchemaVersion == snap.SchemaVersion &&
		prevState.WatermarkSeq == snap.WatermarkSeq &&
		prevState.LastEntryID == snap.HeadEntryID &&
		prevState.ActiveBranchID == snap.ActiveBranchID {
		item.Status = sessionStatusSame
		return item
	}

	lastTurnAt := snap.LastTurnTime
	if s.quiet > 0 && !lastTurnAt.IsZero() && s.now.Sub(lastTurnAt) < s.quiet {
		item.Status = sessionStatusActive
		return item
	}

	cwd := strings.TrimSpace(snap.CWD)
	scope := ""
	if cwd != "" && s.engine != nil {
		if resolved, scopeErr := s.engine.resolveMemoryScope(cwd, ""); scopeErr == nil {
			scope = resolved.Scope
		}
	}
	if scope == "" && s.engine != nil && s.engine.store != nil {
		var hookScope string
		if err := s.engine.store.db.QueryRowContext(ctx,
			`SELECT scope FROM route_state WHERE session_id = ?`,
			item.SessionID).Scan(&hookScope); err == nil && strings.TrimSpace(hookScope) != "" {
			scope = strings.TrimSpace(hookScope)
		}
	}
	if scope == "" {
		scope = memoryGlobalScope
	}
	item.Scope = scope

	wmState := duraWatermarkState{
		SchemaVersion:  snap.SchemaVersion,
		WatermarkSeq:   snap.WatermarkSeq,
		LastEntryID:    snap.HeadEntryID,
		ActiveBranchID: snap.ActiveBranchID,
	}
	cursorTS := s.now.UTC().Format(time.RFC3339)
	if !lastTurnAt.IsZero() {
		cursorTS = lastTurnAt.UTC().Format(time.RFC3339)
	}
	nextWM := watermark{
		JobID:             sessionScanJob,
		Key:               key,
		CursorOffset:      snap.WatermarkSeq,
		CursorTS:          cursorTS,
		PrefixFingerprint: encodeDuraWatermark(wmState),
		Status:            sessionStatusOK,
		UpdatedAt:         s.now.UTC().Format(time.RFC3339),
	}

	if isSystemOriginPrompt(snap.FirstUserText, normalizeHostPrompt("", snap.FirstUserText)) {
		nextWM.Status = sessionStatusDelegated
		if err := s.putWatermark(ctx, nextWM); err != nil {
			return failItem(err, false)
		}
		item.Status = sessionStatusDelegated
		return item
	}

	if s.filterTransient && isTransientSessionPath(cwd, scope) {
		if err := s.putWatermark(ctx, nextWM); err != nil {
			return failItem(err, false)
		}
		item.Status = sessionStatusTransient
		return item
	}

	var selected []DuraTurn
	if snap.SelectNewTurns != nil {
		selected = snap.SelectNewTurns(prevState.LastEntryID, found && previous.Status == sessionStatusOK && prevOK && !s.force)
	}
	duraTurns := normalizeDuraTurns(selected)
	item.Turns = len(duraTurns)

	if len(duraTurns) > 0 {
		events, err := s.writeDuraEvents(ctx, item.SessionID, cwd, scope, snap, duraTurns)
		if err != nil {
			return failItem(err, true)
		}
		item.Events = events
	}
	if err := s.putWatermark(ctx, nextWM); err != nil {
		return failItem(err, false)
	}
	item.Status = sessionStatusScanned
	return item
}

// normalizeDuraTurns applies memory's own ingestion limits and dedupe rules to
// raw turns produced by a DuraSessionSource.
func normalizeDuraTurns(turns []DuraTurn) []DuraTurn {
	out := make([]DuraTurn, 0, len(turns))
	for _, item := range turns {
		turn := item.Turn
		rawText := strings.TrimSpace(turn.Text)
		if turn.Role == "user" && rawText != "" {
			rawText = normalizeHostPrompt(hookHostDura, rawText)
		}
		if rawText != "" {
			turn.Text = limitRunes(rawText, sessionTurnTextLimit)
		} else {
			turn.Text = ""
		}
		if snippet := strings.TrimSpace(turn.ErrorSnippet); snippet != "" {
			turn.ErrorSnippet = limitRunes(snippet, sessionErrorLimit)
		} else {
			turn.ErrorSnippet = ""
		}
		if len(turn.ToolNames) > 0 {
			turn.ToolNames = dedupeStrings(turn.ToolNames)
		}
		if len(turn.Files) > 0 {
			turn.Files = dedupeStrings(turn.Files)
			if len(turn.Files) > sessionFilesLimit {
				turn.Files = turn.Files[:sessionFilesLimit]
			}
		}
		if turn.Text == "" && len(turn.ToolNames) == 0 && turn.ErrorSnippet == "" {
			continue
		}
		out = append(out, DuraTurn{EntryID: item.EntryID, Turn: turn})
	}
	return out
}

// writeDuraEvents inserts one deterministic event per entry keyed strictly by
// (session_id, entry_id) via INSERT OR IGNORE, recording the active branch ID.
func (s *sessionScanner) writeDuraEvents(ctx context.Context, sessionID, cwd, scope string, snap DuraTranscriptSnapshot, turns []DuraTurn) (written int, retErr error) {
	if len(turns) == 0 {
		return 0, nil
	}
	repo := strings.TrimPrefix(scope, "project:")
	repo = strings.TrimPrefix(repo, "dir:")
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
	stmt, err := tx.PrepareContext(ctx, `INSERT OR IGNORE INTO events
			(id, source, kind, scope, repo, cwd, branch, commit_sha, session_id, turn_seq, ts, payload_ref, body, created_at)
		VALUES (?, 'session:dura', 'transcript', ?, ?, ?, ?, '', ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return 0, err
	}
	defer func() { _ = stmt.Close() }()

	st := SessionTranscript{
		Agent:     "dura",
		SessionID: sessionID,
		Cwd:       cwd,
		Scope:     scope,
		FileSize:  snap.WatermarkSeq,
	}
	for _, dt := range turns {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		body := renderSessionSnippet(st, []SessionTurn{dt.Turn})
		if body == "" {
			continue
		}
		id := duraSessionEventID(sessionID, dt.EntryID)
		ts := dt.Turn.At
		if ts.IsZero() {
			ts = s.now
		}
		stamp := ts.UTC().Format(time.RFC3339)
		payloadRef := fmt.Sprintf("session:dura/%s#%s", sessionID, dt.EntryID)
		res, err := stmt.ExecContext(ctx,
			id, scope, repo, cwd, snap.ActiveBranchID,
			sessionID, dt.Turn.TurnSeq, stamp, payloadRef, body, stamp)
		if err != nil {
			return 0, err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return 0, err
		}
		written += int(affected)
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	committed = true
	return written, nil
}

func (s *sessionScanner) duraSessionSource() DuraSessionSource {
	if s != nil && s.duraSource != nil {
		return s.duraSource
	}
	return defaultDuraSessionSource()
}
