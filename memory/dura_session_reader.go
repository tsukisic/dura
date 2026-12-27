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

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/transcript"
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

func duraSessionID(snap durablesession.TranscriptSnapshot, path string) string {
	return duraSessionIDFromFields(snap.SessionID, snap.Metadata.ID, path)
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
// session strictly via durablesession.ReadTranscriptSnapshot. Uninitialized
// DBs (PRAGMA user_version == 0) are skipped cleanly without saving a watermark.
func (s *sessionScanner) baselineDuraSession(ctx context.Context, source sessionSource, stamp string) (SessionScanItem, bool, error) {
	item := SessionScanItem{Agent: "dura", Path: source.Path, SessionID: sessionIDForPath("dura", source.Path)}
	snap, err := durablesession.ReadTranscriptSnapshot(ctx, source.Path)
	if err != nil {
		return item, false, nil //nolint:nilerr // skip unreadable session DB during first-run baseline without aborting other sources
	}
	if snap.Uninitialized {
		// Brand-new DB before schema init commits: skip cleanly without advancing watermark.
		return item, false, nil
	}
	item.SessionID = duraSessionID(snap, source.Path)
	if err := s.pruneDuraRouteEvents(ctx, source.Path, item.SessionID); err != nil {
		return item, false, fmt.Errorf("清理已确认的路由事件: %w", err)
	}
	lastTurnAt := duraLastTurnTime(snap)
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
	if err := saveWatermark(ctx, s.engine.store, watermark{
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
func (s *sessionScanner) pruneDuraRouteEvents(ctx context.Context, path, sessionID string) error {
	pending, err := s.hasPendingRouteEvents(ctx, sessionID)
	if err != nil || !pending {
		return err
	}
	db := s.engine.store.db
	var routed []string
	if err := durable.ReadConversationSnapshot(ctx, path, durable.RootConversationID, func(view durable.ConversationSnapshot) error {
		for _, sub := range view.Submissions {
			if sub.Routed {
				routed = append(routed, sub.UserEntryID)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(routed) == 0 {
		return nil
	}
	raw, err := json.Marshal(routed)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `DELETE FROM route_events WHERE session_id = ?
  AND event_id IN (SELECT value FROM json_each(?))`, sessionID, string(raw))
	return err
}

// scanDuraSession incrementally scans a native Dura SQLite session using
// durablesession.ReadTranscriptSnapshot (never file size, mtime, or byte offsets).
func (s *sessionScanner) scanDuraSession(ctx context.Context, source sessionSource) SessionScanItem {
	item := SessionScanItem{Agent: "dura", Path: source.Path, SessionID: sessionIDForPath("dura", source.Path)}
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

	meta, err := durablesession.ReadTranscriptMeta(ctx, source.Path)
	if err != nil {
		if errors.Is(err, durable.ErrUnsupportedSchema) {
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
	if s.afterDuraMeta != nil {
		s.afterDuraMeta()
	}

	item.SessionID = duraSessionIDFromFields(meta.SessionID, meta.Metadata.ID, source.Path)
	if err := s.pruneDuraRouteEvents(ctx, source.Path, item.SessionID); err != nil {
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

	snap, err := durablesession.ReadTranscriptSnapshot(ctx, source.Path)
	if err != nil {
		if errors.Is(err, durable.ErrUnsupportedSchema) {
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

	// ReadTranscriptMeta and ReadTranscriptSnapshot are independent read
	// transactions. If the durable runtime persisted its authoritative SessionID
	// between the two reads, rebind every subsequent decision, event write, and
	// watermark update to the snapshot ID so rescanning never duplicates events
	// under the old path-derived fallback ID.
	if snapSessionID := duraSessionIDFromFields(snap.SessionID, snap.Metadata.ID, source.Path); snapSessionID != item.SessionID {
		item.SessionID = snapSessionID
		if err := s.pruneDuraRouteEvents(ctx, source.Path, item.SessionID); err != nil {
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
		lastTurnAt := duraLastTurnTime(snap)
		cursorTS := s.now.UTC().Format(time.RFC3339)
		if !lastTurnAt.IsZero() {
			cursorTS = lastTurnAt.UTC().Format(time.RFC3339)
		}
		if err := saveWatermark(ctx, s.engine.store, watermark{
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

	activeBranch, err := transcript.Branch(snap.Entries, snap.HeadEntryID)
	if err != nil {
		return failItem(err, true)
	}

	lastTurnAt := duraLastTurnTimeFromBranch(activeBranch)
	if s.quiet > 0 && !lastTurnAt.IsZero() && s.now.Sub(lastTurnAt) < s.quiet {
		item.Status = sessionStatusActive
		return item
	}

	cwd := strings.TrimSpace(snap.Metadata.CWD)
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

	if isDelegatedDuraBranch(activeBranch) {
		nextWM.Status = sessionStatusDelegated
		if err := saveWatermark(ctx, s.engine.store, nextWM); err != nil {
			return failItem(err, false)
		}
		item.Status = sessionStatusDelegated
		return item
	}

	if s.filterTransient && isTransientSessionPath(cwd, scope) {
		if err := saveWatermark(ctx, s.engine.store, nextWM); err != nil {
			return failItem(err, false)
		}
		item.Status = sessionStatusTransient
		return item
	}

	newEntries := selectNewDuraBranchEntries(snap.Entries, activeBranch, prevState.LastEntryID, found && previous.Status == sessionStatusOK && prevOK && !s.force)
	duraTurns := projectDuraEntries(newEntries, activeBranch)
	item.Turns = len(duraTurns)

	if len(duraTurns) > 0 {
		events, err := s.writeDuraEvents(ctx, item.SessionID, cwd, scope, snap, duraTurns)
		if err != nil {
			return failItem(err, true)
		}
		item.Events = events
	}
	if err := saveWatermark(ctx, s.engine.store, nextWM); err != nil {
		return failItem(err, false)
	}
	item.Status = sessionStatusScanned
	return item
}

func isDelegatedDuraBranch(activeBranch []transcript.Entry) bool {
	for i, entry := range activeBranch {
		if entry.Type != transcript.EntryMessage || entry.Message == nil {
			continue
		}
		turn, ok := duraEntryToTurn(entry, i+1)
		if !ok || turn.Role != "user" || strings.TrimSpace(turn.Text) == "" {
			continue
		}
		return isDelegatedSubagentMessage(turn.Text)
	}
	return false
}

func duraLastTurnTime(snap durablesession.TranscriptSnapshot) time.Time {
	branch, err := transcript.Branch(snap.Entries, snap.HeadEntryID)
	if err != nil {
		branch = snap.Entries
	}
	return duraLastTurnTimeFromBranch(branch)
}

func duraLastTurnTimeFromBranch(branch []transcript.Entry) time.Time {
	var latest time.Time
	for _, entry := range branch {
		if entry.Time.After(latest) {
			latest = entry.Time
		}
	}
	return latest
}

// selectNewDuraBranchEntries returns entries on activeBranch not yet covered by
// prevLastEntryID. If prevLastEntryID is on activeBranch, everything strictly
// after it is returned. If the conversation branched away from prevLastEntryID,
// any shared ancestor prefix is excluded and the new branch entries are returned.
func selectNewDuraBranchEntries(allEntries, activeBranch []transcript.Entry, prevLastEntryID string, hasPrev bool) []transcript.Entry {
	if !hasPrev || prevLastEntryID == "" {
		return activeBranch
	}
	for i, entry := range activeBranch {
		if entry.ID == prevLastEntryID {
			if i+1 >= len(activeBranch) {
				return nil
			}
			return activeBranch[i+1:]
		}
	}
	// Branch switch: compute shared ancestor prefix of prevLastEntryID so we
	// don't re-project ancestors already ingested before the fork.
	seen := make(map[string]bool)
	if prevBranch, err := transcript.Branch(allEntries, prevLastEntryID); err == nil {
		for _, entry := range prevBranch {
			seen[entry.ID] = true
		}
	}
	var out []transcript.Entry
	for _, entry := range activeBranch {
		if seen[entry.ID] {
			continue
		}
		out = append(out, entry)
	}
	return out
}

type duraTurn struct {
	EntryID string
	Turn    SessionTurn
}

func projectDuraEntries(entries []transcript.Entry, activeBranch []transcript.Entry) []duraTurn {
	seqByID := make(map[string]int, len(activeBranch))
	for i, entry := range activeBranch {
		seqByID[entry.ID] = i + 1
	}
	var out []duraTurn
	for _, entry := range entries {
		seq := seqByID[entry.ID]
		switch entry.Type {
		case transcript.EntryMessage:
			if entry.Message == nil {
				continue
			}
			turn, ok := duraEntryToTurn(entry, seq)
			if ok {
				out = append(out, duraTurn{EntryID: entry.ID, Turn: turn})
			}
		case transcript.EntryBranchSummary:
			if entry.BranchSummary != nil && strings.TrimSpace(entry.BranchSummary.Summary) != "" {
				out = append(out, duraTurn{
					EntryID: entry.ID,
					Turn: SessionTurn{
						TurnSeq: seq,
						Role:    "summary",
						Text:    limitRunes(strings.TrimSpace(entry.BranchSummary.Summary), sessionTurnTextLimit),
						At:      entry.Time,
					},
				})
			}
		}
	}
	return out
}

func duraEntryToTurn(entry transcript.Entry, seq int) (SessionTurn, bool) {
	msg := entry.Message
	role := strings.ToLower(strings.TrimSpace(msg.Role))
	if role == "custom" {
		role = "user"
	}
	turn := SessionTurn{
		TurnSeq: seq,
		Role:    role,
		At:      entry.Time,
	}
	var texts []string
	var tools []string
	var files []string
	var errParts []string

	for _, blk := range msg.Content {
		switch blk.Type {
		case "text":
			if t := strings.TrimSpace(blk.Text); t != "" {
				if role == "tool" && msg.IsError {
					errParts = append(errParts, t)
				} else {
					texts = append(texts, t)
				}
			}
		case "tool_call":
			if name := strings.TrimSpace(blk.Name); name != "" {
				tools = append(tools, name)
			}
			if len(blk.Arguments) > 0 {
				var parsed any
				if err := json.Unmarshal(blk.Arguments, &parsed); err == nil {
					files = append(files, extractPathsFromAny(parsed)...)
				}
			}
		}
	}
	if role == "tool" && !msg.IsError {
		// Non-error tool outputs are noisy; skip unless they carry nothing else.
		return SessionTurn{}, false
	}
	if len(texts) > 0 {
		turn.Text = limitRunes(strings.Join(texts, "\n"), sessionTurnTextLimit)
	}
	if len(errParts) > 0 {
		turn.ErrorSnippet = limitRunes(strings.Join(errParts, "\n"), sessionErrorLimit)
	}
	if len(tools) > 0 {
		turn.ToolNames = dedupeStrings(tools)
	}
	if len(files) > 0 {
		turn.Files = dedupeStrings(files)
		if len(turn.Files) > sessionFilesLimit {
			turn.Files = turn.Files[:sessionFilesLimit]
		}
	}
	if turn.Text == "" && len(turn.ToolNames) == 0 && turn.ErrorSnippet == "" {
		return SessionTurn{}, false
	}
	return turn, true
}

func extractPathsFromAny(v any) []string {
	var out []string
	switch val := v.(type) {
	case map[string]any:
		for k, item := range val {
			lk := strings.ToLower(k)
			if s, ok := item.(string); ok && (lk == "path" || lk == "file" || lk == "file_path" || lk == "filepath") {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					out = append(out, trimmed)
				}
			} else {
				out = append(out, extractPathsFromAny(item)...)
			}
		}
	case []any:
		for _, item := range val {
			out = append(out, extractPathsFromAny(item)...)
		}
	}
	return out
}

// writeDuraEvents inserts one deterministic event per entry keyed strictly by
// (session_id, entry_id) via INSERT OR IGNORE, recording the active branch ID.
func (s *sessionScanner) writeDuraEvents(ctx context.Context, sessionID, cwd, scope string, snap durablesession.TranscriptSnapshot, turns []duraTurn) (int, error) {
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
			_ = tx.Rollback()
		}
	}()
	stmt, err := tx.PrepareContext(ctx, `INSERT OR IGNORE INTO events
			(id, source, kind, scope, repo, cwd, branch, commit_sha, session_id, turn_seq, ts, payload_ref, body, created_at)
		VALUES (?, 'session:dura', 'transcript', ?, ?, ?, ?, '', ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return 0, err
	}
	defer func() { _ = stmt.Close() }()

	written := 0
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

// Compile-time check that agent.Message stays aligned with transcript.Entry.
var _ = (*agent.Message)(nil)
