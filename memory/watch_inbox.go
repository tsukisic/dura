package memory

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Watchers and the inbox are the two places an observation turns into an
// action: a watcher asks a semantic question when a project settles, and the
// inbox holds the work a heavier agent should pick up. Both are simple CRUD
// here; the trigger that fills them arrives with the classifier.

const inboxListMaxLimit = 200

// The kinds and statuses each table accepts, named once so the CLI, the MCP
// server and the store cannot drift apart.
var (
	watcherKinds  = []string{"remember", "notify", "inbox"}
	inboxStatuses = []string{"pending", "acked", "dismissed"}
)

type Watcher struct {
	ID        string          `json:"id"`
	Kind      string          `json:"kind"`
	Scope     string          `json:"scope"`
	Name      string          `json:"name"`
	Spec      json.RawMessage `json:"spec"`
	State     json.RawMessage `json:"state,omitempty"`
	Enabled   bool            `json:"enabled"`
	Once      bool            `json:"once"`
	Cooldown  int             `json:"cooldownSec"`
	LastFired string          `json:"lastFiredAt,omitempty"`
	CreatedAt string          `json:"createdAt"`
}

type WatcherInput struct {
	Kind      string `json:"kind"`
	Scope     string `json:"scope"`
	Name      string `json:"name"`
	Condition string `json:"condition"`
	Once      bool   `json:"once"`
	Cooldown  int    `json:"cooldownSec"`
}

// AddWatcher stores one semantic watcher. The condition is what Jev is asked
// later, so an empty one is refused here rather than at trigger time.
func (e *MemoryEngine) AddWatcher(in WatcherInput) (Watcher, error) {
	kind := strings.ToLower(strings.TrimSpace(in.Kind))
	if kind == "" {
		kind = "notify"
	}
	if !slices.Contains(watcherKinds, kind) {
		return Watcher{}, fmt.Errorf("未知哨兵类型 %q，可选 %s", in.Kind, strings.Join(watcherKinds, "、"))
	}
	condition := strings.TrimSpace(in.Condition)
	if condition == "" {
		return Watcher{}, errors.New("哨兵需要一个自然语言条件")
	}
	if len([]rune(condition)) > 2000 {
		return Watcher{}, errors.New("哨兵条件最多 2000 字")
	}
	name := oneLineText(in.Name)
	if name == "" {
		name = limitRunes(condition, 60)
	}
	scope, err := e.resolveMemoryScope("", in.Scope)
	if err != nil {
		return Watcher{}, err
	}
	spec, err := json.Marshal(map[string]string{"condition": condition})
	if err != nil {
		return Watcher{}, err
	}
	state, err := json.Marshal(map[string]any{})
	if err != nil {
		return Watcher{}, err
	}
	now := e.now()
	watcher := Watcher{ID: "w_" + strings.TrimPrefix(newMemoryID(), "m_"), Kind: kind,
		Scope: scope.Scope, Name: name, Spec: spec, State: state, Enabled: true,
		Once: in.Once, Cooldown: max(0, in.Cooldown), CreatedAt: now.Format(time.RFC3339)}
	if _, err := e.store.db.Exec(`INSERT INTO watchers
			(id, kind, scope, name, spec_json, state_json, enabled, once, cooldown_sec, created_at)
		VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?)`,
		watcher.ID, kind, scope.Scope, name, string(spec), string(state),
		boolInt(in.Once), watcher.Cooldown, watcher.CreatedAt); err != nil {
		return Watcher{}, err
	}
	return watcher, nil
}

// ListWatchers returns the watchers, newest first, optionally for one scope.
func (e *MemoryEngine) ListWatchers(scope string) ([]Watcher, error) {
	scope = strings.TrimSpace(scope)
	rows, err := e.store.db.Query(`SELECT id, kind, COALESCE(scope, ''), COALESCE(name, ''),
			spec_json, COALESCE(state_json, ''), COALESCE(enabled, 1), COALESCE(once, 0),
			COALESCE(cooldown_sec, 0), COALESCE(last_fired_at, ''), COALESCE(created_at, '')
		FROM watchers WHERE (? = '' OR scope = ?)
		ORDER BY COALESCE(created_at, '') DESC, rowid DESC`, scope, scope)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	watchers := []Watcher{}
	for rows.Next() {
		var watcher Watcher
		var spec, state string
		var enabled, once int
		if err := rows.Scan(&watcher.ID, &watcher.Kind, &watcher.Scope, &watcher.Name, &spec, &state,
			&enabled, &once, &watcher.Cooldown, &watcher.LastFired, &watcher.CreatedAt); err != nil {
			return nil, err
		}
		watcher.Spec, watcher.State = json.RawMessage(spec), json.RawMessage(state)
		watcher.Enabled, watcher.Once = enabled != 0, once != 0
		watchers = append(watchers, watcher)
	}
	return watchers, rows.Err()
}

// DeleteWatcher removes one watcher; ok is false when the id is unknown.
func (e *MemoryEngine) DeleteWatcher(id string) (bool, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return false, errors.New("删除哨兵需要 id")
	}
	result, err := e.store.db.Exec(`DELETE FROM watchers WHERE id = ?`, id)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return affected > 0, nil
}

type InboxItem struct {
	ID        string          `json:"id"`
	Source    string          `json:"source"`
	Scope     string          `json:"scope"`
	Title     string          `json:"title"`
	Body      string          `json:"body"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Status    string          `json:"status"`
	CreatedAt string          `json:"createdAt"`
	AckedAt   string          `json:"ackedAt,omitempty"`
}

type InboxInput struct {
	Source  string          `json:"source"`
	Scope   string          `json:"scope"`
	Title   string          `json:"title"`
	Body    string          `json:"body"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// PushInbox adds one item for a downstream agent to pick up.
func (e *MemoryEngine) PushInbox(in InboxInput) (InboxItem, error) {
	title := oneLineText(in.Title)
	if title == "" {
		return InboxItem{}, errors.New("收件箱条目的标题为空")
	}
	if len([]rune(title)) > 240 {
		return InboxItem{}, errors.New("收件箱条目标题最多 240 字")
	}
	body := strings.TrimSpace(in.Body)
	if len([]rune(body)) > 8000 {
		return InboxItem{}, errors.New("收件箱条目正文最多 8000 字")
	}
	source := oneLineText(in.Source)
	if source == "" {
		source = "control"
	}
	var scope MemoryScope
	var err error
	if strings.TrimSpace(in.Scope) != "" {
		scope, err = e.resolveMemoryScope("", in.Scope)
		if err != nil {
			return InboxItem{}, err
		}
	}
	payload := strings.TrimSpace(string(in.Payload))
	if payload == "" || !json.Valid([]byte(payload)) {
		payload = "{}"
	}
	item := InboxItem{ID: "i_" + strings.TrimPrefix(newMemoryID(), "m_"), Source: source,
		Scope: scope.Scope, Title: title, Body: body, Payload: json.RawMessage(payload),
		Status: "pending", CreatedAt: e.now().Format(time.RFC3339)}
	if _, err := e.store.db.Exec(`INSERT INTO inbox
			(id, source, scope, title, body, payload_json, status, created_at)
		VALUES (?, ?, ?, ?, ?, ?, 'pending', ?)`,
		item.ID, item.Source, item.Scope, item.Title, item.Body, payload, item.CreatedAt); err != nil {
		return InboxItem{}, err
	}
	return item, nil
}

// PushInboxIdempotent inserts an inbox item keyed by the caller-supplied
// deterministic primary key stableID. Repeated retries with the same stableID
// are strictly idempotent and return (stableID, false, nil) without creating
// duplicate rows.
func (e *MemoryEngine) PushInboxIdempotent(ctx context.Context, stableID string, in InboxInput) (id string, created bool, err error) {
	if e == nil || e.store == nil {
		return "", false, errors.New("记忆存储未打开")
	}
	ctx = contextOrBackground(ctx)
	if err := ctx.Err(); err != nil {
		return "", false, err
	}
	stableID = strings.TrimSpace(stableID)
	if stableID == "" {
		return "", false, errors.New("收件箱幂等键 stableID 不能为空")
	}
	title := oneLineText(in.Title)
	if title == "" {
		return "", false, errors.New("收件箱条目的标题为空")
	}
	if len([]rune(title)) > 240 {
		return "", false, errors.New("收件箱条目标题最多 240 字")
	}
	body := strings.TrimSpace(in.Body)
	if len([]rune(body)) > 8000 {
		return "", false, errors.New("收件箱条目正文最多 8000 字")
	}
	source := oneLineText(in.Source)
	if source == "" {
		source = "dura"
	}
	var scope MemoryScope
	if strings.TrimSpace(in.Scope) != "" {
		scope, err = e.resolveMemoryScope("", in.Scope)
		if err != nil {
			return "", false, err
		}
	}
	payload := strings.TrimSpace(string(in.Payload))
	if payload == "" || !json.Valid([]byte(payload)) {
		payload = "{}"
	}
	createdAt := e.now().UTC().Format(time.RFC3339)
	res, err := e.store.db.ExecContext(ctx, `INSERT OR IGNORE INTO inbox
			(id, source, scope, title, body, payload_json, status, created_at)
		VALUES (?, ?, ?, ?, ?, ?, 'pending', ?)`,
		stableID, source, scope.Scope, title, body, payload, createdAt)
	if err != nil {
		return "", false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return "", false, err
	}
	return stableID, affected > 0, nil
}

// ListInbox returns pending items newest first by default.
func (e *MemoryEngine) ListInbox(status string, limit int) ([]InboxItem, error) {
	status = strings.ToLower(strings.TrimSpace(status))
	if status == "" {
		status = "pending"
	}
	if status != "all" && !slices.Contains(inboxStatuses, status) {
		return nil, fmt.Errorf("未知收件箱状态 %q，可选 pending、acked、dismissed、all", status)
	}
	if limit <= 0 {
		limit = 50
	}
	limit = min(limit, inboxListMaxLimit)
	rows, err := e.store.db.Query(`SELECT id, COALESCE(source, ''), COALESCE(scope, ''), title,
			COALESCE(body, ''), COALESCE(payload_json, '{}'), status,
			COALESCE(created_at, ''), COALESCE(acked_at, '')
		FROM inbox WHERE (? = 'all' OR status = ?)
		ORDER BY COALESCE(created_at, '') DESC, rowid DESC LIMIT ?`, status, status, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	items := []InboxItem{}
	for rows.Next() {
		var item InboxItem
		var payload string
		if err := rows.Scan(&item.ID, &item.Source, &item.Scope, &item.Title, &item.Body,
			&payload, &item.Status, &item.CreatedAt, &item.AckedAt); err != nil {
			return nil, err
		}
		item.Payload = json.RawMessage(payload)
		items = append(items, item)
	}
	return items, rows.Err()
}

// AckInbox marks an item done, so a later pull no longer returns it.
func (e *MemoryEngine) AckInbox(id string) (bool, error) { return e.closeInbox(id, "acked") }

// DismissInbox drops an item without doing it.
func (e *MemoryEngine) DismissInbox(id string) (bool, error) { return e.closeInbox(id, "dismissed") }

func (e *MemoryEngine) closeInbox(id, status string) (bool, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return false, errors.New("收件箱操作需要 id")
	}
	result, err := e.store.db.Exec(`UPDATE inbox SET status = ?, acked_at = ? WHERE id = ? AND status = 'pending'`,
		status, e.now().Format(time.RFC3339), id)
	if err != nil {
		return false, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if affected > 0 {
		return true, nil
	}
	// Saying "already done" is more useful than a silent false when the same
	// item is pulled twice.
	var existing string
	err = e.store.db.QueryRow(`SELECT status FROM inbox WHERE id = ?`, id).Scan(&existing)
	if errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("%w：%s", errMemoryMissing, id)
	}
	return false, err
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}
