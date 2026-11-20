// Package pidurable imports an upstream Pi Durable SQLite session as GoPi history.
package pidurable

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	_ "modernc.org/sqlite"
)

var sqlitePrefix = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

type sourceNamespace struct {
	prefix  string
	version int
}

type sourceNamespaceKey struct{}

// sourceTable is shared with document import so every query uses the namespace
// selected in the source transaction. An absent namespace uses default names.
func sourceTable(ctx context.Context, name string) string {
	namespace, _ := ctx.Value(sourceNamespaceKey{}).(sourceNamespace)
	return `"` + namespace.prefix + name + `"`
}

func sqliteFile(path, mode string) (*sql.DB, error) {
	if path == "" || path == ":memory:" {
		return nil, errors.New("a SQLite file path is required")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	if mode == "ro" {
		info, err := os.Stat(absolute)
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%q is not a regular SQLite file", path)
		}
	}
	sqlitePath := filepath.ToSlash(absolute)
	if !strings.HasPrefix(sqlitePath, "/") {
		sqlitePath = "/" + sqlitePath
	}
	values := url.Values{"mode": {mode}, "_pragma": {"busy_timeout(2000)"}}
	if mode == "ro" {
		values.Add("_pragma", "query_only(1)")
	}
	dsn := url.URL{Scheme: "file", Path: sqlitePath, RawQuery: values.Encode()}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

func sourceSnapshot(ctx context.Context, path string, read func(context.Context, *sql.Tx, sourceNamespace) error) (err error) {
	db, err := sqliteFile(path, "ro")
	if err != nil {
		return fmt.Errorf("open Pi Durable source: %w", err)
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("begin Pi Durable source snapshot: %w", err)
	}
	defer tx.Rollback()
	namespace, err := detectSource(ctx, tx)
	if err != nil {
		return err
	}
	ctx = context.WithValue(ctx, sourceNamespaceKey{}, namespace)
	return read(ctx, tx, namespace)
}

func detectSource(ctx context.Context, tx *sql.Tx) (sourceNamespace, error) {
	rows, err := tx.QueryContext(ctx, `SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name`)
	if err != nil {
		return sourceNamespace{}, fmt.Errorf("inspect Pi Durable source SQLite schema: %w", err)
	}
	defer rows.Close()
	var names []string
	var candidates []string
	tables := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return sourceNamespace{}, err
		}
		if prefix, ok := strings.CutSuffix(strings.ToLower(name), "durable_schema"); ok {
			candidates = append(candidates, name)
			if prefix == "" || (sqlitePrefix.MatchString(prefix) && !strings.HasPrefix(prefix, "sqlite_")) {
				names = append(names, name[:len(prefix)])
			}
		}
		tables[strings.ToLower(name)] = true
	}
	if err := rows.Err(); err != nil {
		return sourceNamespace{}, err
	}
	if len(names) != 1 {
		switch {
		case len(candidates) == 0:
			return sourceNamespace{}, errors.New("Pi Durable SQLite schema metadata table durable_schema was not found")
		case len(names) == 0:
			return sourceNamespace{}, fmt.Errorf("invalid Pi Durable SQLite table prefix in %q", candidates)
		default:
			return sourceNamespace{}, fmt.Errorf("multiple Pi Durable SQLite namespaces found in %q; supply a database containing one namespace", candidates)
		}
	}
	namespace := sourceNamespace{prefix: names[0]}
	for _, name := range []string{"durable_metadata", "record_ids", "conversations", "entries", "tasks", "submissions", "documents", "document_revisions"} {
		if !tables[strings.ToLower(namespace.prefix+name)] {
			return sourceNamespace{}, fmt.Errorf("Pi Durable SQLite schema is missing table %q", namespace.prefix+name)
		}
	}
	ctx = context.WithValue(ctx, sourceNamespaceKey{}, namespace)
	query := `SELECT version FROM ` + sourceTable(ctx, "durable_schema") + ` WHERE singleton = 1`
	if err := tx.QueryRowContext(ctx, query).Scan(&namespace.version); err != nil {
		return sourceNamespace{}, fmt.Errorf("read Pi Durable schema version: %w", err)
	}
	if namespace.version != 1 && namespace.version != 2 {
		return sourceNamespace{}, fmt.Errorf("unsupported Pi Durable SQLite schema version %d (supported: 1 and 2)", namespace.version)
	}
	return namespace, nil
}

// Conversation identifies one source transcript, its history parent and its
// optional task owner. IDs are decimal SQLite integer identifiers.
type Conversation struct {
	ID                  string  `json:"id"`
	Parent              *Parent `json:"parent,omitempty"`
	OwnerConversationID string  `json:"ownerConversationId,omitempty"`
	OwnerTaskID         string  `json:"ownerTaskId,omitempty"`
}

// Parent specifies the inclusive point at which a conversation forked.
type Parent struct {
	ConversationID string `json:"conversationId"`
	At             string `json:"at"`
}

type sourceConversation struct {
	Conversation
	Record json.RawMessage `json:"record"`
}

// List enumerates source conversations in ID order from a read-only snapshot.
func List(ctx context.Context, sourcePath string) ([]Conversation, error) {
	conversations := make([]Conversation, 0)
	err := sourceSnapshot(ctx, sourcePath, func(ctx context.Context, tx *sql.Tx, _ sourceNamespace) error {
		records, err := readConversations(ctx, tx)
		if err != nil {
			return err
		}
		for _, record := range records {
			conversations = append(conversations, record.Conversation)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return conversations, nil
}

func readConversations(ctx context.Context, tx *sql.Tx) ([]sourceConversation, error) {
	query := `SELECT id, owner_conversation_id, owner_task_id, record FROM ` + sourceTable(ctx, "conversations") + ` ORDER BY id`
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("read Pi Durable conversations: %w", err)
	}
	defer rows.Close()
	var conversations []sourceConversation
	for rows.Next() {
		var id int64
		var ownerConversation, ownerTask sql.NullInt64
		var record sourceConversation
		var raw []byte
		if err := rows.Scan(&id, &ownerConversation, &ownerTask, &raw); err != nil {
			return nil, err
		}
		record.Record = json.RawMessage(raw)
		record.ID = strconv.FormatInt(id, 10)
		record.OwnerConversationID = nullableID(ownerConversation)
		record.OwnerTaskID = nullableID(ownerTask)
		var decoded struct {
			Parent *struct {
				ConversationID int64 `json:"conversationId"`
				At             int64 `json:"at"`
			} `json:"parent"`
		}
		if err := json.Unmarshal(record.Record, &decoded); err != nil {
			return nil, fmt.Errorf("decode Pi Durable conversation %s: %w", record.ID, err)
		}
		if decoded.Parent != nil {
			record.Parent = &Parent{
				ConversationID: strconv.FormatInt(decoded.Parent.ConversationID, 10),
				At:             strconv.FormatInt(decoded.Parent.At, 10),
			}
		}
		conversations = append(conversations, record)
	}
	return conversations, rows.Err()
}

func nullableID(value sql.NullInt64) string {
	if !value.Valid {
		return ""
	}
	return strconv.FormatInt(value.Int64, 10)
}
