package pidurable

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/tsukisic/gopi/durable"
)

type documentEvent struct {
	key      string
	previous int64
	version  int
	value    json.RawMessage
}

type documentSourceCommit struct {
	events   []documentEvent
	retire   []string
	sourceID map[int64]bool
}

// importDocuments runs against the same source snapshot as the conversation
// importer. The caller publishes the destination only after import succeeds.
func importDocuments(ctx context.Context, src *sql.Tx, dst *durable.Runtime, conversationID string) (int, error) {
	selected, err := sourceConversationScope(ctx, src, conversationID)
	if err != nil {
		return 0, err
	}
	archive, commits, err := readSourceDocuments(ctx, src, selected)
	if err != nil {
		return 0, err
	}
	seqs := make([]int64, 0, len(commits))
	for seq := range commits {
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)
	for _, seq := range seqs {
		batch := commits[seq]
		info := ImportedDocumentCommit{SourceCommit: seq}
		for id := range batch.sourceID {
			info.SourceIDs = append(info.SourceIDs, id)
		}
		slices.Sort(info.SourceIDs)
		if len(batch.events)+len(batch.retire) > 0 {
			if err := writeDocumentCommit(ctx, dst, batch); err != nil {
				return 0, fmt.Errorf("pidurable: restore document commit %d: %w", seq, err)
			}
			info.Commit, err = dst.LatestCommit(ctx)
			if err != nil {
				return 0, err
			}
		}
		archive.Commits = append(archive.Commits, info)
	}
	if err := dst.Transaction(ctx, func(tx *durable.Tx) error {
		return tx.PutDocument(documentArchiveDefinition, archive)
	}); err != nil {
		return 0, fmt.Errorf("pidurable: store document archive index: %w", err)
	}
	return len(archive.Documents), nil
}

func writeDocumentCommit(ctx context.Context, dst *durable.Runtime, commit *documentSourceCommit) error {
	return dst.Transaction(ctx, func(tx *durable.Tx) error {
		for _, event := range commit.events {
			if _, err := tx.RestoreDocumentRevision(event.key, event.previous, event.version, event.value); err != nil {
				return err
			}
		}
		for _, key := range commit.retire {
			if err := tx.RetireDocument(key); err != nil {
				return err
			}
		}
		return nil
	})
}

func readSourceDocuments(ctx context.Context, tx *sql.Tx, selected []int64) (documentArchive, map[int64]*documentSourceCommit, error) {
	query := `WITH selected(id) AS (SELECT value FROM json_each(?))
		SELECT d.id, d.kind, d.family, d.key_value, d.scope_kind, d.owner_id,
		       d.created_at, d.retired_at, d.record, r.seq, r.kind, r.version, r.content
		FROM ` + sourceTable(ctx, "documents") + ` d
		LEFT JOIN ` + sourceTable(ctx, "document_revisions") + ` r ON r.document_id = d.id
		WHERE d.scope_kind = 'session'
		   OR (d.scope_kind = 'conversation' AND d.owner_id IN (SELECT id FROM selected))
		   OR (d.scope_kind = 'task' AND d.owner_id IN (
		       SELECT t.id FROM ` + sourceTable(ctx, "tasks") + ` t WHERE t.conversation_id IN (SELECT id FROM selected)))
		ORDER BY d.id, r.seq`
	ids, err := json.Marshal(selected)
	if err != nil {
		return documentArchive{}, nil, err
	}
	rows, err := tx.QueryContext(ctx, query, string(ids))
	if err != nil {
		return documentArchive{}, nil, fmt.Errorf("pidurable: read SQLite documents: %w", err)
	}
	defer rows.Close()

	var archive documentArchive
	commits := make(map[int64]*documentSourceCommit)
	commit := func(seq, id int64) *documentSourceCommit {
		batch := commits[seq]
		if batch == nil {
			batch = &documentSourceCommit{sourceID: make(map[int64]bool)}
			commits[seq] = batch
		}
		batch.sourceID[id] = true
		return batch
	}
	var entry *documentArchiveEntry
	var value any
	var version int
	for rows.Next() {
		var row sourceDocumentRow
		if err := row.scan(rows); err != nil {
			return documentArchive{}, nil, fmt.Errorf("pidurable: scan SQLite document: %w", err)
		}
		if entry == nil || entry.SourceID != row.id {
			document, err := row.document()
			if err != nil {
				return documentArchive{}, nil, fmt.Errorf("pidurable: source document %d: %w", row.id, err)
			}
			archive.Documents = append(archive.Documents, documentArchiveEntry{ImportedDocument: document})
			entry = &archive.Documents[len(archive.Documents)-1]
			value, version = nil, 0
			commit(entry.CreatedAt, entry.SourceID)
			if entry.RetiredAt != 0 {
				batch := commit(entry.RetiredAt, entry.SourceID)
				if entry.DurableKey != "" {
					batch.retire = append(batch.retire, entry.DurableKey)
				}
			}
		}
		if !row.seq.Valid {
			continue
		}
		materialized, err := row.materialize(entry, value, version)
		if err != nil {
			return documentArchive{}, nil, fmt.Errorf("pidurable: source document %d commit %d: %w", row.id, row.seq.Int64, err)
		}
		value, version = materialized, int(row.version.Int64)
		data := []byte(row.content.String)
		if row.revisionKind.String == "delta" {
			data, err = json.Marshal(value)
			if err != nil {
				return documentArchive{}, nil, fmt.Errorf("pidurable: encode source document %d commit %d: %w", row.id, row.seq.Int64, err)
			}
		}
		batch := commit(row.seq.Int64, row.id)
		batch.events = append(batch.events, documentEvent{
			key: entry.DurableKey, previous: int64(len(entry.Revisions)), version: version, value: data,
		})
		entry.Revisions = append(entry.Revisions, archivedDocumentRevision{
			SourceCommit: row.seq.Int64, Kind: row.revisionKind.String, Version: version, Content: row.content.String,
		})
	}
	if err := rows.Err(); err != nil {
		return documentArchive{}, nil, fmt.Errorf("pidurable: read SQLite documents: %w", err)
	}
	return archive, commits, nil
}

type sourceDocumentRow struct {
	id, owner, created int64
	retired, seq       sql.NullInt64
	family             int
	kind, key, scope   string
	record             []byte
	revisionKind       sql.NullString
	version            sql.NullInt64
	content            sql.NullString
}

func (row *sourceDocumentRow) scan(rows *sql.Rows) error {
	return rows.Scan(&row.id, &row.kind, &row.family, &row.key, &row.scope, &row.owner,
		&row.created, &row.retired, &row.record, &row.seq, &row.revisionKind, &row.version, &row.content)
}

func (row sourceDocumentRow) document() (ImportedDocument, error) {
	var record struct {
		ID    int64   `json:"id"`
		Kind  *string `json:"kind"`
		Key   *string `json:"key"`
		Scope struct {
			Kind           string `json:"kind"`
			TaskID         int64  `json:"taskId"`
			ConversationID int64  `json:"conversationId"`
		} `json:"scope"`
		History   string `json:"history"`
		Fork      string `json:"fork"`
		CreatedAt int64  `json:"createdAt"`
		RetiredAt *int64 `json:"retiredAt"`
	}
	if _, err := decodeChordJSON(row.record); err != nil {
		return ImportedDocument{}, err
	}
	if err := json.Unmarshal(row.record, &record); err != nil {
		return ImportedDocument{}, fmt.Errorf("invalid document record: %w", err)
	}
	kind, kindErr := decodeChordJSON([]byte(row.kind))
	key, keyErr := decodeChordJSON([]byte(row.key))
	if kindErr != nil || keyErr != nil || record.Kind == nil || kind != *record.Kind ||
		row.id <= 0 || row.id > maxPiInteger || row.id != record.ID ||
		row.created <= 0 || row.created > maxPiInteger || row.created != record.CreatedAt ||
		row.retired.Valid != (record.RetiredAt != nil) ||
		(row.retired.Valid && (row.retired.Int64 != *record.RetiredAt ||
			row.retired.Int64 < row.created || row.retired.Int64 > maxPiInteger)) {
		return ImportedDocument{}, fmt.Errorf("document record disagrees with indexed metadata or contains invalid IDs or commits")
	}
	if record.Key == nil && (row.family != 0 || key != "") || record.Key != nil && (row.family != 1 || key != *record.Key) {
		return ImportedDocument{}, fmt.Errorf("document family key disagrees with indexed metadata")
	}
	if row.scope != record.Scope.Kind || row.owner < 0 || row.owner > maxPiInteger {
		return ImportedDocument{}, fmt.Errorf("invalid document scope")
	}
	switch row.scope {
	case "session":
		if row.owner != 0 || record.Scope.TaskID != 0 || record.Scope.ConversationID != 0 {
			return ImportedDocument{}, fmt.Errorf("session document has an owner")
		}
	case "task":
		if row.owner == 0 || row.owner != record.Scope.TaskID || record.Scope.ConversationID != 0 {
			return ImportedDocument{}, fmt.Errorf("task document owner disagrees with indexed metadata")
		}
	case "conversation":
		if row.owner == 0 || row.owner != record.Scope.ConversationID || record.Scope.TaskID != 0 {
			return ImportedDocument{}, fmt.Errorf("conversation document owner disagrees with indexed metadata")
		}
	default:
		return ImportedDocument{}, fmt.Errorf("unsupported document scope %q", row.scope)
	}
	if row.scope == "conversation" {
		if (record.History != "latest" && record.History != "rewindable") ||
			(record.Fork != "current" && record.Fork != "initial" && !(record.History == "rewindable" && record.Fork == "asOf")) {
			return ImportedDocument{}, fmt.Errorf("unsupported document history %q or fork policy %q", record.History, record.Fork)
		}
	} else if record.History != "" || record.Fork != "" {
		return ImportedDocument{}, fmt.Errorf("unsupported history or fork policy for %s scope", row.scope)
	}
	if !row.seq.Valid && (!row.retired.Valid || record.History == "rewindable") {
		return ImportedDocument{}, fmt.Errorf("missing required base")
	}

	doc := ImportedDocument{
		SourceID: row.id, Kind: *record.Kind, Key: record.Key,
		Scope:     SourceDocumentScope{Kind: row.scope, OwnerID: row.owner},
		CreatedAt: row.created, RetiredAt: row.retired.Int64, History: record.History, Fork: record.Fork,
	}
	if row.seq.Valid {
		doc.DurableKey = fmt.Sprintf("pidurable:document:%d", doc.SourceID)
	}
	return doc, nil
}

func (row sourceDocumentRow) materialize(entry *documentArchiveEntry, value any, version int) (any, error) {
	seq := row.seq.Int64
	if seq < entry.CreatedAt || seq > maxPiInteger || entry.RetiredAt > 0 && seq > entry.RetiredAt ||
		!row.revisionKind.Valid || !row.version.Valid || row.version.Int64 < 1 || row.version.Int64 > maxPiInteger ||
		!row.content.Valid {
		return nil, fmt.Errorf("invalid SQLite revision metadata")
	}
	if len(entry.Revisions) == 0 && entry.History == "rewindable" && seq != entry.CreatedAt {
		return nil, fmt.Errorf("missing creation revision")
	}
	content := []byte(row.content.String)
	var err error
	switch row.revisionKind.String {
	case "base":
		value, err = decodeChordJSON(content)
	case "delta":
		if version == 0 {
			return nil, fmt.Errorf("delta has no preceding base")
		}
		if int64(version) != row.version.Int64 {
			return nil, fmt.Errorf("delta changes stored version from %d to %d without a base", version, row.version.Int64)
		}
		value, err = applyChordOps(value, content)
	default:
		return nil, fmt.Errorf("unsupported revision kind %q", row.revisionKind.String)
	}
	if err != nil {
		return nil, err
	}
	if _, ok := value.(map[string]any); !ok {
		return nil, fmt.Errorf("document revision must materialize to a JSON object")
	}
	return value, nil
}
