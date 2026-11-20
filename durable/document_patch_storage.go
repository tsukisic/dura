package durable

import (
	"encoding/json"
	"fmt"
)

// A revision without explicit paths is a whole-document write. Initialize
// this optional metadata on the first patch write so existing databases and
// whole-document writers keep their original schema and code paths. On a
// coalesced update, the trigger clears the superseded revision's metadata.
const documentPatchSchema = `
CREATE TABLE IF NOT EXISTS document_patch_paths (
	document_id INTEGER NOT NULL,
	revision INTEGER NOT NULL,
	paths BLOB NOT NULL,
	PRIMARY KEY (document_id, revision),
	FOREIGN KEY (document_id, revision) REFERENCES documents (document_id, revision) ON DELETE CASCADE
);
CREATE TRIGGER IF NOT EXISTS clear_document_patch_paths
AFTER UPDATE OF value, version ON documents
BEGIN
	DELETE FROM document_patch_paths WHERE document_id = NEW.document_id AND revision = NEW.revision;
END;
`

func (tx *Tx) checkPatchHistory(patch DocumentPatch, latest int64, conflict PatchConflict) error {
	var hasPaths bool
	err := tx.sql.QueryRowContext(tx.ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema
		WHERE type = 'table' AND name = 'document_patch_paths')`).Scan(&hasPaths)
	if err != nil {
		return err
	}
	selectWrites := "SELECT d.revision, NULL FROM documents d"
	if hasPaths {
		selectWrites = `SELECT d.revision, p.paths FROM documents d
			LEFT JOIN document_patch_paths p USING (document_id, revision)`
	}
	rows, err := tx.sql.QueryContext(tx.ctx, selectWrites+`
		WHERE d.document_id = ? AND d.revision > ? AND d.revision <= ? ORDER BY d.revision`,
		patch.base.Record.ID, patch.base.Revision, latest)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var revision int64
		var data []byte
		if err := rows.Scan(&revision, &data); err != nil {
			return err
		}
		writes := []patchWrite{{}}
		if data != nil {
			if err := json.Unmarshal(data, &writes); err != nil {
				return fmt.Errorf("durable: read document patch paths for revision %d: %w", revision, err)
			}
		}
		for i, edit := range patch.edits {
			for _, changed := range writes {
				path, overlap := overlappingWrite(edit.write, changed)
				if overlap {
					conflict.Kind = PatchOverlappingWrite
					conflict.ChangedRevision = revision
					conflict.Operation = i + 1
					conflict.Path = documentPointer(path)
					conflict.EditPath = documentPointer(edit.write.Path)
					conflict.ChangedPath = documentPointer(changed.Path)
					return &conflict
				}
			}
		}
	}
	return rows.Err()
}

func (tx *Tx) writeDocumentPatch(doc Document, value []byte, edits []documentEdit) (Document, error) {
	// A schema migration changes the addressing contract for the entire root.
	if doc.StoredVersion != doc.Version {
		return tx.writeDocument(doc, value)
	}
	if _, err := tx.mutate(documentPatchSchema); err != nil {
		return Document{}, err
	}
	writes := make([]patchWrite, 0, len(edits))
	if tx.seq != 0 && doc.Commit == tx.seq {
		var data []byte
		err := tx.sql.QueryRowContext(tx.ctx, `SELECT (SELECT paths FROM document_patch_paths
			WHERE document_id = ? AND revision = ?)`, doc.Record.ID, doc.Revision).Scan(&data)
		if err != nil {
			return Document{}, err
		}
		if data == nil {
			// The transaction already staged a replacement or creation.
			return tx.writeDocument(doc, value)
		}
		if err := json.Unmarshal(data, &writes); err != nil {
			return Document{}, err
		}
	}
	for _, edit := range edits {
		writes = append(writes, edit.write)
	}
	data, err := json.Marshal(writes)
	if err != nil {
		return Document{}, err
	}
	doc, err = tx.writeDocument(doc, value)
	if err != nil {
		return Document{}, err
	}
	_, err = tx.mutate("INSERT INTO document_patch_paths (document_id, revision, paths) VALUES (?, ?, ?)",
		doc.Record.ID, doc.Revision, data)
	if err != nil {
		return Document{}, err
	}
	return doc, nil
}
