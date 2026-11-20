package durable

import (
	"encoding/json"
	"errors"
	"fmt"
)

// RestoreDocumentRevision appends a materialized historical revision at its
// stored definition version. Revision zero creates the document. Later calls
// pass the preceding revision, with one call per key in each transaction.
func (tx *Tx) RestoreDocumentRevision(key string, previous int64, version int, value json.RawMessage) (Document, error) {
	if err := tx.check(); err != nil {
		return Document{}, err
	}
	if key == "" || previous < 0 || version < 1 || !json.Valid(value) {
		return Document{}, errors.New("durable: invalid historical document revision")
	}
	doc, err := tx.currentDocument(0, key)
	if errors.Is(err, ErrNotFound) && previous == 0 {
		return tx.createDocument(0, key, version, value)
	}
	if err != nil && !errors.Is(err, ErrNotFound) {
		return Document{}, err
	}
	if previous == 0 || doc.Revision != previous || (tx.seq != 0 && doc.Commit == tx.seq) {
		return Document{}, fmt.Errorf("%w: historical document %q expected revision %d", ErrConflict, key, previous)
	}
	tx.forceStore = true
	doc = tx.acquireDocument(doc)
	doc.Version = version
	return tx.writeDocument(doc, value)
}
