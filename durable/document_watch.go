package durable

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"time"
)

// DocumentSubscription follows one incarnation from a revision cursor. It
// has one consumer and runs without a background goroutine.
type DocumentSubscription struct {
	runtime    *Runtime
	def        DocumentDefinition
	owner      TaskID
	id         DocumentID
	afterID    DocumentID
	revision   int64
	retired    bool
	liveSerial uint64
	liveValue  []byte
}

// WatchDocument subscribes after a persisted revision. Use zero to read from
// the first revision of the current incarnation.
func (r *Runtime) WatchDocument(def DocumentDefinition, afterRevision int64) (*DocumentSubscription, error) {
	return r.watchDocument(context.Background(), 0, def, afterRevision)
}

// WatchTaskDocument follows a document belonging to owner until retirement.
func (r *Runtime) WatchTaskDocument(ctx context.Context, owner TaskID, def DocumentDefinition, afterRevision int64) (*DocumentSubscription, error) {
	if owner <= 0 {
		return nil, errors.New("durable: a task document requires a positive owner ID")
	}
	if _, err := r.GetTask(ctx, owner); err != nil {
		return nil, err
	}
	return r.watchDocument(ctx, owner, def, afterRevision)
}

func (r *Runtime) watchDocument(ctx context.Context, owner TaskID, def DocumentDefinition, afterRevision int64) (*DocumentSubscription, error) {
	if err := def.validate(); err != nil {
		return nil, err
	}
	if afterRevision < 0 {
		return nil, errors.New("durable: a document cursor must be nonnegative")
	}
	if _, err := r.updates(); err != nil {
		return nil, err
	}
	s := &DocumentSubscription{runtime: r, def: def, owner: owner, revision: afterRevision}
	err := r.queryPublished(ctx, `SELECT
		coalesce(max(CASE WHEN retired_at IS NULL THEN id END), 0), coalesce(max(id), 0)
		FROM document_records r WHERE `+documentAddress, owner, def.Key).Scan(&s.id, &s.afterID)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// Next returns the next stored revision or the latest held value. A held
// value carries its stored revision and Deferred is true. Retirement is delivered once as
// a Document with RetiredAt set and an empty Value. Later calls return
// ErrDocumentRetired. A content update in the retirement commit is available
// through historical reads and the subscription delivers only the retirement.
func (s *DocumentSubscription) Next(ctx context.Context) (Document, error) {
	for {
		changed, err := s.runtime.updates()
		if err != nil {
			return Document{}, err
		}
		doc, err := s.next(ctx)
		if !errors.Is(err, ErrNotFound) {
			return doc, err
		}
		if err := awaitWork(ctx, changed, time.Time{}); err != nil {
			return Document{}, err
		}
	}
}

func (s *DocumentSubscription) next(ctx context.Context) (Document, error) {
	doc, err := s.readNext(ctx)
	if err != nil || doc.Record.RetiredAt != 0 && doc.Value == nil {
		return doc, err
	}
	doc, err = s.def.materialize(doc)
	if err == nil && !doc.Deferred {
		s.revision = doc.Revision
		s.liveValue = nil
	}
	return doc, err
}

func (s *DocumentSubscription) readNext(ctx context.Context) (Document, error) {
	if s.retired {
		return Document{}, ErrDocumentRetired
	}
	r := s.runtime
	if err := r.lockRead(ctx); err != nil {
		return Document{}, err
	}
	defer r.unlockPublished()
	if s.id == 0 {
		err := r.db.QueryRowContext(ctx, `SELECT id FROM document_records r WHERE `+
			documentAddress+` AND id > ? ORDER BY id LIMIT 1`, s.owner, s.def.Key, s.afterID).Scan(&s.id)
		if errors.Is(err, sql.ErrNoRows) {
			if s.owner != 0 {
				task, err := scanTask(r.db.QueryRowContext(ctx, "SELECT "+taskColumns+" FROM tasks WHERE id = ?", s.owner))
				if err == nil && task.Status.Terminal() {
					return Document{}, ErrDocumentRetired
				}
			}
			return Document{}, ErrNotFound
		}
		if err != nil {
			return Document{}, err
		}
	}
	for {
		doc, err := scanDocument(r.db.QueryRowContext(ctx, documentRows+`
			WHERE r.id = ? AND (d.revision > ? OR r.retired_at IS NOT NULL)
			ORDER BY (d.revision > ?) DESC,
				CASE WHEN d.revision > ? THEN d.revision ELSE -d.revision END LIMIT 1`,
			s.id, s.revision, s.revision, s.revision))
		if errors.Is(err, ErrNotFound) {
			held, found := r.held[documentKey{s.owner, s.def.Key}]
			if found && held.document.Record.ID == s.id && held.serial > s.liveSerial &&
				held.document.Revision >= s.revision && held.document.StoredVersion == s.def.Version {
				s.liveSerial = held.serial
				s.liveValue = held.document.Value
				return held.detached(), nil
			}
		}
		if err != nil {
			return Document{}, err
		}
		if doc.Record.RetiredAt != 0 && (doc.Commit >= doc.Record.RetiredAt || doc.Revision <= s.revision) {
			s.retired = true
			s.liveValue = nil
			doc.Commit, doc.Value = doc.Record.RetiredAt, nil
			return doc, nil
		}
		// A flush can store the exact content this watch already delivered.
		if doc.Revision == s.revision+1 && s.liveValue != nil &&
			doc.StoredVersion == s.def.Version && bytes.Equal(s.liveValue, doc.Value) {
			s.revision = doc.Revision
			s.liveValue = nil
			continue
		}
		return doc, nil
	}
}
