package durable

import (
	"bytes"
	"context"
	"errors"
	"time"
)

// CommitPersistence selects when a transaction's changes reach storage.
type CommitPersistence uint8

const (
	PersistImmediately CommitPersistence = iota
	PersistDeferred
)

// DeferUntilFlush describes a hold with no deadline of its own.
const DeferUntilFlush time.Duration = -1

// CommitOptions configures one transaction. A deferred transaction holds only
// updates to existing, unowned HistoryLatest or HistorySnapshot documents with ForkInitial at
// their stored version. All other writes are stored before the call returns.
// Within defaults to Runtime Options.PersistWithin. A pointer to zero
// requests immediate persistence, and DeferUntilFlush sets no deadline.
type CommitOptions struct {
	Persistence CommitPersistence
	Within      *time.Duration
}

type commitWindow struct {
	deferred bool
	within   time.Duration
}

func (r *Runtime) commitDeadline(opts CommitOptions) (commitWindow, error) {
	switch opts.Persistence {
	case PersistImmediately:
		if opts.Within != nil {
			return commitWindow{}, errors.New("durable: a persistence deadline requires PersistDeferred")
		}
		return commitWindow{}, nil
	case PersistDeferred:
		within := r.persistWithin
		if opts.Within != nil {
			within = *opts.Within
		}
		if within < 0 && within != DeferUntilFlush {
			return commitWindow{}, errors.New("durable: invalid persistence deadline")
		}
		return commitWindow{deferred: within != 0, within: within}, nil
	default:
		return commitWindow{}, errors.New("durable: invalid commit persistence")
	}
}

type documentKey struct {
	owner TaskID
	key   string
}

func keyFor(record DocumentRecord) documentKey { return documentKey{record.Owner, record.Key} }

type heldDocument struct {
	document Document
	deadline time.Time
	serial   uint64
}

func (h heldDocument) detached() Document {
	doc := h.document
	doc.Value = bytes.Clone(doc.Value)
	return doc
}

func (tx *Tx) currentDocument(owner TaskID, key string) (Document, error) {
	address := documentKey{owner, key}
	if err := tx.awaitPublication(&address); err != nil {
		return Document{}, err
	}
	return scanDocument(tx.sql.QueryRowContext(tx.ctx, currentDocument, owner, key))
}

func (tx *Tx) acquireDocument(doc Document) Document {
	key := keyFor(doc.Record)
	held, ok := tx.runtime.held[key]
	if !ok || held.document.Record.ID != doc.Record.ID {
		return doc
	}
	if tx.acquired == nil {
		tx.acquired = make(map[documentKey]heldDocument)
	}
	tx.acquired[key] = held
	if tx.seq != 0 && doc.Commit == tx.seq {
		return doc
	}
	return held.detached()
}

func (tx *Tx) setDocumentPolicy(doc Document, def DocumentDefinition) {
	if !tx.allowDefer || doc.Record.Owner != 0 {
		return
	}
	canDefer := def.History == HistoryLatest || def.History == HistorySnapshot
	if doc.StoredVersion != def.Version || !canDefer || def.Fork != ForkInitial {
		delete(tx.policies, doc.Record.ID)
		return
	}
	if tx.seq != 0 && doc.Commit == tx.seq {
		return
	}
	if tx.policies == nil {
		tx.policies = make(map[DocumentID]struct{})
	}
	tx.policies[doc.Record.ID] = struct{}{}
}

func (tx *Tx) deferredWrites(window commitWindow) map[documentKey]heldDocument {
	if !window.deferred || tx.forceStore || tx.otherWrites || len(tx.docChanges) == 0 ||
		len(tx.policies) < len(tx.docChanges) {
		return nil
	}
	// Store read dependencies together with derived data when only the
	// derived document would otherwise be held and flushed independently.
	for _, acquired := range tx.acquired {
		if _, written := tx.docChanges[acquired.document.Record.ID]; !written {
			return nil
		}
	}
	var deadline time.Time
	if window.within != DeferUntilFlush {
		deadline = tx.runtime.Now().Add(window.within)
	}
	held := make(map[documentKey]heldDocument, len(tx.docChanges))
	for id, change := range tx.docChanges {
		doc, tracked := tx.docValues[id]
		_, permitted := tx.policies[id]
		if !tracked || !permitted || change.Kind != DocumentChanged || change.Record.CreatedAt == tx.seq {
			return nil
		}
		key := keyFor(doc.Record)
		doc.Deferred = true
		doc.Revision--
		doc.Commit = tx.docBaselines[id]
		due := deadline
		earlier := tx.acquired[key].deadline
		if !earlier.IsZero() && (due.IsZero() || earlier.Before(due)) {
			due = earlier
		}
		held[key] = heldDocument{document: doc, deadline: due}
	}
	return held
}

func (tx *Tx) storeAcquired() error {
	for _, held := range tx.acquired {
		if _, written := tx.docChanges[held.document.Record.ID]; written {
			continue
		}
		if _, err := tx.writeDocument(held.document, held.document.Value); err != nil {
			return err
		}
	}
	return nil
}

// FlushDeferred stores every currently held document in one transaction.
// It also serves as a boundary before an application discards live views.
func (r *Runtime) FlushDeferred(ctx context.Context) error {
	return r.Transaction(ctx, func(tx *Tx) error { return tx.flushDeferred(false) })
}

func (tx *Tx) flushDeferred(atDeadline bool) error {
	if err := tx.awaitPublication(nil); err != nil {
		return err
	}
	r := tx.runtime
	if len(r.held) == 0 || (atDeadline && (r.deadline.IsZero() || r.Now().Before(r.deadline))) {
		return nil
	}
	for _, held := range r.held {
		tx.acquireDocument(held.document)
	}
	if err := tx.storeAcquired(); err != nil {
		return r.failStorage(err)
	}
	return nil
}

// The commit group owns the publication gate while rearming the timer.
func (r *Runtime) updateDeferredTimer() {
	var deadline time.Time
	for _, held := range r.held {
		if due := held.deadline; !due.IsZero() && (deadline.IsZero() || due.Before(deadline)) {
			deadline = due
		}
	}
	r.mu.Lock()
	closed := r.closed || r.storageErr != nil
	r.mu.Unlock()
	if closed {
		deadline = time.Time{}
	}
	if deadline.Equal(r.deadline) && r.stopDeadline != nil {
		return
	}
	if r.stopDeadline != nil {
		r.stopDeadline()
		r.stopDeadline = nil
	}
	r.deadline = deadline
	if deadline.IsZero() {
		return
	}
	wake := func() { go r.flushAtDeadline(deadline) }
	if r.setTimer != nil {
		r.stopDeadline = r.setTimer(deadline, wake)
	}
	if r.stopDeadline == nil {
		timer := time.AfterFunc(deadline.Sub(r.Now()), wake)
		r.stopDeadline = func() { timer.Stop() }
	}
}

func (r *Runtime) flushAtDeadline(deadline time.Time) {
	_ = r.Transaction(context.Background(), func(tx *Tx) error {
		if err := tx.awaitPublication(nil); err != nil {
			return err
		}
		if !deadline.Equal(r.deadline) {
			return nil
		}
		// A host timer may wake early. The group recomputes the deadline when
		// this job settles and re-arms it if the changes are still held.
		if r.stopDeadline != nil {
			r.stopDeadline()
			r.stopDeadline = nil
		}
		return tx.flushDeferred(true)
	})
}
