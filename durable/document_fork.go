package durable

import (
	"context"
	"errors"
	"fmt"
)

// DocumentForkMode selects how a child obtains its starting document.
type DocumentForkMode string

const (
	ForkInitial DocumentForkMode = "initial"
	ForkCurrent DocumentForkMode = "current"
	ForkAsOf    DocumentForkMode = "asOf"
)

type DocumentForkOptions struct {
	Mode DocumentForkMode
	AsOf CommitSeq // Used with ForkAsOf.
}

// ForkDocument copies one committed revision to an independent document key.
// Revision zero selects the latest committed source revision.
func (r *Runtime) ForkDocument(ctx context.Context, source string, revision int64, target string) (Document, error) {
	return r.forkDocument(ctx, func(tx *Tx) (Document, error) {
		return tx.ForkDocument(source, revision, target)
	})
}

// ForkDocumentWithOptions applies the selected document fork policy.
func (r *Runtime) ForkDocumentWithOptions(ctx context.Context, source, target string, opts DocumentForkOptions) (Document, error) {
	return r.forkDocument(ctx, func(tx *Tx) (Document, error) {
		return tx.ForkDocumentWithOptions(source, target, opts)
	})
}

func (r *Runtime) forkDocument(ctx context.Context, copy func(*Tx) (Document, error)) (Document, error) {
	var doc Document
	err := r.Transaction(ctx, func(tx *Tx) error {
		var err error
		doc, err = copy(tx)
		return err
	})
	if err != nil {
		return Document{}, err
	}
	return doc, nil
}

// ForkDocument stages a copy at revision one, preserving its stored version.
func (tx *Tx) ForkDocument(source string, revision int64, target string) (Document, error) {
	if revision < 0 {
		return Document{}, errors.New("durable: a fork revision must be nonnegative")
	}
	if err := tx.validateFork(source, target); err != nil {
		return Document{}, err
	}
	if tx.forkSourceChanged(source) {
		return Document{}, fmt.Errorf("%w: fork source %q has staged writes", ErrConflict, source)
	}
	query := documentRows + ` WHERE r.id = (
		SELECT id FROM document_records WHERE owner IS NULL AND key = ? ORDER BY id DESC LIMIT 1)
		AND ((? = 0 AND r.retired_at IS NULL) OR d.revision = ?)
		ORDER BY d.revision DESC LIMIT 1`
	doc, err := scanDocument(tx.row(query, source, revision, revision))
	return tx.copyDocument(doc, err, target)
}

func (tx *Tx) copyDocument(doc Document, err error, target string) (Document, error) {
	if err != nil {
		return Document{}, err
	}
	if _, changed := tx.docChanges[doc.Record.ID]; changed {
		return Document{}, fmt.Errorf("%w: fork source %q changed in the same transaction", ErrConflict, doc.Key)
	}
	child, err := tx.createDocument(0, target, doc.StoredVersion, doc.Value)
	if err != nil {
		return Document{}, err
	}
	if tx.forkSources == nil {
		tx.forkSources = make(map[DocumentID]struct{})
	}
	tx.forkSources[doc.Record.ID] = struct{}{}
	tx.noteDocument(DocumentChange{
		Kind: DocumentCopied, Record: child.Record, Revision: child.Revision,
		Source: doc.Record.ID, SourceAt: doc.Commit, SourceRevision: doc.Revision,
	})
	return child, nil
}

// ForkDocumentWithOptions stages a copy of the committed source at the
// selected point. ForkInitial leaves the child absent so its first
// GetOrCreateDocument call supplies its initializer. ForkInitial returns a zero Document.
func (tx *Tx) ForkDocumentWithOptions(source, target string, opts DocumentForkOptions) (Document, error) {
	if err := tx.validateFork(source, target); err != nil {
		return Document{}, err
	}
	switch opts.Mode {
	case ForkInitial:
		return Document{}, nil
	case ForkCurrent:
		if tx.forkSourceChanged(source) {
			return Document{}, fmt.Errorf("%w: fork source %q has staged writes", ErrConflict, source)
		}
		doc, err := scanDocument(tx.row(currentDocument, 0, source))
		return tx.copyDocument(doc, err, target)
	case ForkAsOf:
		if opts.AsOf < 0 {
			return Document{}, errors.New("durable: invalid document commit")
		}
		var last CommitSeq
		if err := tx.row("SELECT coalesce(max(seq), 0) FROM commits WHERE seq <> ?", tx.seq).Scan(&last); err != nil {
			return Document{}, err
		}
		if opts.AsOf > last {
			return Document{}, ErrNotFound
		}
		doc, err := scanDocument(tx.row(asOfDocument, 0, source, opts.AsOf, opts.AsOf, opts.AsOf, opts.AsOf))
		return tx.copyDocument(doc, err, target)
	default:
		return Document{}, fmt.Errorf("durable: unknown document fork mode %q", opts.Mode)
	}
}

func (tx *Tx) validateFork(source, target string) error {
	if err := tx.check(); err != nil {
		return err
	}
	if source == "" || target == "" || source == target {
		return errors.New("durable: fork requires distinct document keys")
	}
	var exists bool
	err := tx.row(`SELECT EXISTS(SELECT 1 FROM document_records
		WHERE owner IS NULL AND key = ? AND retired_at IS NULL)`, target).Scan(&exists)
	if err == nil && exists {
		return fmt.Errorf("%w: fork target %q exists", ErrConflict, target)
	}
	return err
}

func (tx *Tx) forkSourceChanged(source string) bool {
	for _, change := range tx.docChanges {
		if change.Record.Owner == 0 && change.Record.Key == source {
			return true
		}
	}
	return false
}
