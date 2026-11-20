package durable

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/tsukisic/gopi/internal/chord"
)

// PatchConflictKind explains why a patch could not be applied.
type PatchConflictKind string

const (
	PatchBaselineMismatch PatchConflictKind = "baseline"
	PatchDocumentRetired  PatchConflictKind = "retired"
	PatchDocumentRebuilt  PatchConflictKind = "rebuilt"
	PatchVersionChanged   PatchConflictKind = "version"
	PatchOverlappingWrite PatchConflictKind = "overlap"
)

// PatchConflict describes a failed baseline check or intervening write.
// For overlaps, Operation is the one-based patch operation number and Path
// is the overlapping JSON Pointer. An empty pointer is the document root.
// EditPath and ChangedPath identify the enclosing edits, including arrays.
type PatchConflict struct {
	Kind            PatchConflictKind
	Base            DocumentRecord
	Current         DocumentRecord
	BaseRevision    int64
	CurrentRevision int64
	BaseVersion     int
	CurrentVersion  int
	ChangedRevision int64
	Operation       int
	Path            string
	EditPath        string
	ChangedPath     string
}

func (err *PatchConflict) Error() string {
	address := fmt.Sprintf("durable: patch for %q (owner %d, record %d, revision %d)",
		err.Base.Key, err.Base.Owner, err.Base.ID, err.BaseRevision)
	switch err.Kind {
	case PatchOverlappingWrite:
		return fmt.Sprintf("%s: operation %d overlaps revision %d at JSON Pointer %q",
			address, err.Operation, err.ChangedRevision, err.Path)
	case PatchDocumentRebuilt:
		return fmt.Sprintf("%s: replaced by record %d at revision %d",
			address, err.Current.ID, err.CurrentRevision)
	case PatchDocumentRetired:
		return fmt.Sprintf("%s: document retired", address)
	case PatchVersionChanged:
		return fmt.Sprintf("%s: version changed from %d to %d", address, err.BaseVersion, err.CurrentVersion)
	default:
		return fmt.Sprintf("%s: baseline differs from stored revision", address)
	}
}

func (err *PatchConflict) Unwrap() error { return ErrConflict }

func (err *PatchConflict) Is(target error) bool {
	return (err.Kind == PatchDocumentRetired && target == ErrDocumentRetired) ||
		(err.Kind == PatchVersionChanged && target == ErrDocumentVersion)
}

// ApplyDocumentPatch commits a prepared patch and returns the stored document.
func (r *Runtime) ApplyDocumentPatch(ctx context.Context, patch DocumentPatch) (Document, error) {
	var doc Document
	err := r.Transaction(ctx, func(tx *Tx) error {
		var err error
		doc, err = tx.ApplyDocumentPatch(patch)
		return err
	})
	if err != nil {
		return Document{}, err
	}
	return doc, nil
}

// ApplyDocumentPatch stages a patch in the current transaction. Disjoint
// writes can merge across revisions. A write to a subtree overlaps writes to
// its descendants. Whole-document replacements and version changes cover
// the root, permutations cover their array, and text operations cover their
// string. Overlaps return a *PatchConflict.
//
// Call it before a transition that retires its task-owned document. The
// returned revision becomes durable when the enclosing transaction commits.
func (tx *Tx) ApplyDocumentPatch(patch DocumentPatch) (Document, error) {
	if err := tx.check(); err != nil {
		return Document{}, err
	}
	base := patch.base
	if base.Revision == 0 {
		return Document{}, errors.New("durable: expected a prepared document patch")
	}
	current, err := tx.currentDocument(base.Record.Owner, base.Key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return Document{}, err
	}
	stored, err := scanDocument(tx.sql.QueryRowContext(tx.ctx, documentRows+" WHERE r.id = ? AND d.revision = ?", base.Record.ID, base.Revision))
	if err != nil && !errors.Is(err, ErrNotFound) {
		return Document{}, err
	}
	conflict := PatchConflict{
		Base: base.Record, Current: current.Record,
		BaseRevision: base.Revision, CurrentRevision: current.Revision,
		BaseVersion: base.StoredVersion, CurrentVersion: current.StoredVersion,
	}
	if !samePatchBaseline(base, stored) {
		conflict.Kind = PatchBaselineMismatch
		return Document{}, &conflict
	}
	baseline, err := patch.def.materialize(stored)
	if err != nil {
		return Document{}, err
	}
	if !base.Deferred && !bytes.Equal(base.Value, baseline.Value) {
		conflict.Kind = PatchBaselineMismatch
		return Document{}, &conflict
	}

	switch {
	case current.Record.ID == 0:
		conflict.Base.RetiredAt = stored.Record.RetiredAt
		conflict.Kind = PatchDocumentRetired
		return Document{}, &conflict
	case current.Record.ID != base.Record.ID:
		conflict.Base.RetiredAt = stored.Record.RetiredAt
		conflict.Kind = PatchDocumentRebuilt
		return Document{}, &conflict
	case current.StoredVersion != base.StoredVersion:
		conflict.Kind = PatchVersionChanged
		return Document{}, &conflict
	}
	if current.Record.Owner != 0 {
		if err := tx.requireDocumentOwner(current.Record.Owner); err != nil {
			if errors.Is(err, ErrDocumentRetired) {
				conflict.Kind = PatchDocumentRetired
				return Document{}, &conflict
			}
			return Document{}, err
		}
	}

	tx.setDocumentPolicy(current, patch.def)
	live := tx.acquireDocument(current)
	if base.Deferred {
		// A live draft can be based on active held content or the exact same
		// content after its first durable write.
		if current.Record.ID != base.Record.ID || live.Revision < base.Revision ||
			live.Revision > base.Revision+1 || !bytes.Equal(base.Value, live.Value) {
			conflict.Kind = PatchBaselineMismatch
			return Document{}, &conflict
		}
		return tx.applyPatchTo(live, patch)
	}
	if live.Deferred {
		if len(patch.edits) != 0 && !bytes.Equal(base.Value, live.Value) {
			conflict.Kind = PatchOverlappingWrite
			conflict.Operation = 1
			conflict.EditPath = documentPointer(patch.edits[0].write.Path)
			return Document{}, &conflict
		}
		return tx.applyPatchTo(live, patch)
	}

	if len(patch.edits) != 0 && current.Revision > base.Revision {
		if err := tx.checkPatchHistory(patch, current.Revision, conflict); err != nil {
			return Document{}, err
		}
	}
	if current.Revision == base.Revision {
		current = baseline
	} else {
		current, err = patch.def.materialize(current)
		if err != nil {
			return Document{}, err
		}
	}
	return tx.applyPatchTo(current, patch)
}

func (tx *Tx) applyPatchTo(current Document, patch DocumentPatch) (Document, error) {
	current.snapshotOnly = patch.def.History == HistorySnapshot
	if len(patch.edits) == 0 && current.StoredVersion == current.Version {
		return current, nil
	}
	next, err := replayDocumentPatch(current.Value, patch.edits)
	if err != nil {
		return Document{}, err
	}
	return tx.writeDocumentPatch(current, next, patch.edits)
}

func samePatchBaseline(base, stored Document) bool {
	return stored.Record.ID == base.Record.ID && stored.Record.CreatedAt == base.Record.CreatedAt &&
		stored.Record.Owner == base.Record.Owner && stored.Key == base.Key &&
		stored.Revision == base.Revision && stored.StoredVersion == base.StoredVersion && stored.Commit == base.Commit
}

func replayDocumentPatch(value []byte, edits []documentEdit) ([]byte, error) {
	if len(edits) == 0 {
		return value, nil
	}
	root, err := chord.Decode(value)
	if err != nil {
		return nil, err
	}
	for i, edit := range edits {
		op, err := chord.Decode(edit.tuple)
		if err == nil {
			root, err = chord.ApplyOp(root, op, true)
		}
		if err != nil {
			return nil, fmt.Errorf("durable: replay document operation %d: %w", i+1, err)
		}
	}
	return json.Marshal(root)
}
