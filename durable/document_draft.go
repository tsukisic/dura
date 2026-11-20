package durable

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/tsukisic/gopi/internal/chord"
)

// DocumentPath uses JSON field names (string) and array indices (int).
// An empty path addresses the root. Use Replace for a root assignment.
type DocumentPath []any

// DocumentDraft is a detached, single-editor view of a document revision.
// Edits use JSON field names and capture their payloads by value. Use one
// draft handle per editor.
type DocumentDraft struct {
	def    DocumentDefinition
	base   Document
	value  any
	edits  []documentEdit
	sealed bool
}

// DocumentPatch is an immutable batch prepared from a draft. A patch can be
// retried after rollback. Applying it after an overlapping commit reports a
// conflict, including when that commit came from the same patch.
type DocumentPatch struct {
	def   DocumentDefinition
	base  Document
	edits []documentEdit
}

type documentEdit struct {
	tuple json.RawMessage
	write patchWrite
}

// NewDocumentDraft starts editing a snapshot returned by the SDK. The
// transaction that applies its patch checks the snapshot's record, revision,
// commit, stored version, and bytes against the database's history.
func NewDocumentDraft(def DocumentDefinition, base Document) (*DocumentDraft, error) {
	if err := def.validate(); err != nil {
		return nil, err
	}
	if base.Key != def.Key || base.Record.Key != def.Key || base.Record.ID <= 0 ||
		base.Record.Owner < 0 || base.Revision <= 0 || base.Version != def.Version ||
		base.StoredVersion <= 0 || base.StoredVersion > base.Version {
		return nil, errors.New("durable: draft requires a document snapshot for its definition")
	}
	value, err := chord.Decode(base.Value)
	if err != nil {
		return nil, fmt.Errorf("durable: invalid draft baseline: %w", err)
	}
	base.Value = bytes.Clone(base.Value)
	return &DocumentDraft{def: def, base: base, value: value}, nil
}

// Decode decodes the current draft into a caller-owned Go value.
func (d *DocumentDraft) Decode(dst any) error {
	if err := d.checkOpen(); err != nil {
		return err
	}
	value, err := json.Marshal(d.value)
	if err != nil {
		return err
	}
	return json.Unmarshal(value, dst)
}

// Replace writes the entire document.
func (d *DocumentDraft) Replace(value any) error {
	return d.record([]any{"r", value})
}

// Set writes the value at path. Use Replace for a root write.
func (d *DocumentDraft) Set(path DocumentPath, value any) error {
	return d.record([]any{"s", path, value})
}

// Delete removes an object field or an array element.
func (d *DocumentDraft) Delete(path DocumentPath) error {
	return d.record([]any{"d", path})
}

// AppendText appends text to a string member.
func (d *DocumentDraft) AppendText(path DocumentPath, suffix string) error {
	return d.record([]any{"a", path, suffix})
}

// TrimText removes UTF-16 code units from the start of a string member.
// A cut must fall on a Unicode character boundary.
func (d *DocumentDraft) TrimText(path DocumentPath, units int) error {
	return d.record([]any{"t", path, units})
}

// Splice replaces up to remove elements starting at index. An index past
// the end appends items. An empty path can address a root array. Changes
// in length conflict with edits at or after the first shifted position.
func (d *DocumentDraft) Splice(path DocumentPath, index, remove int, items ...any) error {
	if items == nil {
		items = []any{}
	}
	if path == nil {
		path = DocumentPath{}
	}
	return d.record([]any{"p", path, index, remove, items})
}

// Permute reorders an array so result[i] is the old element at order[i].
func (d *DocumentDraft) Permute(path DocumentPath, order ...int) error {
	if order == nil {
		order = []int{}
	}
	if path == nil {
		path = DocumentPath{}
	}
	return d.record([]any{"m", path, order})
}

// Prepare seals the draft and returns a detached patch.
func (d *DocumentDraft) Prepare() (DocumentPatch, error) {
	if err := d.checkOpen(); err != nil {
		return DocumentPatch{}, err
	}
	patch := DocumentPatch{def: d.def, base: d.base, edits: slices.Clone(d.edits)}
	d.Abort()
	return patch, nil
}

// Abort seals the draft and discards its edits.
func (d *DocumentDraft) Abort() { *d = DocumentDraft{sealed: true} }

func (d *DocumentDraft) checkOpen() error {
	if d.sealed || d.base.Revision == 0 {
		return errors.New("durable: document draft is closed")
	}
	return nil
}

func (d *DocumentDraft) record(tuple []any) error {
	if err := d.checkOpen(); err != nil {
		return err
	}
	if tuple[0] != "r" {
		for _, segment := range tuple[1].(DocumentPath) {
			switch segment.(type) {
			case string, int:
			default:
				return fmt.Errorf("durable: document path segment must be a string or int, got %T", segment)
			}
		}
	}
	raw, err := json.Marshal(tuple)
	if err != nil {
		return err
	}
	decoded, err := chord.Decode(raw)
	if err != nil {
		return err
	}
	op := decoded.([]any)
	write, empty := editWrite(d.value, op)
	value, err := chord.ApplyOp(d.value, op, true)
	if err != nil {
		return err
	}
	d.value = value
	if empty {
		return nil
	}
	if op[0] == "p" {
		// editWrite clamps the splice to the bounds the editor observed.
		raw, err = json.Marshal(op)
		if err != nil {
			return err
		}
	}
	d.edits = append(d.edits, documentEdit{tuple: raw, write: write})
	return nil
}
