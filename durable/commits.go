package durable

import (
	"context"
	"time"
)

// CommitSeq orders stored commits in one database. Zero is the database
// baseline, including any document history imported from earlier schemas.
type CommitSeq int64

func (tx *Tx) commitSequence() (CommitSeq, error) {
	if tx.seq == 0 {
		if err := tx.mutateReturning(&tx.seq, "INSERT INTO commits DEFAULT VALUES RETURNING seq"); err != nil {
			return 0, err
		}
		tx.dirty = true
	}
	return tx.seq, nil
}

func (tx *Tx) noteDocument(change DocumentChange) {
	if tx.docChanges == nil {
		tx.docChanges = make(map[DocumentID]DocumentChange)
	}
	tx.docChanges[change.Record.ID] = change
}

// awaitChange polls read on each runtime publication until ready is true,
// an error occurs, or ctx ends.
func awaitChange[T any](ctx context.Context, r *Runtime, read func(context.Context) (T, bool, error)) (T, error) {
	var zero T
	for {
		changed, err := r.updates()
		if err != nil {
			return zero, err
		}
		value, ready, err := read(ctx)
		if err != nil || ready {
			return value, err
		}
		if err := awaitWork(ctx, changed, time.Time{}); err != nil {
			return zero, err
		}
	}
}
