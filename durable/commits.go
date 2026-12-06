package durable

import (
	"context"
	"encoding/json"
	"sort"
	"time"
)

// CommitSeq orders stored commits in one database. Zero is the database
// baseline, including any document history imported from earlier schemas.
type CommitSeq int64

// CommitPublication identifies the tasks and documents changed by one stored
// transaction. Signal and tool transactions can have empty change lists.
type CommitPublication struct {
	Seq       CommitSeq        `json:"seq"`
	Tasks     []TaskID         `json:"tasks,omitempty"`
	Documents []DocumentChange `json:"documents,omitempty"`
}

func (tx *Tx) commitSequence() (CommitSeq, error) {
	if tx.seq == 0 {
		if err := tx.mutateReturning(&tx.seq, "INSERT INTO commits DEFAULT VALUES RETURNING seq"); err != nil {
			return 0, err
		}
		tx.dirty = true
	}
	return tx.seq, nil
}

func (tx *Tx) noteTask(id TaskID) {
	if tx.taskChanges == nil {
		tx.taskChanges = make(map[TaskID]struct{})
	}
	tx.taskChanges[id] = struct{}{}
}

func (tx *Tx) noteDocument(change DocumentChange) {
	if tx.docChanges == nil {
		tx.docChanges = make(map[DocumentID]DocumentChange)
	}
	tx.docChanges[change.Record.ID] = change
}

func (tx *Tx) recordPublication() error {
	seq, err := tx.commitSequence()
	if err != nil {
		return err
	}
	publication := CommitPublication{Seq: seq}
	for id := range tx.taskChanges {
		publication.Tasks = append(publication.Tasks, id)
	}
	sort.Slice(publication.Tasks, func(i, j int) bool { return publication.Tasks[i] < publication.Tasks[j] })
	for _, change := range tx.docChanges {
		publication.Documents = append(publication.Documents, change)
	}
	sort.Slice(publication.Documents, func(i, j int) bool {
		return publication.Documents[i].Record.ID < publication.Documents[j].Record.ID
	})
	data, err := json.Marshal(publication)
	if err != nil {
		return err
	}
	_, err = tx.mutate("UPDATE commits SET changes = ? WHERE seq = ?", data, seq)
	return err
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
