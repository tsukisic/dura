package durable

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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

// LatestCommit returns the current durable commit sequence.
func (r *Runtime) LatestCommit(ctx context.Context) (CommitSeq, error) {
	if _, err := r.updates(); err != nil {
		return 0, err
	}
	var seq CommitSeq
	err := r.queryPublished(ctx, "SELECT coalesce(max(seq), 0) FROM commits").Scan(&seq)
	return seq, err
}

// CommitSubscription reads stored publications in sequence. It has one
// consumer and needs no goroutine while it is idle.
type CommitSubscription struct {
	runtime *Runtime
	after   CommitSeq
}

// ObserveCommits subscribes after the latest commit visible at attachment.
func (r *Runtime) ObserveCommits(ctx context.Context) (*CommitSubscription, error) {
	seq, err := r.LatestCommit(ctx)
	if err != nil {
		return nil, err
	}
	return r.WatchCommits(seq)
}

// WatchCommits reads all publications after the cursor, including after a
// reopen. Pass zero to read all publications retained by this schema.
func (r *Runtime) WatchCommits(after CommitSeq) (*CommitSubscription, error) {
	if after < 0 {
		return nil, errors.New("durable: a commit cursor must be nonnegative")
	}
	if _, err := r.updates(); err != nil {
		return nil, err
	}
	return &CommitSubscription{runtime: r, after: after}, nil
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

// Next returns a committed publication, or waits for one.
func (s *CommitSubscription) Next(ctx context.Context) (CommitPublication, error) {
	return awaitChange(ctx, s.runtime, func(ctx context.Context) (CommitPublication, bool, error) {
		var publication CommitPublication
		var data []byte
		err := s.runtime.queryPublished(ctx, `SELECT seq, changes FROM commits
			WHERE seq > ? ORDER BY seq LIMIT 1`, s.after).Scan(&publication.Seq, &data)
		if errors.Is(err, sql.ErrNoRows) {
			return CommitPublication{}, false, nil
		}
		if err != nil {
			return CommitPublication{}, false, err
		}
		if err := json.Unmarshal(data, &publication); err != nil {
			return CommitPublication{}, false, err
		}
		s.after = publication.Seq
		return publication, true, nil
	})
}
