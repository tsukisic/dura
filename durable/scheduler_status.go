package durable

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"
)

// HasRunnableForeground reports whether foreground work can advance in this
// transaction. Reading readiness leaves signals and task state untouched.
func (tx *Tx) HasRunnableForeground() (bool, error) {
	return tx.hasRunnableWork("", 0)
}

// HasRunnableConversation reports readiness for a conversation's current generation.
// Independent background tasks do not make that generation runnable.
func (tx *Tx) HasRunnableConversation(convID string, generationID TaskID) (bool, error) {
	return tx.hasRunnableWork(convID, generationID)
}

func (tx *Tx) hasRunnableWork(convID string, generationID TaskID) (bool, error) {
	candidates, err := tx.liveTasks()
	if err != nil {
		return false, err
	}
	background := backgroundTasks(candidates)
	now := tx.runtime.Now()
	for _, row := range candidates {
		if convID == "" && background[row.ID] || convID != "" && (row.ConversationID != convID || row.Background && row.ID != generationID) {
			continue
		}
		if row.Status == Running {
			return true, nil
		}
		targets, err := tx.failFastTargets(row)
		if err != nil || len(targets) > 0 {
			return len(targets) > 0, err
		}
		_, blocked := tx.runtime.resolveDefinition(row.Kind, row.Version)
		ready, _, err := tx.reservationReady(row, now, blocked)
		if err != nil || ready {
			return ready, err
		}
	}
	return false, nil
}

// ForegroundStop is the target's state when the foreground scheduler stops.
// Changed is captured before the reservation transaction for internal waits.
type ForegroundStop struct {
	Task    Task
	Reason  ForegroundStopReason
	Changed <-chan struct{}
}

type ForegroundStopReason uint8

const (
	ForegroundTerminal ForegroundStopReason = iota
	ForegroundExternal
	ForegroundInternal
	ForegroundTimed
)

func (tx *Tx) foregroundStop(id TaskID, candidates []storedTask, background, active map[TaskID]bool, now time.Time, visit func(TaskID)) (ForegroundStop, error) {
	stop := ForegroundStop{Task: Task{ID: id}}
	find := func(id TaskID) (storedTask, bool) {
		i, ok := slices.BinarySearchFunc(candidates, id, func(row storedTask, id TaskID) int {
			return cmp.Compare(row.ID, id)
		})
		if !ok {
			return storedTask{}, false
		}
		return candidates[i], true
	}
	row, live := find(id)
	if !live {
		var err error
		stop.Task, err = tx.GetTask(id)
		return stop, err
	}
	stop.Task = row.Task
	seen := make(map[TaskID]bool)
	var canAdvance func(storedTask) (bool, error)
	canAdvance = func(row storedTask) (bool, error) {
		if seen[row.ID] {
			return false, nil
		}
		seen[row.ID] = true
		if visit != nil {
			visit(row.ID)
		}
		if active[row.ID] {
			return true, nil
		}
		_, blocked := tx.runtime.resolveDefinition(row.Kind, row.Version)
		ready, _, err := tx.reservationReady(row, now, blocked)
		if ready || err != nil {
			return ready, err
		}
		if row.Status == Completing || row.CancelRequested {
			advances := false
			for _, child := range candidates {
				if child.Owner != row.ID {
					continue
				}
				ready, err := canAdvance(child)
				if err != nil || ready && visit == nil {
					return ready, err
				}
				advances = advances || ready
			}
			return advances, nil
		}
		if blocked != "" {
			return false, nil
		}
		advances := false
		switch row.Status {
		case Waiting:
			targets, err := tx.failFastTargets(row)
			if err != nil || len(targets) > 0 {
				return len(targets) > 0, err
			}
			for _, depID := range row.park.waitTargets() {
				if dep, ok := find(depID); ok {
					ready, err := canAdvance(dep)
					if err != nil || ready && visit == nil {
						return ready, err
					}
					advances = advances || ready
				}
			}
		case Sleeping:
			if row.ID != id && !row.park.Until.IsZero() && background[row.ID] {
				return true, nil
			}
			if len(row.park.Signals) == 0 {
				break
			}
			subs, err := tx.LiveSubscribedSubmissions([]TaskID{row.ID})
			if err != nil {
				return false, err
			}
			for _, sub := range subs {
				dep, ok := find(sub.GenerationID)
				if !ok || !slices.Contains(row.park.Signals, sub.NotifyKey) {
					continue
				}
				state, _, err := tx.signalState(row.ID, sub.NotifyKey)
				if err != nil {
					return false, err
				}
				if state == "" {
					ready, err := canAdvance(dep)
					if err != nil || ready && visit == nil {
						return ready, err
					}
					advances = advances || ready
				}
			}
		}
		return advances, nil
	}
	advances, err := canAdvance(row)
	_, blocked := tx.runtime.resolveDefinition(row.Kind, row.Version)
	switch {
	case advances:
		stop.Reason = ForegroundInternal
	case row.Status == Sleeping && !row.CancelRequested && blocked == "" && !row.park.Until.IsZero():
		stop.Reason = ForegroundTimed
	default:
		stop.Reason = ForegroundExternal
	}
	return stop, err
}

// GenerationStop reports whether the target generation can advance from its
// current waits, independently of other conversations.
func (tx *Tx) GenerationStop(id TaskID) (ForegroundStopReason, error) {
	candidates, err := tx.liveTasks()
	if err != nil {
		return ForegroundTerminal, err
	}
	stop, err := tx.foregroundStop(id, candidates, backgroundTasks(candidates), nil, tx.runtime.Now(), nil)
	return stop.Reason, err
}

// HasBackgroundWork checks for recoverable background work and validates live
// definitions for the kinds the caller requires on recovery.
func (tx *Tx) HasBackgroundWork(requiredKinds ...string) (bool, error) {
	candidates, err := tx.liveTasks()
	if err != nil {
		return false, err
	}
	start := false
	for _, row := range candidates {
		if slices.Contains(requiredKinds, row.Kind) {
			if _, blocked := tx.runtime.resolveDefinition(row.Kind, row.Version); blocked != "" {
				return false, fmt.Errorf("durable: cannot recover %s %d v%d: %s", row.Kind, row.ID, row.Version, blocked)
			}
		}
		start = start || row.Background
	}
	return start, nil
}

// BackgroundProgress returns a change notification while a background task
// can run or has a timer. A nil channel means only external waits remain.
func (r *Runtime) BackgroundProgress(ctx context.Context) (<-chan struct{}, error) {
	changed, err := r.updates()
	if err != nil {
		return nil, err
	}
	progress := false
	err = r.Transaction(ctx, func(tx *Tx) error {
		candidates, err := tx.liveTasks()
		if err != nil {
			return err
		}
		background := backgroundTasks(candidates)
		now := r.Now()
		for _, row := range candidates {
			if !background[row.ID] {
				continue
			}
			_, blocked := r.resolveDefinition(row.Kind, row.Version)
			ready, _, err := tx.reservationReady(row, now, blocked)
			if err != nil {
				return err
			}
			failFast, err := tx.failFastTargets(row)
			if err != nil {
				return err
			}
			if ready || len(failFast) > 0 || blocked == "" && (row.Status == Running ||
				row.Status == Sleeping && !row.CancelRequested && !row.park.Until.IsZero()) {
				progress = true
				return nil
			}
		}
		return nil
	})
	if err != nil || !progress {
		return nil, err
	}
	return changed, nil
}
