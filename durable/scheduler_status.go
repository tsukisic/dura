package durable

import (
	"cmp"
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

func (tx *Tx) foregroundStop(id TaskID, candidates []storedTask, background, active map[TaskID]bool, now time.Time) (ForegroundStop, error) {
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
		if active[row.ID] {
			return true, nil
		}
		_, blocked := tx.runtime.resolveDefinition(row.Kind, row.Version)
		ready, _, err := tx.reservationReady(row, now, blocked)
		if ready || err != nil {
			return ready, err
		}
		if row.Status == Completing || row.CancelRequested {
			for _, child := range candidates {
				if child.Owner == row.ID {
					if ready, err := canAdvance(child); ready || err != nil {
						return ready, err
					}
				}
			}
			return false, nil
		}
		if blocked != "" {
			return false, nil
		}
		switch row.Status {
		case Waiting:
			targets, err := tx.failFastTargets(row)
			if err != nil || len(targets) > 0 {
				return len(targets) > 0, err
			}
			for _, depID := range row.park.waitTargets() {
				if dep, ok := find(depID); ok {
					if ready, err := canAdvance(dep); ready || err != nil {
						return ready, err
					}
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
					if ready, err := canAdvance(dep); ready || err != nil {
						return ready, err
					}
				}
			}
		}
		return false, nil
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
	stop, err := tx.foregroundStop(id, candidates, backgroundTasks(candidates), nil, tx.runtime.Now())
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
