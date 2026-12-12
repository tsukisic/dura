package durablesession

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
)

const modelRetryCanceled = "Retry cancelled"

func (s *Session) runUntilParkedOrIdle(ctx context.Context, id durable.TaskID) error {
	for {
		if err := s.rt.RunForegroundUntilIdle(ctx, compactionKind); err != nil {
			return err
		}
		watch, err := s.rt.WatchTaskGraph(ctx)
		if err != nil {
			return err
		}
		graph, err := watch.Next(ctx)
		if err != nil {
			return err
		}
		gen, live := graph.Tasks[id]
		if !live {
			return nil
		}
		if gen.Phase == phaseRetry && gen.Status == durable.Sleeping {
			// A persisted model retry is an inline wait, never a parked session.
			task, err := s.rt.GetTask(ctx, id)
			if err != nil {
				return err
			}
			if task.Phase != phaseRetry || task.Status != durable.Sleeping {
				continue
			}
			request, err := decodeRequestCheckpoint(task)
			if err != nil {
				return err
			}
			if request.RetryAt == nil {
				return errors.New("retry checkpoint missing deadline")
			}
			delay := request.RetryAt.Sub(s.rt.Now())
			if delay <= 0 {
				continue
			}
			report := func() {
				s.emit(agent.Event{Type: agent.EventAutoRetryStart, Attempt: request.Attempt,
					MaxAttempts: sdk.MaxModelRetries, DelayMS: delay.Milliseconds(), Error: request.LastError})
			}
			if request.RetryFrom == "crash" {
				report()
				if err := waitModelRetry(ctx, delay); err != nil {
					return err
				}
			} else if err := s.controls.WaitModelRetry(ctx, delay, report); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if err := s.rt.Cancel(ctx, id, modelRetryCanceled); err != nil {
					return err
				}
				s.emit(agent.Event{Type: agent.EventAutoRetryEnd, Attempt: request.Attempt, Error: modelRetryCanceled})
			}
			continue
		}
		ready, waitBg, sleepingTools := classifyLocalBackgroundWait(graph, id)
		if !ready && !waitBg && len(sleepingTools) > 0 {
			var subs []durable.TurnSubmission
			var woke bool
			if subErr := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
				var err error
				woke, err = tx.HasReadySleepingTask(sleepingTools)
				if err != nil || woke {
					return err
				}
				subs, err = tx.LiveSubscribedSubmissions(sleepingTools)
				return err
			}); subErr != nil {
				return subErr
			}
			if woke {
				ready = true
			}
			for _, sub := range subs {
				dep, depLive := graph.Tasks[sub.GenerationID]
				if !depLive {
					ready = true
					break
				}
				if dep.Background {
					waitBg = true
				}
			}
		}
		if ready {
			continue
		}
		if !waitBg {
			return nil
		}
		bg := s.ensureBackgroundScheduler()
		if bg == nil {
			return durable.ErrClosed
		}
		select {
		case <-bg.done:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if bg.err != nil {
				return fmt.Errorf("background scheduler exited: %w", bg.err)
			}
			return errors.New("background scheduler exited unexpectedly")
		default:
		}
		waitCtx, cancelWait := context.WithCancel(ctx)
		stopWatch := make(chan struct{})
		watcherDone := make(chan struct{})
		go func() {
			defer close(watcherDone)
			select {
			case <-bg.done:
				cancelWait()
			case <-stopWatch:
			}
		}()
		_, nextErr := watch.Next(waitCtx)
		close(stopWatch)
		cancelWait()
		<-watcherDone
		if nextErr != nil {
			select {
			case <-bg.done:
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if bg.err != nil {
					return fmt.Errorf("background scheduler exited: %w", bg.err)
				}
				return errors.New("background scheduler exited unexpectedly")
			default:
			}
			return nextErr
		}
	}
}

// waitModelRetry waits out a persisted retry backoff. The retry decision is
// already durable, so a live abort request is the only thing that ends the
// wait early; disabling automatic retry does not cancel a scheduled attempt.
func waitModelRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func classifyLocalBackgroundWait(graph durable.TaskGraph, genID durable.TaskID) (ready bool, waitBg bool, sleepingTools []durable.TaskID) {
	gen, live := graph.Tasks[genID]
	if !live {
		return false, false, nil
	}
	if gen.Status == durable.Pending || gen.Status == durable.Running || gen.CancelRequested {
		return true, false, nil
	}
	if gen.Status != durable.Waiting || gen.Phase != phaseToolTasks {
		return false, false, nil
	}
	for _, node := range graph.Tasks {
		if node.Owner != genID || node.Kind != toolTaskKind {
			continue
		}
		if node.CancelRequested || node.Status == durable.Pending || node.Status == durable.Running {
			return true, false, nil
		}
		if node.Status == durable.Sleeping {
			sleepingTools = append(sleepingTools, node.ID)
			continue
		}
		if node.Status != durable.Waiting {
			continue
		}
		if len(node.On) == 0 {
			return true, false, nil
		}
		terminalCount := 0
		localBgLive := 0
		for _, depID := range node.On {
			dep, depLive := graph.Tasks[depID]
			if !depLive {
				terminalCount++
				continue
			}
			if dep.Background && dep.Blocked == "" {
				localBgLive++
			}
		}
		if node.Policy == durable.WaitAny && terminalCount > 0 {
			return true, false, nil
		}
		if node.Policy != durable.WaitAny && terminalCount == len(node.On) {
			return true, false, nil
		}
		if localBgLive > 0 {
			waitBg = true
		}
	}
	return false, waitBg, sleepingTools
}

func (s *Session) abortGeneration(ctx context.Context, task *durable.TaskContext) error {
	snapshot := task.Task()
	status := "canceled"
	errMsg := snapshot.CancelReason
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		if snapshot.CancelReason == modelRetryCanceled {
			status = "failed"
		}
		if s.isChild() {
			state, err := s.readStateTx(tx)
			if err != nil {
				return err
			}
			if err := s.clearLiveProgressTx(tx); err != nil {
				return err
			}
			if err := s.settleTurnSubmissionTx(tx, snapshot.ID, status, errMsg); err != nil {
				return err
			}
			if state.Active == snapshot.ID {
				if err := s.putStateTx(tx, state.idle()); err != nil {
					return err
				}
			}
		}
		if snapshot.CancelReason == modelRetryCanceled {
			return tx.Fail(modelRetryCanceled, nil)
		}
		return tx.Abort(nil)
	})
	if err == nil {
		s.notifyTurnEnd(snapshot.ID, status, errMsg)
	}
	return err
}
