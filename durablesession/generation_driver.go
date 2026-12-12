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
		stop, err := s.rt.RunForegroundUntilBlocked(ctx, id, compactionKind)
		if err != nil {
			return err
		}
		task := stop.Task
		if stop.Reason == durable.ForegroundTimed && task.Phase == phaseRetry {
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
		if stop.Reason != durable.ForegroundInternal {
			return nil
		}
		bg := s.ensureBackgroundScheduler()
		if bg == nil {
			return durable.ErrClosed
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-bg.done:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if bg.err != nil {
				return fmt.Errorf("background scheduler exited: %w", bg.err)
			}
			return errors.New("background scheduler exited unexpectedly")
		case <-stop.Changed:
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

func abortGeneration(ctx context.Context, task *durable.TaskContext) error {
	return task.Commit(ctx, func(tx *durable.Tx) error {
		if task.Task().CancelReason == modelRetryCanceled {
			return tx.Fail(modelRetryCanceled, nil)
		}
		return tx.Abort(nil)
	})
}
