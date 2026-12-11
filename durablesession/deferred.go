package durablesession

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/providercap"
	"github.com/tsukisic/dura/sdk"
)

const deferredRetryCanceled = "Retry cancelled"

type deferredModel struct {
	Request    requestState `json:"request"`
	Token      string       `json:"token"`
	PollAt     time.Time    `json:"pollAt"`
	RetryAt    *time.Time   `json:"retryAt,omitempty"`
	RetryCount int          `json:"retryCount,omitempty"`
	RetryError string       `json:"retryError,omitempty"`
}

func (s *Session) acceptDeferred(ctx context.Context, task *durable.TaskContext, request requestState, provider agent.Provider, handle *agent.DeferredResponse) error {
	p := providercap.Deferred[agent.DeferredProvider](provider, request.Model)
	if p == nil || handle == nil || handle.Token == "" {
		return s.failModel(ctx, task, errors.New("a durable deferred response requires a token and an agent.DeferredProvider"))
	}
	pending := deferredModel{
		Request: request, Token: handle.Token, PollAt: s.rt.Now().Add(handle.PollDelay()),
	}
	s.openDeferredTurn()
	err := s.parkDeferred(ctx, task, pending)
	if err != nil {
		s.mu.Lock()
		aborted := s.active != nil && s.active.aborted
		s.mu.Unlock()
		if aborted {
			s.cancelDeferred(context.WithoutCancel(ctx), p, pending)
		}
	}
	return err
}

func (s *Session) parkDeferred(ctx context.Context, task *durable.TaskContext, pending deferredModel) error {
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		return tx.Sleep(phaseDeferred, pending, pending.PollAt)
	})
	if err == nil {
		s.emit(agent.Event{Type: agent.EventDeferredPoll, PollAt: pending.PollAt.UnixMilli()})
	}
	return err
}

func (s *Session) deferredProvider(request requestState) (agent.DeferredProvider, error) {
	provider := s.pinRecoveredTools(request).provider
	if !request.providerAvailable(provider) {
		return nil, errors.New("the deferred model request's provider configuration is unavailable")
	}
	p := providercap.Deferred[agent.DeferredProvider](provider, request.Model)
	if p == nil {
		return nil, errors.New("the deferred model request requires an agent.DeferredProvider")
	}
	return p, nil
}

func (s *Session) pollDeferred(ctx context.Context, task *durable.TaskContext) error {
	pending, err := decodeDeferredCheckpoint(task.Task())
	if err != nil {
		return err
	}
	provider, err := s.deferredProvider(pending.Request)
	if err != nil {
		return s.failModel(ctx, task, err)
	}
	// A resumed operation opens a new event stream. Within an operation the
	// assistant message stays open while the provider has a pending response.
	if s.openDeferredTurn() {
		s.emit(agent.Event{Type: agent.EventTurnStart})
		s.emit(agent.Event{Type: agent.EventMessageStart, Message: &agent.Message{Role: "assistant"}})
	}
	reply, pollErr := provider.PollDeferred(ctx, pending.Request.Model, pending.Token, func(block agent.Block) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &block})
		return ctx.Err()
	})
	if err := ctx.Err(); err != nil {
		return err
	}
	if pollErr == nil && reply.StopReason == "deferred" {
		if reply.Deferred == nil {
			pollErr = errors.New("provider returned a deferred response without a handle")
		} else {
			if reply.Deferred.Token != "" {
				pending.Token = reply.Deferred.Token
			}
			pending.PollAt = s.rt.Now().Add(reply.Deferred.PollDelay())
			pending.RetryAt, pending.RetryError = nil, ""
			return s.parkDeferred(ctx, task, pending)
		}
	}
	if delay, retry := s.controls.ModelRetryDelay(pending.RetryCount+1, pollErr); retry {
		pending.RetryCount++
		retryAt := s.rt.Now().Add(delay)
		pending.RetryAt, pending.RetryError = &retryAt, pollErr.Error()
		err := task.Commit(ctx, func(tx *durable.Tx) error {
			return tx.Sleep(phaseDeferred, pending, retryAt)
		})
		if err == nil {
			s.endModelAttempt(pollErr, true)
			s.closeDeferredTurn()
		}
		return err
	}
	var finalError string
	if pollErr != nil {
		finalError = pollErr.Error()
	} else if agent.ContextOverflowReason(reply.StopReason) {
		finalError = fmt.Errorf("%w: %s", agent.ErrContextOverflow, reply.StopReason).Error()
	} else {
		switch reply.StopReason {
		case "aborted", "cancelled", "canceled":
			finalError = deferredRetryCanceled
		case "error", "pending":
			finalError = fmt.Sprintf("model stopped with reason %q", reply.StopReason)
		}
	}
	if finalError != "" {
		s.cancelDeferred(ctx, provider, pending)
	}
	if pending.RetryCount != 0 {
		s.emit(agent.Event{Type: agent.EventAutoRetryEnd, Attempt: pending.RetryCount, Error: finalError})
	}
	return s.completeModel(ctx, task, pending.Request, reply, pollErr)
}

func (s *Session) openDeferredTurn() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil {
		return false
	}
	open := s.active.deferredTurnOpen
	s.active.deferredTurnOpen = true
	return !open
}

func (s *Session) closeDeferredTurn() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == nil {
		return
	}
	s.active.deferredTurnOpen = false
}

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
				if err := s.rt.Cancel(ctx, id, deferredRetryCanceled); err != nil {
					return err
				}
				s.emit(agent.Event{Type: agent.EventAutoRetryEnd, Attempt: request.Attempt, Error: deferredRetryCanceled})
			}
			continue
		}
		if gen.Phase == phaseDeferred && gen.Status == durable.Sleeping {
			task, err := s.rt.GetTask(ctx, id)
			if err != nil {
				return err
			}
			if task.Phase != phaseDeferred || task.Status != durable.Sleeping {
				continue
			}
			pending, err := decodeDeferredCheckpoint(task)
			if err != nil {
				return err
			}
			if pending.RetryAt != nil {
				delay := pending.RetryAt.Sub(s.rt.Now())
				err = s.controls.WaitModelRetry(ctx, delay, func() {
					s.endModelAttempt(errors.New(pending.RetryError), true)
					s.emit(agent.Event{Type: agent.EventAutoRetryStart, Attempt: pending.RetryCount,
						MaxAttempts: sdk.MaxModelRetries, DelayMS: max(0, delay.Milliseconds()), Error: pending.RetryError})
				})
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if err != nil {
					if err := s.rt.Cancel(ctx, id, deferredRetryCanceled); err != nil {
						return err
					}
					continue
				}
				if s.setModelAttemptEnded(false) {
					s.emit(agent.Event{Type: agent.EventAgentAttemptStart})
				}
				continue
			}
			timer := time.NewTimer(pending.PollAt.Sub(s.rt.Now()))
			select {
			case <-ctx.Done():
			case <-timer.C:
			}
			timer.Stop()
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
	if snapshot.Phase == phaseDeferred {
		pending, err := decodeDeferredCheckpoint(snapshot)
		if err != nil {
			return err
		}
		provider, err := s.deferredProvider(pending.Request)
		if err != nil {
			return err
		}
		s.cancelDeferred(ctx, provider, pending)
		if pending.RetryCount != 0 && ctx.Err() == nil {
			s.emit(agent.Event{Type: agent.EventAutoRetryEnd, Attempt: pending.RetryCount, Error: deferredRetryCanceled})
		}
	}
	status := "canceled"
	errMsg := snapshot.CancelReason
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		if snapshot.CancelReason == deferredRetryCanceled {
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
		if snapshot.CancelReason == deferredRetryCanceled {
			return tx.Fail(deferredRetryCanceled, nil)
		}
		return tx.Abort(nil)
	})
	if err == nil {
		s.notifyTurnEnd(snapshot.ID, status, errMsg)
	}
	return err
}

func (s *Session) cancelDeferred(ctx context.Context, provider agent.DeferredProvider, pending deferredModel) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_ = provider.CancelDeferred(ctx, pending.Request.Model, pending.Token)
}
