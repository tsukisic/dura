package session

import (
	"context"
	"errors"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/internal/providercap"
)

// deferredRequest retains the provider's accepted request across transient
// polling failures. Retrying a poll must not submit another generation.
type deferredRequest struct {
	handle *agent.DeferredResponse
}

func (d *deferredRequest) stream(ctx context.Context, next agent.Provider, req agent.Request, emit func(agent.Block) error, event func(agent.Event)) (reply agent.Reply, err error) {
	if d.handle == nil {
		reply, err = next.Stream(ctx, req, emit)
	} else {
		reply, err = d.handle.Poll(ctx, emit)
	}
	for err == nil && reply.StopReason == "deferred" {
		if reply.Deferred == nil {
			return reply, errors.New("provider returned a deferred response without a handle")
		}
		handle := *reply.Deferred
		if handle.Poll == nil && handle.Token == "" && d.handle != nil {
			handle.Token = d.handle.Token
		}
		d.handle = &handle
		if handle.Token != "" && (handle.Poll == nil || handle.Cancel == nil) {
			if p := providercap.Deferred[agent.DeferredProvider](next, req.Model); p != nil {
				if handle.Poll == nil {
					handle.Poll = func(ctx context.Context, emit func(agent.Block) error) (agent.Reply, error) {
						return p.PollDeferred(ctx, req.Model, handle.Token, emit)
					}
				}
				if handle.Cancel == nil {
					handle.Cancel = func(ctx context.Context) error {
						return p.CancelDeferred(ctx, req.Model, handle.Token)
					}
				}
			}
		}
		if d.handle.Poll == nil {
			return reply, errors.New("provider returned a deferred response without a poll callback")
		}
		pollAt := time.Now().Add(d.handle.PollDelay())
		event(agent.Event{Type: agent.EventDeferredPoll, PollAt: pollAt.UnixMilli()})
		timer := time.NewTimer(time.Until(pollAt))
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
		if err := ctx.Err(); err != nil {
			return agent.Reply{}, err
		}
		reply, err = d.handle.Poll(ctx, emit)
	}
	if err == nil && ctx.Err() == nil && !failedReply(reply.StopReason) && reply.StopReason != "pending" {
		d.handle = nil
	}
	return reply, err
}

func (d *deferredRequest) cancel(ctx context.Context) {
	if d.handle != nil && d.handle.Cancel != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = d.handle.Cancel(cleanup)
	}
}
