package session

import (
	"context"
	"fmt"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/internal/providercap"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/transcript"
)

// NavigateTree switches to targetID. A user or custom message is returned as
// editor text and its parent becomes the base of the new branch.
func (s *Session) NavigateTree(ctx context.Context, targetID string, options TreeOptions) (draft string, err error) {
	op, err := s.begin(ctx, false)
	if err != nil {
		return "", err
	}
	var event agent.Event
	defer func() { s.finish(op, event, err) }()

	s.mu.Lock()
	plan, err := s.history.PlanNavigation(targetID, options)
	s.mu.Unlock()
	if err != nil {
		event.Type = agent.EventBranchChanged
		return "", err
	}
	if plan.Branch.Type == "" {
		return "", nil
	}
	event.Type = agent.EventBranchChanged
	branch := plan.Branch
	if plan.Conversation != "" {
		provider, model := s.acquireProvider()
		defer s.releaseRequest()
		reply, err := s.summarizeBranch(op.ctx, provider, model, plan.Conversation, options.Instructions)
		if err != nil {
			return "", err
		}
		branch, err = plan.SummaryEntry(model, reply)
		if err != nil {
			return "", err
		}
	}
	event.EntryID, err = s.append(op.ctx, branch)
	if err != nil {
		return "", err
	}
	return plan.Draft, nil
}

func (s *Session) summarizeBranch(ctx context.Context, provider agent.Provider, model, conversation, instructions string) (agent.Reply, error) {
	request := transcript.BranchSummaryRequest(model, conversation, instructions)
	var deferred providercap.DeferredRequest
	reply, err := s.controls.StreamWithRetry(ctx, func(ctx context.Context, emit func(agent.Block) error) (agent.Reply, error) {
		return deferred.Stream(ctx, provider, request, emit, s.emit)
	}, func(agent.Block) error { return ctx.Err() }, sdk.RetryEvents{Emit: s.emit, SummaryReason: "branchSummary"})
	if ctx.Err() != nil {
		deferred.Cancel(ctx)
		return reply, ctx.Err()
	}
	if err != nil {
		deferred.Cancel(ctx)
		return reply, fmt.Errorf("summarize branch: %w", err)
	}
	return reply, nil
}
