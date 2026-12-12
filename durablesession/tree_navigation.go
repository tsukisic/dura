package durablesession

import (
	"context"
	"fmt"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

// NavigateTree selects a branch and optionally summarizes the path being left.
func (s *Session) NavigateTree(ctx context.Context, id string, options transcript.TreeOptions) (draft string, err error) {
	op, _, err := s.begin(ctx, true)
	if err != nil {
		return "", err
	}
	end := agent.Event{Type: agent.EventBranchChanged}
	defer func() { err = s.endOperation(op, end, err) }()

	provider, model := s.acquireProvider()
	defer s.releaseProvider()
	tree, err := s.historyTree(op.ctx)
	if err != nil {
		return "", err
	}
	plan, err := tree.PlanNavigation(id, options)
	if err != nil || plan.Branch.Type == "" {
		return "", err
	}

	entry := plan.Branch
	if plan.Conversation != "" {
		request := transcript.BranchSummaryRequest(model, plan.Conversation, options.Instructions)
		reply, err := s.summarizeBranch(op.ctx, provider, request)
		if err != nil {
			return "", err
		}
		entry, err = plan.SummaryEntry(model, reply)
		if err != nil {
			return "", err
		}
	}
	end.EntryID, err = s.appendHistoryEntry(op.ctx, tree, entry)
	if err != nil {
		return "", err
	}
	return plan.Draft, nil
}

func (s *Session) summarizeBranch(ctx context.Context, provider agent.Provider, request agent.Request) (agent.Reply, error) {
	reply, err := s.controls.StreamWithRetry(ctx, func(ctx context.Context, emit func(agent.Block) error) (agent.Reply, error) {
		modelCtx := s.observeStep(s.identityContext(ctx), 0, trace.Event{})
		started := time.Now()
		reply, err := provider.Stream(modelCtx, request, emit)
		trace.Observe(modelCtx, "branch_summary", observationStatus(err), started)
		return reply, err
	}, func(agent.Block) error { return ctx.Err() }, sdk.RetryEvents{Emit: s.emit, SummaryReason: "branchSummary"})
	if ctx.Err() != nil {
		return reply, ctx.Err()
	}
	if err != nil {
		return reply, fmt.Errorf("summarize branch: %w", err)
	}
	return reply, nil
}
