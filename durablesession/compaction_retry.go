package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
)

func (a *compactionAttempt) Stream(ctx context.Context, req agent.Request, emit func(agent.Block) error) (reply agent.Reply, err error) {
	started := time.Now()
	defer func() { trace.Observe(ctx, "compaction", observationStatus(err), started) }()
	reply, err = a.Provider.Stream(ctx, req, emit)
	addUsage(&a.usage, reply.Usage)
	if err == nil {
		for _, block := range reply.Content {
			if block.Type == "tool_call" {
				return reply, errors.New("summary response contains a tool call")
			}
		}
	}
	return reply, err
}

func (s *Session) scheduleSummaryRetry(
	ctx context.Context, task *durable.TaskContext, input compactionInput, attempt *compactionAttempt, reason error, delay time.Duration,
) error {
	point := *attempt.request
	point.Until = s.rt.Now().Add(delay)
	point.Failure = reason.Error()
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		if err := s.recordCompactionUsage(tx, input.Model, attempt.usage); err != nil {
			return err
		}
		return tx.Sleep(phaseSummaryRetry, point, point.Until)
	})
	if err == nil {
		s.emitCompactionEvent(agent.Event{
			Type: agent.EventSummaryRetryScheduled, Background: task.Task().Background, Reason: input.Reason, Error: reason.Error(),
			Attempt: point.Attempt, MaxAttempts: sdk.MaxModelRetries, DelayMS: delay.Milliseconds(),
		})
	}
	return err
}

func (s *Session) resumeSummaryRetry(ctx context.Context, task *durable.TaskContext) error {
	point, err := decodeSummaryCheckpoint(task.Task(), "summary retry")
	if err != nil {
		return err
	}
	if !s.controls.AutoRetry() {
		var input compactionInput
		if err := json.Unmarshal(task.Task().Input, &input); err != nil {
			return fmt.Errorf("decode compaction input: %w", err)
		}
		if err := s.settleCompaction(ctx, task, input, nil, errors.New(point.Failure), agent.Usage{}); err != nil {
			return err
		}
		if task.Task().Background {
			s.emitCompactionEvent(agent.Event{Type: agent.EventSummaryRetryFinished, Reason: input.Reason, Error: point.Failure, Attempt: point.Attempt, Background: true})
			s.emitCompactionEvent(agent.Event{Type: agent.EventCompactionEnd, Reason: input.Reason, Error: point.Failure, Background: true})
		}
		return nil
	}
	return task.Commit(ctx, func(tx *durable.Tx) error {
		if s.rt.Now().Before(point.Until) {
			return tx.Sleep(phaseSummaryRetry, point, point.Until)
		}
		point.Attempt++
		point.Until = time.Time{}
		point.Failure = ""
		return tx.Checkpoint(phaseSummarize, point)
	})
}

func (s *Session) interruptSummaryRetries(reason error) {
	ctx := s.lifeCtx
	graph, err := s.rt.TaskGraph(ctx)
	if err == nil {
		err = s.rt.Transaction(ctx, func(tx *durable.Tx) error {
			for id, node := range graph.Tasks {
				if node.Kind != compactionKind || node.Phase != phaseSummaryRetry || node.Status != durable.Sleeping {
					continue
				}
				task, err := tx.GetTask(id)
				if err != nil {
					return err
				}
				if task.ConversationID == s.conversationID() && task.Phase == phaseSummaryRetry && task.Status == durable.Sleeping {
					if err := tx.Cancel(id, reason.Error()); err != nil {
						return err
					}
				}
			}
			return nil
		})
	}
	if err != nil {
		slog.Warn("durablesession: interrupt summary retries", "conversation_id", s.conversationID(), "error", err)
	}
}
