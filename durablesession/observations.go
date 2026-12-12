package durablesession

import (
	"context"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/trace"
)

func (s *Session) observeStep(ctx context.Context, taskID durable.TaskID, ev trace.Event) context.Context {
	rec := s.currentTrace()
	if rec == nil {
		return ctx
	}
	return trace.WithStep(ctx, rec, s.observationStep(agent.IdentityFromContext(s.identityContext(ctx)), taskID, ev))
}

func (s *Session) observationStep(id agent.RequestIdentity, taskID durable.TaskID, ev trace.Event) trace.Event {
	ev.SessionID = s.Root().SessionID()
	ev.TraceID, ev.AgentID, ev.ParentAgentID = id.TraceID, id.AgentID, id.ParentAgentID
	ev.ConversationID, ev.TaskID = s.conversationID(), int64(taskID)
	return ev
}

func (s *Session) observeTool(ctx context.Context, taskID durable.TaskID, input toolTaskInput) context.Context {
	return s.observeStep(ctx, taskID, trace.Event{
		StepID: toolEntryID(input.Request, input.Index), ToolCallID: input.CallID, ToolName: input.Name,
	})
}

func observationStatus(err error) string {
	if err != nil {
		return "error"
	}
	return "ok"
}
