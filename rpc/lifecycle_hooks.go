package rpc

import (
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/session"
)

type queuedInput struct {
	request  request
	message  agent.Message
	followUp bool
}

// Keep reading the wire while a before_agent_start hook waits for UI input.
// Deferred prompts keep their arrival order when the engine opens the queue.
func (s *server) deferQueueDuringStart(input queuedInput) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	op := s.active
	if op == nil || !op.prompt || (op.acked && op.deferredQueue == nil) {
		return false
	}
	if op.deferredQueue == nil {
		s.workers.Go(func() { s.drainStartupQueue(op) })
	}
	op.deferredQueue = append(op.deferredQueue, input)
	return true
}

func (s *server) drainStartupQueue(op *operation) {
	select {
	case <-s.ctx.Done():
		return
	case <-op.ready:
	}
	for {
		s.mu.Lock()
		if len(op.deferredQueue) == 0 {
			op.deferredQueue = nil
			s.mu.Unlock()
			return
		}
		input := op.deferredQueue[0]
		op.deferredQueue[0] = queuedInput{}
		op.deferredQueue = op.deferredQueue[1:]
		if s.active != op || !op.acked || op.aborted {
			s.writeReply(input.request, nil, session.ErrIdle)
			s.mu.Unlock()
			continue
		}
		s.mu.Unlock()
		s.enqueue(input)
	}
}
