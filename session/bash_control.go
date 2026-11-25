package session

import (
	"context"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/transcript"
)

func (s *Session) RecordBash(ctx context.Context, record BashRecord) (err error) {
	op, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	event := agent.Event{}
	defer func() { s.finish(op, event, err) }()
	entry := transcript.BashEntry(record)
	id, err := s.append(op.ctx, entry)
	if err == nil {
		event = agent.Event{Type: agent.EventMessageEnd, EntryID: id, Message: entry.Message}
	}
	return err
}

func (s *Session) CompactWithInstructions(ctx context.Context, keepLast int, instructions string) error {
	return s.Compact(transcript.WithCompactionInstructions(ctx, instructions), keepLast)
}
