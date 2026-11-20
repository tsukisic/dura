package durablesession

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
)

var liveDocument = durable.DocumentDefinition{
	Key: "gopi.conversation.live", Version: 1,
	History: durable.HistorySnapshot, Fork: durable.ForkInitial,
}

const maxToolProgressBytes = 64 * 1024

// Progress is a detached snapshot of the active conversation's presentation.
// Revision and Commit identify its stored base when Deferred is true.
type Progress struct {
	Assistant *AssistantProgress `json:"assistant,omitempty"`
	Tools     []ToolProgress     `json:"tools,omitempty"`
	Revision  int64              `json:"-"`
	Commit    durable.CommitSeq  `json:"-"`
	Deferred  bool               `json:"-"`
}

type AssistantProgress struct {
	RequestID   string        `json:"requestId"`
	Attempt     int           `json:"attempt"`
	Interrupted bool          `json:"interrupted,omitempty"`
	Message     agent.Message `json:"message"`
}

// ToolProgress retains the tail of running output and the bytes and lines
// trimmed from its start. An interrupted slot retains its last stored output.
type ToolProgress struct {
	RequestID    string             `json:"requestId"`
	CallID       string             `json:"callId"`
	Name         string             `json:"name"`
	Index        int                `json:"index"`
	TaskID       durable.TaskID     `json:"taskId,omitempty"`
	Status       ToolProgressStatus `json:"status"`
	Output       string             `json:"output,omitempty"`
	DroppedBytes int                `json:"droppedBytes,omitempty"`
	DroppedLines int                `json:"droppedLines,omitempty"`
}

type ToolProgressStatus string

const (
	ToolPending     ToolProgressStatus = "pending"
	ToolRunning     ToolProgressStatus = "running"
	ToolInterrupted ToolProgressStatus = "interrupted"
	ToolSleeping    ToolProgressStatus = "sleeping"
	ToolWaiting     ToolProgressStatus = "waiting"
	ToolDone        ToolProgressStatus = "done"
)

func decodeProgress(doc durable.Document) (Progress, error) {
	var progress Progress
	err := json.Unmarshal(doc.Value, &progress)
	progress.Revision, progress.Commit, progress.Deferred = doc.Revision, doc.Commit, doc.Deferred
	return progress, err
}

// Progress reads current assistant and tool progress, including recovered
// progress marked interrupted. Messages and transcript history hold answers.
func (s *Session) Progress(ctx context.Context) (Progress, error) {
	doc, err := s.rt.Snapshot(ctx, liveDocument)
	if err != nil {
		return Progress{}, err
	}
	return decodeProgress(doc)
}

// ProgressSubscription delivers the snapshot at attachment and then progress
// changes. It has one consumer. Rapid live updates may coalesce.
type ProgressSubscription struct {
	first    *durable.Document
	previous durable.Document
	watch    *durable.DocumentSubscription
}

// WatchProgress observes the current session from its latest visible snapshot.
func (s *Session) WatchProgress(ctx context.Context) (*ProgressSubscription, error) {
	doc, err := s.rt.Snapshot(ctx, liveDocument)
	if err != nil {
		return nil, err
	}
	watch, err := s.rt.WatchDocument(liveDocument, doc.Revision)
	if err != nil {
		return nil, err
	}
	return &ProgressSubscription{first: &doc, watch: watch}, nil
}

func (sub *ProgressSubscription) Next(ctx context.Context) (Progress, error) {
	if err := ctx.Err(); err != nil {
		return Progress{}, err
	}
	if sub.first != nil {
		sub.previous = *sub.first
		sub.first = nil
		return decodeProgress(sub.previous)
	}
	for {
		doc, err := sub.watch.Next(ctx)
		if err != nil {
			return Progress{}, err
		}
		previous := sub.previous
		sub.previous = doc
		if previous.Revision == doc.Revision && previous.Deferred == doc.Deferred &&
			bytes.Equal(previous.Value, doc.Value) {
			continue
		}
		return decodeProgress(doc)
	}
}

func editProgress(tx *durable.Tx, edit func(*Progress) bool) error {
	doc, err := tx.Document(liveDocument)
	if errors.Is(err, durable.ErrNotFound) {
		// Older databases and an imported transcript can have no live document.
		if progress := (Progress{}); edit(&progress) {
			return tx.PutDocument(liveDocument, progress)
		}
		return nil
	}
	if err != nil {
		return err
	}
	progress, err := decodeProgress(doc)
	if err != nil {
		return err
	}
	if !edit(&progress) {
		return nil
	}
	return tx.PutDocument(liveDocument, progress)
}

func clearProgress(tx *durable.Tx) error {
	return editProgress(tx, func(p *Progress) bool {
		changed := p.Assistant != nil || len(p.Tools) > 0
		p.Assistant, p.Tools = nil, nil
		return changed
	})
}

func (s *Session) restoreProgress(ctx context.Context) error {
	return s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		_, err := tx.GetOrCreateDocument(liveDocument, func() (any, error) { return Progress{}, nil })
		if err != nil {
			return err
		}
		if s.pending == 0 {
			return clearProgress(tx)
		}
		task, err := tx.GetTask(s.pending)
		if err != nil {
			return err
		}
		if task.Kind != generationKind || task.Status.Terminal() {
			return clearProgress(tx)
		}
		return editProgress(tx, func(p *Progress) bool {
			changed := false
			if p.Assistant != nil && !p.Assistant.Interrupted {
				p.Assistant.Interrupted = true
				changed = true
			}
			for i := range p.Tools {
				if p.Tools[i].Status == ToolRunning {
					p.Tools[i].Status = ToolInterrupted
					changed = true
				}
			}
			return changed
		})
	})
}

func (s *Session) startAssistantProgress(ctx context.Context, task *durable.TaskContext, requestID string) error {
	return task.Commit(ctx, func(tx *durable.Tx) error {
		return editProgress(tx, func(p *Progress) bool {
			attempt := 1
			if p.Assistant != nil && p.Assistant.RequestID == requestID {
				attempt = p.Assistant.Attempt + 1
			}
			p.Assistant = &AssistantProgress{
				RequestID: requestID, Attempt: attempt, Message: agent.Message{Role: "assistant"},
			}
			return true
		})
	})
}

func (s *Session) appendAssistantProgress(ctx context.Context, task *durable.TaskContext, requestID string, block agent.Block) error {
	if len(block.Arguments) > 0 && !json.Valid(block.Arguments) {
		block.Arguments = nil
	}
	return task.CommitWithOptions(ctx, durable.CommitOptions{Persistence: durable.PersistDeferred}, func(tx *durable.Tx) error {
		return editProgress(tx, func(p *Progress) bool {
			if p.Assistant == nil || p.Assistant.RequestID != requestID {
				return false
			}
			content := &p.Assistant.Message.Content
			if last := len(*content) - 1; last >= 0 && (block.Type == "text" || block.Type == "thinking") {
				previous := &(*content)[last]
				if previous.Type == block.Type && previous.Signature == block.Signature {
					previous.Text += block.Text
					return true
				}
			}
			*content = append(*content, block)
			return true
		})
	})
}

func clearAssistantProgress(tx *durable.Tx) error {
	return editProgress(tx, func(p *Progress) bool {
		if p.Assistant == nil {
			return false
		}
		p.Assistant = nil
		return true
	})
}

func startToolRoundProgress(tx *durable.Tx, turn turnState) error {
	return editProgress(tx, func(p *Progress) bool {
		if p.Assistant == nil && len(p.Tools) == 0 && len(turn.Calls) == 0 {
			return false
		}
		p.Assistant = nil
		p.Tools = make([]ToolProgress, len(turn.Calls))
		for i, call := range turn.Calls {
			p.Tools[i] = ToolProgress{
				RequestID: turn.Request.ID, CallID: call.Block.ID, Name: call.Block.Name,
				Index: i, Status: ToolPending,
			}
		}
		return true
	})
}

func editToolProgress(tx *durable.Tx, requestID string, index int, edit func(*ToolProgress) bool) error {
	return editProgress(tx, func(p *Progress) bool {
		if index < 0 || index >= len(p.Tools) || p.Tools[index].RequestID != requestID {
			return false
		}
		return edit(&p.Tools[index])
	})
}

func (s *Session) startToolProgress(ctx context.Context, taskID durable.TaskID, requestID string, index int) error {
	return s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		return editToolProgress(tx, requestID, index, func(tool *ToolProgress) bool {
			tool.TaskID = taskID
			tool.Status = ToolRunning
			tool.Output, tool.DroppedBytes, tool.DroppedLines = "", 0, 0
			return true
		})
	})
}

func (s *Session) appendToolProgress(ctx context.Context, requestID string, index int, update string) error {
	if update == "" {
		return nil
	}
	update = strings.ToValidUTF8(update, "\uFFFD")
	return s.rt.TransactionWithOptions(ctx, durable.CommitOptions{Persistence: durable.PersistDeferred}, func(tx *durable.Tx) error {
		return editToolProgress(tx, requestID, index, func(tool *ToolProgress) bool {
			if tool.Status != ToolRunning {
				return false
			}
			tool.Output += update
			if cut := len(tool.Output) - maxToolProgressBytes; cut > 0 {
				for !utf8.RuneStart(tool.Output[cut]) {
					cut++
				}
				tool.DroppedBytes += cut
				tool.DroppedLines += strings.Count(tool.Output[:cut], "\n")
				tool.Output = strings.Clone(tool.Output[cut:])
			}
			return true
		})
	})
}

func setToolProgressStatus(tx *durable.Tx, requestID string, index int, status ToolProgressStatus) error {
	return editToolProgress(tx, requestID, index, func(tool *ToolProgress) bool {
		if tool.Status == status {
			return false
		}
		tool.Status = status
		tool.Output, tool.DroppedBytes, tool.DroppedLines = "", 0, 0
		return true
	})
}

func clearToolRoundProgress(tx *durable.Tx, requestID string) error {
	return editProgress(tx, func(p *Progress) bool {
		first := slices.IndexFunc(p.Tools, func(tool ToolProgress) bool { return tool.RequestID == requestID })
		if first < 0 {
			return false
		}
		p.Tools = nil
		return true
	})
}

func (s *Session) reportToolProgress(ctx context.Context, requestID string, index int, block agent.Block, update string) {
	// The legacy tool callback has no error return. A failed runtime write
	// also surfaces through the tool's subsequent receipt transaction.
	_ = s.appendToolProgress(ctx, requestID, index, update)
	s.emit(agent.Event{
		Type: agent.EventToolExecutionDelta, ToolCallID: block.ID, ToolName: block.Name, Output: update,
	})
}
