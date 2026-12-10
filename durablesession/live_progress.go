package durablesession

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

var liveDocument = durable.DocumentDefinition{
	Key: "dura.conversation.live", Version: 1,
	History: durable.HistorySnapshot,
}

const (
	maxToolProgressBytes         = 64 * 1024
	defaultProgressFlushInterval = time.Second
)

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

type liveProgressState struct {
	mu            sync.Mutex
	epoch         uint64
	writeSeq      uint64
	active        bool
	dirty         bool
	closed        bool
	buf           Progress
	flushInterval time.Duration
	timer         *time.Timer
	flushing      bool
	flushDone     chan struct{}
	lastFlushErr  error
	ctx           context.Context
	cancel        context.CancelFunc
}

func (l *liveProgressState) init(interval time.Duration) {
	if interval <= 0 {
		interval = defaultProgressFlushInterval
	}
	ctx, cancel := context.WithCancel(context.Background())
	l.flushInterval = interval
	l.ctx = ctx
	l.cancel = cancel
}

func cloneProgress(p Progress) Progress {
	out := Progress{
		Revision: p.Revision,
		Commit:   p.Commit,
		Deferred: p.Deferred,
	}
	if p.Assistant != nil {
		ap := *p.Assistant
		ap.Message = transcript.CloneMessage(p.Assistant.Message)
		out.Assistant = &ap
	}
	if len(p.Tools) > 0 {
		out.Tools = slices.Clone(p.Tools)
	}
	return out
}

func decodeProgress(doc durable.Document) (Progress, error) {
	var progress Progress
	err := json.Unmarshal(doc.Value, &progress)
	progress.Revision, progress.Commit = doc.Revision, doc.Commit
	return progress, err
}

func (s *Session) liveActiveSnapshot() (Progress, bool) {
	s.live.mu.Lock()
	defer s.live.mu.Unlock()
	if !s.live.active || (s.live.buf.Assistant == nil && len(s.live.buf.Tools) == 0) {
		return Progress{}, false
	}
	snap := cloneProgress(s.live.buf)
	snap.Deferred = s.live.dirty
	return snap, true
}

func (s *Session) syncLiveBuffer(progress Progress) {
	s.live.mu.Lock()
	defer s.live.mu.Unlock()
	s.live.epoch++
	s.live.dirty = false
	s.live.active = true
	if s.live.timer != nil {
		s.live.timer.Stop()
		s.live.timer = nil
	}
	progress.Deferred = false
	s.live.buf = cloneProgress(progress)
}

func (s *Session) invalidateLiveProgress() {
	s.live.mu.Lock()
	defer s.live.mu.Unlock()
	s.live.epoch++
	s.live.dirty = false
	s.live.active = false
	if s.live.timer != nil {
		s.live.timer.Stop()
		s.live.timer = nil
	}
}

func (s *Session) scheduleProgressFlushLocked() {
	if s.live.closed || s.live.timer != nil || s.live.flushing {
		return
	}
	interval := s.live.flushInterval
	if interval <= 0 {
		interval = defaultProgressFlushInterval
	}
	s.live.timer = time.AfterFunc(interval, s.flushLiveProgress)
}

func (s *Session) stopLiveProgress() {
	s.live.mu.Lock()
	s.live.closed = true
	if s.live.timer != nil {
		s.live.timer.Stop()
		s.live.timer = nil
	}
	done := s.live.flushDone
	cancel := s.live.cancel
	s.live.mu.Unlock()
	if done != nil {
		<-done
	}
	if cancel != nil {
		cancel()
	}
}

func (s *Session) flushLiveProgress() {
	s.live.mu.Lock()
	s.live.timer = nil
	if s.live.closed || !s.live.dirty || s.live.flushing {
		s.live.mu.Unlock()
		return
	}
	s.live.flushing = true
	done := make(chan struct{})
	s.live.flushDone = done
	snapEpoch := s.live.epoch
	snapSeq := s.live.writeSeq
	snap := cloneProgress(s.live.buf)
	snap.Deferred = false
	flushCtx := s.live.ctx
	s.live.mu.Unlock()

	var (
		flushErr error
		flushed  bool
		rev      int64
		commit   durable.CommitSeq
	)
	defer func() {
		s.live.mu.Lock()
		s.live.flushing = false
		s.live.flushDone = nil
		if flushErr != nil {
			if !errors.Is(flushErr, context.Canceled) && !errors.Is(flushErr, durable.ErrClosed) {
				s.live.lastFlushErr = flushErr
			}
		} else if flushed && s.live.epoch == snapEpoch {
			s.live.buf.Revision = rev
			s.live.buf.Commit = commit
			if s.live.writeSeq == snapSeq {
				s.live.dirty = false
			}
		}
		if !s.live.closed && s.live.dirty && flushErr == nil {
			s.scheduleProgressFlushLocked()
		}
		s.live.mu.Unlock()
		close(done)
	}()

	// First epoch guard before entering SQLite transaction.
	s.live.mu.Lock()
	stale := s.live.closed || s.live.epoch != snapEpoch
	s.live.mu.Unlock()
	if stale {
		return
	}

	if s.testHook != nil {
		if err := s.testHook("live_progress_before_flush_tx"); err != nil {
			flushErr = err
			return
		}
	}

	flushErr = s.rt.Transaction(flushCtx, func(tx *durable.Tx) error {
		// Authoritative epoch guard inside the serialized SQLite writer transaction.
		s.live.mu.Lock()
		stale := s.live.closed || s.live.epoch != snapEpoch
		s.live.mu.Unlock()
		if stale {
			return nil
		}
		if err := tx.PutDocument(liveDocument, snap); err != nil {
			return err
		}
		updated, err := tx.Document(liveDocument)
		if err != nil {
			return err
		}
		rev, commit = updated.Revision, updated.Commit
		flushed = true
		return nil
	})
	if flushErr != nil && !errors.Is(flushErr, context.Canceled) && !errors.Is(flushErr, durable.ErrClosed) {
		slog.Warn("durablesession: live progress flush failed", "error", flushErr)
		s.recordHookTrace(trace.Event{
			Kind:      "live_progress_flush_error",
			Phase:     "live_progress",
			Status:    "error",
			ErrorKind: flushErr.Error(),
		})
	}
}

// Progress reads current assistant and tool progress, preferring the latest
// in-memory live snapshot and falling back to SQLite for persisted or recovered
// progress. Messages and transcript history hold committed answers.
func (s *Session) Progress(ctx context.Context) (Progress, error) {
	if err := ctx.Err(); err != nil {
		return Progress{}, err
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return Progress{}, durable.ErrClosed
	}
	if snap, ok := s.liveActiveSnapshot(); ok {
		return snap, nil
	}
	doc, err := s.rt.Snapshot(ctx, liveDocument)
	if err != nil {
		return Progress{}, err
	}
	return decodeProgress(doc)
}

func (s *Session) editProgressTx(tx *durable.Tx, edit func(*Progress) bool) error {
	doc, err := tx.Document(liveDocument)
	var progress Progress
	switch {
	case errors.Is(err, durable.ErrNotFound):
		// Older databases and an imported transcript can have no live document.
	case err != nil:
		return err
	default:
		progress, err = decodeProgress(doc)
		if err != nil {
			return err
		}
	}
	if edit(&progress) {
		if err := tx.PutDocument(liveDocument, progress); err != nil {
			return err
		}
		updated, err := tx.Document(liveDocument)
		if err != nil {
			return err
		}
		progress.Revision, progress.Commit = updated.Revision, updated.Commit
	}
	s.syncLiveBuffer(progress)
	return nil
}

func (s *Session) clearProgress(tx *durable.Tx) error {
	return s.editProgressTx(tx, func(p *Progress) bool {
		changed := p.Assistant != nil || len(p.Tools) > 0
		p.Assistant, p.Tools = nil, nil
		return changed
	})
}

func (s *Session) restoreProgress(ctx context.Context) error {
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		_, err := tx.GetOrCreateDocument(liveDocument, func() (any, error) { return Progress{}, nil })
		if err != nil {
			return err
		}
		if s.pending == 0 {
			return s.clearProgress(tx)
		}
		task, err := tx.GetTask(s.pending)
		if err != nil {
			return err
		}
		if task.Kind != generationKind || task.Status.Terminal() {
			return s.clearProgress(tx)
		}
		return s.editProgressTx(tx, func(p *Progress) bool {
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
	if err != nil {
		s.invalidateLiveProgress()
	}
	return err
}

func (s *Session) startAssistantProgress(ctx context.Context, task *durable.TaskContext, requestID string) error {
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		return s.editProgressTx(tx, func(p *Progress) bool {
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
	if err != nil {
		s.invalidateLiveProgress()
	}
	return err
}

func (s *Session) appendAssistantProgress(ctx context.Context, _ *durable.TaskContext, requestID string, block agent.Block) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(block.Arguments) > 0 {
		if !json.Valid(block.Arguments) {
			block.Arguments = nil
		} else {
			block.Arguments = bytes.Clone(block.Arguments)
		}
	}
	s.live.mu.Lock()
	defer s.live.mu.Unlock()
	if s.live.closed {
		return durable.ErrClosed
	}
	if s.live.buf.Assistant == nil || s.live.buf.Assistant.RequestID != requestID {
		return nil
	}
	content := &s.live.buf.Assistant.Message.Content
	if last := len(*content) - 1; last >= 0 && (block.Type == "text" || block.Type == "thinking") {
		previous := &(*content)[last]
		if previous.Type == block.Type && previous.Signature == block.Signature {
			previous.Text += block.Text
			s.live.dirty = true
			s.live.writeSeq++
			s.live.active = true
			s.scheduleProgressFlushLocked()
			return nil
		}
	}
	*content = append(*content, block)
	s.live.dirty = true
	s.live.writeSeq++
	s.live.active = true
	s.scheduleProgressFlushLocked()
	return nil
}

func (s *Session) clearAssistantProgress(tx *durable.Tx) error {
	return s.editProgressTx(tx, func(p *Progress) bool {
		if p.Assistant == nil {
			return false
		}
		p.Assistant = nil
		return true
	})
}

func (s *Session) startToolRoundProgress(tx *durable.Tx, turn turnState) error {
	return s.editProgressTx(tx, func(p *Progress) bool {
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

func (s *Session) editToolProgressTx(tx *durable.Tx, requestID string, index int, edit func(*ToolProgress) bool) error {
	return s.editProgressTx(tx, func(p *Progress) bool {
		if index < 0 || index >= len(p.Tools) || p.Tools[index].RequestID != requestID {
			return false
		}
		// Preserve live in-memory output of sibling running tool slots so parallel
		// tool state transitions never drop another slot's unflushed streaming output.
		s.live.mu.Lock()
		if len(s.live.buf.Tools) == len(p.Tools) {
			for j := range p.Tools {
				if j == index {
					continue
				}
				if p.Tools[j].RequestID == requestID && p.Tools[j].Status == ToolRunning &&
					s.live.buf.Tools[j].RequestID == requestID && s.live.buf.Tools[j].Status == ToolRunning {
					p.Tools[j].Output = s.live.buf.Tools[j].Output
					p.Tools[j].DroppedBytes = s.live.buf.Tools[j].DroppedBytes
					p.Tools[j].DroppedLines = s.live.buf.Tools[j].DroppedLines
				}
			}
		}
		s.live.mu.Unlock()
		return edit(&p.Tools[index])
	})
}

func (s *Session) startToolProgress(ctx context.Context, taskID durable.TaskID, requestID string, index int) error {
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		return s.editToolProgressTx(tx, requestID, index, func(tool *ToolProgress) bool {
			tool.TaskID = taskID
			tool.Status = ToolRunning
			tool.Output, tool.DroppedBytes, tool.DroppedLines = "", 0, 0
			return true
		})
	})
	if err != nil {
		s.invalidateLiveProgress()
	}
	return err
}

func (s *Session) appendToolProgress(ctx context.Context, requestID string, index int, update string) error {
	if update == "" {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	update = strings.ToValidUTF8(update, "\uFFFD")
	s.live.mu.Lock()
	defer s.live.mu.Unlock()
	if s.live.closed {
		return durable.ErrClosed
	}
	if index < 0 || index >= len(s.live.buf.Tools) || s.live.buf.Tools[index].RequestID != requestID {
		return nil
	}
	tool := &s.live.buf.Tools[index]
	if tool.Status != ToolRunning {
		return nil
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
	s.live.dirty = true
	s.live.writeSeq++
	s.live.active = true
	s.scheduleProgressFlushLocked()
	return nil
}

func (s *Session) setToolProgressStatus(tx *durable.Tx, requestID string, index int, status ToolProgressStatus) error {
	return s.editToolProgressTx(tx, requestID, index, func(tool *ToolProgress) bool {
		if tool.Status == status {
			return false
		}
		tool.Status = status
		tool.Output, tool.DroppedBytes, tool.DroppedLines = "", 0, 0
		return true
	})
}

func (s *Session) clearToolRoundProgress(tx *durable.Tx, requestID string) error {
	return s.editProgressTx(tx, func(p *Progress) bool {
		first := slices.IndexFunc(p.Tools, func(tool ToolProgress) bool { return tool.RequestID == requestID })
		if first < 0 {
			return false
		}
		p.Tools = nil
		return true
	})
}

func (s *Session) reportToolProgress(ctx context.Context, requestID string, index int, block agent.Block, update string) {
	if err := s.appendToolProgress(ctx, requestID, index, update); err != nil &&
		!errors.Is(err, context.Canceled) && !errors.Is(err, durable.ErrClosed) {
		slog.Warn("durablesession: tool progress update failed", "tool", block.Name, "call_id", block.ID, "error", err)
		s.recordHookTrace(trace.Event{
			Kind:       "live_progress_error",
			Phase:      "tool_progress",
			ToolName:   block.Name,
			ToolCallID: block.ID,
			Status:     "error",
			ErrorKind:  err.Error(),
		})
	}
	s.emit(agent.Event{
		Type: agent.EventToolExecutionDelta, ToolCallID: block.ID, ToolName: block.Name, Output: update,
	})
}
