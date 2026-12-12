package durablesession

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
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

const maxToolProgressBytes = 64 * 1024

// Progress is a detached snapshot of the active conversation's presentation.
// Deferred indicates a live overlay. Revision and Commit always identify
// the stored recovery document and are zero before that document exists.
type Progress struct {
	Assistant *AssistantProgress `json:"assistant,omitempty"`
	Tools     []ToolProgress     `json:"tools,omitempty"`
	Retry     *RetryProgress     `json:"retry,omitempty"`
	// RunFailure records why a turn stopped before it could continue. It is
	// persisted until the next turn starts.
	RunFailure *RunFailure       `json:"runFailure,omitempty"`
	Revision   int64             `json:"-"`
	Commit     durable.CommitSeq `json:"-"`
	Deferred   bool              `json:"-"`
}

// RetryProgress reports a persisted backoff before the next model attempt.
type RetryProgress struct {
	RequestID string    `json:"requestId"`
	Attempt   int       `json:"attempt"`
	RetryAt   time.Time `json:"retryAt"`
	Error     string    `json:"error,omitempty"`
}

// RunFailure is the terminal reason a turn could not continue on its own.
type RunFailure struct {
	Code        string `json:"code"`
	Category    string `json:"category"`
	Recoverable bool   `json:"recoverable"`
	Message     string `json:"message,omitempty"`
}

type AssistantProgress struct {
	RequestID   string        `json:"requestId"`
	Attempt     int           `json:"attempt"`
	Interrupted bool          `json:"interrupted,omitempty"`
	Message     agent.Message `json:"message"`
}

func (failure *RunFailure) Error() string {
	if failure.Message == "" {
		return failure.Code
	}
	return failure.Code + ": " + failure.Message
}

// ToolProgress retains the tail of running output and the bytes and lines
// trimmed from its start.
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

type recoveryProgress struct {
	Retry      *RetryProgress `json:"retry,omitempty"`
	RunFailure *RunFailure    `json:"runFailure,omitempty"`
}

type toolProgressSlot struct {
	requestID string
	index     int
}

type liveProgressState struct {
	mu        sync.Mutex
	assistant *AssistantProgress
	tools     map[toolProgressSlot]ToolProgress
}

func decodeProgress(doc durable.Document) (Progress, error) {
	var facts recoveryProgress
	err := json.Unmarshal(doc.Value, &facts)
	return Progress{Retry: facts.Retry, RunFailure: facts.RunFailure, Revision: doc.Revision, Commit: doc.Commit}, err
}

func readProgress(document func(durable.DocumentDefinition) (durable.Document, error)) (Progress, error) {
	doc, err := document(liveDocument)
	if errors.Is(err, durable.ErrNotFound) {
		return Progress{}, nil
	}
	if err != nil {
		return Progress{}, err
	}
	return decodeProgress(doc)
}

// Progress reads the conversation's committed recovery state and overlays the
// current request's live presentation. Messages hold completed answers.
func (s *Session) Progress(ctx context.Context) (progress Progress, err error) {
	if err := ctx.Err(); err != nil {
		return Progress{}, err
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed || s.lifeCtx.Err() != nil {
		return Progress{}, durable.ErrClosed
	}
	err = s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		task, err := s.activeProgressTask(tx)
		if err != nil {
			return err
		}
		progress, err = s.progressTx(tx, task)
		return err
	})
	return progress, err
}

func (s *Session) activeProgressTask(tx *durable.Tx) (durable.Task, error) {
	state, err := s.readStateTx(tx)
	if err != nil || state.Active == 0 {
		return durable.Task{}, err
	}
	return tx.GetTask(state.Active)
}

func (s *Session) progressTx(tx *durable.Tx, task durable.Task) (Progress, error) {
	progress, err := readProgress(func(def durable.DocumentDefinition) (durable.Document, error) {
		return tx.ConversationDocument(s.conversationID(), def)
	})
	if err != nil || task.Kind != generationKind || task.Status.Terminal() {
		return progress, err
	}
	switch task.Phase {
	case phaseModel:
		request, err := decodeRequestCheckpoint(task)
		if err != nil {
			return Progress{}, err
		}
		if request.InFlight {
			s.overlayProgress(&progress, request.ID)
		}
	case phaseToolTasks:
		progress.Tools, err = toolRoundProgress(task, tx.GetTask)
		if err != nil {
			return Progress{}, err
		}
		s.overlayProgress(&progress, "")
	}
	return progress, nil
}

func (s *Session) overlayProgress(progress *Progress, assistantRequestID string) {
	s.live.mu.Lock()
	defer s.live.mu.Unlock()
	if ap := s.live.assistant; ap != nil && ap.RequestID == assistantRequestID {
		assistant := *ap
		assistant.Message = transcript.CloneMessage(ap.Message)
		progress.Assistant, progress.Deferred = &assistant, true
	}
	for i := range progress.Tools {
		tool := &progress.Tools[i]
		if tool.Status != ToolInterrupted {
			continue
		}
		if live, ok := s.live.tools[toolProgressSlot{tool.RequestID, tool.Index}]; ok && live.TaskID == tool.TaskID {
			tool.Status = ToolRunning
			tool.Output, tool.DroppedBytes, tool.DroppedLines = live.Output, live.DroppedBytes, live.DroppedLines
			progress.Deferred = true
		}
	}
}

func editProgressTx(tx *durable.Tx, convID string, edit func(*recoveryProgress)) error {
	progress, err := readProgress(func(def durable.DocumentDefinition) (durable.Document, error) {
		return tx.ConversationDocument(convID, def)
	})
	if err != nil {
		return err
	}
	before := recoveryProgress{Retry: progress.Retry, RunFailure: progress.RunFailure}
	after := before
	edit(&after)
	if before == after {
		return nil
	}
	return tx.PutConversationDocument(convID, liveDocument, after)
}

func (s *Session) clearConversationProgress(tx *durable.Tx, convID string, clearFailure bool) error {
	if err := editProgressTx(tx, convID, func(p *recoveryProgress) {
		p.Retry = nil
		if clearFailure {
			p.RunFailure = nil
		}
	}); err != nil {
		return err
	}
	tx.AfterCommit(func() {
		if target := s.loadedConversation(convID); target != nil {
			target.live.mu.Lock()
			target.live.assistant, target.live.tools = nil, nil
			target.live.mu.Unlock()
		}
	})
	return nil
}

func (s *Session) startAssistantProgressTx(tx *durable.Tx, request requestState) error {
	if err := editProgressTx(tx, s.conversationID(), func(p *recoveryProgress) {
		p.Retry = nil
	}); err != nil {
		return err
	}
	tx.AfterCommit(func() {
		target := s.loadedConversation(s.conversationID())
		if target == nil {
			return
		}
		target.live.mu.Lock()
		defer target.live.mu.Unlock()
		if target.lifeCtx.Err() == nil {
			target.live.assistant = &AssistantProgress{
				RequestID: request.ID, Attempt: request.Attempt + 1, Message: agent.Message{Role: "assistant"},
			}
		}
	})
	return nil
}

func (s *Session) appendAssistantProgress(ctx context.Context, requestID string, block agent.Block) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if json.Valid(block.Arguments) {
		block.Arguments = bytes.Clone(block.Arguments)
	} else {
		block.Arguments = nil
	}
	block.ToolState = bytes.Clone(block.ToolState)
	block.ToolPreview = bytes.Clone(block.ToolPreview)
	s.live.mu.Lock()
	defer s.live.mu.Unlock()
	if s.lifeCtx.Err() != nil {
		return durable.ErrClosed
	}
	if s.live.assistant == nil || s.live.assistant.RequestID != requestID {
		return nil
	}
	content := &s.live.assistant.Message.Content
	if last := len(*content) - 1; last >= 0 && (block.Type == "text" || block.Type == "thinking") {
		previous := &(*content)[last]
		if previous.Type == block.Type && previous.Signature == block.Signature {
			previous.Text += block.Text
			return nil
		}
	}
	*content = append(*content, block)
	return nil
}

func (s *Session) clearAssistantProgress(tx *durable.Tx, requestID string) {
	tx.AfterCommit(func() {
		target := s.loadedConversation(s.conversationID())
		if target == nil {
			return
		}
		target.live.mu.Lock()
		defer target.live.mu.Unlock()
		if target.live.assistant != nil && target.live.assistant.RequestID == requestID {
			target.live.assistant = nil
		}
	})
}

func (s *Session) setRetryProgressTx(tx *durable.Tx, retry RetryProgress) error {
	s.clearAssistantProgress(tx, retry.RequestID)
	return editProgressTx(tx, s.conversationID(), func(p *recoveryProgress) {
		p.Retry = &retry
	})
}

func setRunFailureTx(tx *durable.Tx, convID string, failure RunFailure) error {
	return editProgressTx(tx, convID, func(p *recoveryProgress) {
		p.RunFailure = &failure
	})
}

// toolRoundProgress projects the current round from its checkpoint and the
// tasks it submitted. Calls still waiting for admission have no task ID.
func toolRoundProgress(task durable.Task, getTask func(durable.TaskID) (durable.Task, error)) ([]ToolProgress, error) {
	turn, err := decodeTurnCheckpoint(task, "")
	if err != nil {
		return nil, err
	}
	tools := make([]ToolProgress, len(turn.Calls))
	for i, call := range turn.Calls {
		tool := ToolProgress{
			RequestID: turn.Request.ID, CallID: call.Block.ID, Name: call.Block.Name,
			Index: i, Status: ToolPending,
		}
		if i < len(turn.ToolTasks) {
			child, err := getTask(turn.ToolTasks[i])
			if err != nil {
				return nil, err
			}
			tool.TaskID = child.ID
			switch {
			case child.Status.Terminal(), child.Status == durable.Completing:
				tool.Status = ToolDone
			case child.Status == durable.Waiting:
				tool.Status = ToolWaiting
			case child.Status == durable.Sleeping, child.Wake != nil && child.Wake.Reason == durable.WakeGate:
				tool.Status = ToolSleeping
			case child.Phase == toolExecutePhase:
				// Execution past the intent without a live stream or terminal receipt.
				tool.Status = ToolInterrupted
			}
		}
		tools[i] = tool
	}
	return tools, nil
}

func (s *Session) startToolProgressTx(tx *durable.Tx, taskID durable.TaskID, requestID string, index int) {
	tx.AfterCommit(func() {
		target := s.loadedConversation(s.conversationID())
		if target == nil {
			return
		}
		target.live.mu.Lock()
		defer target.live.mu.Unlock()
		if target.lifeCtx.Err() != nil {
			return
		}
		if target.live.tools == nil {
			target.live.tools = make(map[toolProgressSlot]ToolProgress)
		}
		target.live.tools[toolProgressSlot{requestID, index}] = ToolProgress{TaskID: taskID}
	})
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
	if s.lifeCtx.Err() != nil {
		return durable.ErrClosed
	}
	slot := toolProgressSlot{requestID, index}
	tool, ok := s.live.tools[slot]
	if !ok {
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
	s.live.tools[slot] = tool
	return nil
}

func (s *Session) clearToolProgress(tx *durable.Tx, requestID string, index int) {
	tx.AfterCommit(func() {
		target := s.loadedConversation(s.conversationID())
		if target == nil {
			return
		}
		target.live.mu.Lock()
		delete(target.live.tools, toolProgressSlot{requestID, index})
		target.live.mu.Unlock()
	})
}

func (s *Session) reportToolProgress(ctx context.Context, requestID string, index int, block agent.Block, update string) {
	if err := s.appendToolProgress(ctx, requestID, index, update); err != nil &&
		!errors.Is(err, context.Canceled) && !errors.Is(err, durable.ErrClosed) {
		slog.Warn("durablesession: tool progress update failed", "tool", block.Name, "call_id", block.ID, "error", err)
		trace.RecordEvent(ctx, s.currentTrace(), trace.Event{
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
