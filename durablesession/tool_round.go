package durablesession

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/transcript"
)

func (turn turnState) hasResumableTools() bool {
	for _, call := range turn.Calls {
		declared, _ := turn.Request.toolDeclaration(call.Block.Name)
		if declared.Resumable {
			return true
		}
	}
	return false
}

func toolEntryID(request requestState, index int) string {
	return fmt.Sprintf("%s-tool-%d", request.ID, index)
}

func waitToolTasks(tx *durable.Tx, turn *turnState) error {
	first := len(turn.ToolTasks)
	end := len(turn.Calls)
	if turn.ToolMode != agent.ToolExecutionParallel {
		end = first + 1
	}
	for i := first; i < end; i++ {
		block := turn.Calls[i].Block
		id, err := tx.Child(durable.Submission{
			Key: toolEntryID(turn.Request, i), Kind: toolTaskKind, Version: 1,
			Input: toolTaskIdentity{RequestID: turn.Request.ID, CallID: block.ID, Name: block.Name, Index: i},
		})
		if err != nil {
			return err
		}
		turn.ToolTasks = append(turn.ToolTasks, id)
	}
	return tx.Wait(phaseToolTasks, *turn, turn.ToolTasks[first:end]...)
}

func (s *Session) finishToolTasks(ctx context.Context, task *durable.TaskContext) error {
	turn, err := decodeTurnCheckpoint(task.Task(), "")
	if err != nil {
		return err
	}
	var postContexts []string
	if s.currentHooks() != nil {
		pin := s.pinRecoveredTools(turn.Request)
		var postItems []postToolItem
		var needMore bool
		if err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
			state, err := readState(tx)
			if err != nil {
				return err
			}
			if !state.Aborted && len(turn.ToolTasks) < len(turn.Calls) {
				needMore = true
				return nil
			}
			postItems = make([]postToolItem, 0, len(turn.Calls))
			for index, call := range turn.Calls {
				receipt, meta, err := roundToolReceiptWithMeta(tx, turn, index)
				if err != nil {
					return err
				}
				effArgs := meta.EffectiveArgs
				if len(effArgs) == 0 {
					effArgs = toolArguments(call)
				}
				var aliases []string
				if binding, ok := pin.bindings[call.Block.Name]; ok {
					aliases, _ = resolveHookTargetAliases(binding.tool, effArgs)
				}
				msg := toolResultMessage(call.Block.ID, *receipt.Result)
				skip := receipt.Status == durable.Canceled || meta.PreToolDenied || meta.Skipped
				postItems = append(postItems, postToolItem{
					EventID:       toolEntryID(turn.Request, index),
					CallID:        call.Block.ID,
					ToolName:      call.Block.Name,
					ToolAliases:   aliases,
					EffectiveArgs: effArgs,
					Message:       msg,
					Skip:          skip,
				})
			}
			return nil
		}); err != nil {
			return err
		}
		if !needMore && len(postItems) > 0 {
			var err error
			postContexts, err = s.runPostToolHooks(ctx, postItems)
			if err != nil {
				return err
			}
		}
	}
	var entries []transcript.Entry
	var contextEntry *transcript.Entry
	err = task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if !state.Aborted && len(turn.ToolTasks) < len(turn.Calls) {
			return waitToolTasks(tx, &turn)
		}
		state.LastToolTasks = turn.ToolTasks
		turn.Terminate = !state.Aborted
		for index, call := range turn.Calls {
			receipt, err := roundToolReceipt(tx, turn, index)
			if err != nil {
				return err
			}
			if receipt.Status != durable.Completed || !receipt.Result.Control.Terminate {
				turn.Terminate = false
			}
			if receipt.Status == durable.Completed && receipt.Result.Control.Handoff != nil {
				turn.Handoff = receipt.Result.Control.Handoff
			}
			entry := transcript.MessageEntry(toolResultMessage(call.Block.ID, *receipt.Result))
			entry.ID = toolEntryID(turn.Request, index)
			entry.ParentID = state.head()
			entry.Time = s.rt.Now()
			if err := appendEntry(tx, &state, &entry); err != nil {
				return err
			}
			entries = append(entries, entry)
		}
		if len(postContexts) > 0 {
			ctxEntry := transcript.MessageEntry(textMessage("custom", strings.Join(postContexts, "\n\n")))
			ctxEntry.ID = fmt.Sprintf("%s-post-tool-context", turn.Request.ID)
			ctxEntry.ParentID = state.head()
			ctxEntry.Time = s.rt.Now()
			if err := appendEntry(tx, &state, &ctxEntry); err != nil {
				return err
			}
			contextEntry = &ctxEntry
		}
		if err := s.clearToolRoundProgress(tx, turn.Request.ID); err != nil {
			return err
		}
		return tx.Checkpoint(phaseAdvance, turn)
	})
	if err == nil {
		for i, entry := range entries {
			s.publishTypedMessage(entry, false, turn.Calls[i].Block.Name)
		}
		if contextEntry != nil {
			s.publishMessage(*contextEntry, false)
		}
	}
	return err
}

func roundToolReceipt(tx *durable.Tx, turn turnState, index int) (durabletool.ToolReceipt, error) {
	receipt, _, err := roundToolReceiptWithMeta(tx, turn, index)
	return receipt, err
}

func roundToolReceiptWithMeta(tx *durable.Tx, turn turnState, index int) (durabletool.ToolReceipt, toolExecMeta, error) {
	if index < len(turn.ToolTasks) {
		task, err := tx.GetTask(turn.ToolTasks[index])
		if err != nil {
			return durabletool.ToolReceipt{}, toolExecMeta{}, err
		}
		receipt, err := decodeToolReceipt(task)
		if err != nil {
			return durabletool.ToolReceipt{}, toolExecMeta{}, err
		}
		var meta toolExecMeta
		if len(task.Result) > 0 && string(task.Result) != "null" {
			var value toolTaskResult
			if json.Unmarshal(task.Result, &value) == nil {
				meta.EffectiveArgs = value.EffectiveArgs
				meta.PreToolDenied = value.PreToolDenied
				meta.Skipped = value.Skipped
			}
		}
		if receipt.Result == nil {
			reason := task.Error
			if reason == "" {
				reason = "tool task ended without a result"
			}
			receipt.Result = &durabletool.ToolResult{Output: toolError(receipt.CallID, reason).Content, IsError: true}
		}
		return receipt, meta, nil
	}
	call := turn.Calls[index]
	reason := agent.SkippedToolCall
	if declared, ok := turn.Request.toolDeclaration(call.Block.Name); !ok {
		reason = fmt.Sprintf("tool %q was not declared for this request", call.Block.Name)
	} else if !declared.Resumable && call.Error != "" {
		reason = call.Error
	}
	return durabletool.ToolReceipt{
		Status: durable.Canceled, Result: &durabletool.ToolResult{Output: toolError(call.Block.ID, reason).Content, IsError: true},
	}, toolExecMeta{Skipped: true}, nil
}

func appendHandoff(tx *durable.Tx, state *persistedState, text string, now time.Time) (transcript.Entry, error) {
	entry := transcript.Entry{
		ID: rand.Text(), ParentID: state.head(), Type: transcript.EntryBranch, Time: now,
		Context: &transcript.BranchContext{},
	}
	if text != "" {
		entry.Context.Messages = []transcript.ContextMessage{{EntryID: entry.ID, Message: textMessage("user", text)}}
	}
	return entry, appendEntry(tx, state, &entry)
}

func (s *Session) publishHandoff(entry transcript.Entry) {
	s.mu.Lock()
	s.entries = append(s.entries, entry)
	s.messages = nil
	for _, item := range entry.Context.Messages {
		s.messages = append(s.messages, item.Message)
	}
	s.mu.Unlock()
	s.emit(agent.Event{Type: agent.EventBranchChanged, EntryID: entry.ID})
}
