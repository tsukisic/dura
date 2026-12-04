package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/tsukisic/gopi/durable"
)

// Centralized durable task kinds, versions, and phase names.
// Persisted strings are part of the on-disk schema and must never drift.
const (
	generationKind = "gopi.conversation.generate"
	schemaVersion  = 1

	phasePrepare    = "prepare"
	phaseModel      = "model"
	phaseTools      = "tools"
	phaseToolTasks  = "tool-tasks"
	phaseAdvance    = "advance"
	phaseCompaction = "compaction"
	phaseDeferred   = "deferred_model"

	toolTaskKind     = "gopi.conversation.tool"
	toolCallPhase    = "call"
	toolExecutePhase = "execute"
	toolParkedPhase  = "parked"

	compactionKind    = "gopi.conversation.compaction"
	compactionV1      = 1
	phaseSelect       = "select"
	phaseSummarize    = "summarize"
	phaseSummaryRetry = "retry"
)

// isContinuedPrepareCheckpoint reports whether a prepare-phase task carries a
// non-null checkpoint (historically a boolean `true` written between turns).
func isContinuedPrepareCheckpoint(raw json.RawMessage) bool {
	return len(raw) > 0 && string(raw) != "null"
}

func decodeRequestCheckpoint(task durable.Task) (requestState, error) {
	var request requestState
	if err := json.Unmarshal(task.Checkpoint, &request); err != nil {
		return request, fmt.Errorf("decode model request checkpoint: %w", err)
	}
	return request, nil
}

func decodeTurnCheckpoint(task durable.Task, label string) (turnState, error) {
	var turn turnState
	if err := json.Unmarshal(task.Checkpoint, &turn); err != nil {
		if label != "" {
			return turn, fmt.Errorf("decode %s: %w", label, err)
		}
		return turn, err
	}
	return turn, nil
}

func decodeDeferredCheckpoint(task durable.Task) (deferredModel, error) {
	var pending deferredModel
	if err := json.Unmarshal(task.Checkpoint, &pending); err != nil {
		return pending, fmt.Errorf("decode deferred model checkpoint: %w", err)
	}
	if pending.Token == "" || pending.PollAt.IsZero() {
		return pending, errors.New("deferred model checkpoint requires a token and poll deadline")
	}
	return pending, nil
}

func decodeCompactionWaitCheckpoint(task durable.Task) (compactionWait, error) {
	var wait compactionWait
	if err := json.Unmarshal(task.Checkpoint, &wait); err != nil {
		return wait, fmt.Errorf("decode compaction wait: %w", err)
	}
	return wait, nil
}

func decodeSummaryCheckpoint(task durable.Task, label string) (summaryRequest, error) {
	var point summaryRequest
	if err := json.Unmarshal(task.Checkpoint, &point); err != nil {
		return point, fmt.Errorf("decode %s: %w", label, err)
	}
	return point, nil
}

func decodeToolTaskCheckpoint(task durable.Task) (toolCheckpoint, error) {
	var point toolCheckpoint
	if len(task.Checkpoint) == 0 {
		return point, nil
	}
	if err := json.Unmarshal(task.Checkpoint, &point); err != nil {
		return point, err
	}
	return point, nil
}

func loadToolTask(ctx context.Context, task *durable.TaskContext) (toolTaskInput, toolCheckpoint, error) {
	var identity toolTaskIdentity
	snapshot := task.Task()
	if err := json.Unmarshal(snapshot.Input, &identity); err != nil {
		return toolTaskInput{}, toolCheckpoint{}, err
	}
	point, err := decodeToolTaskCheckpoint(snapshot)
	if err != nil {
		return toolTaskInput{}, point, err
	}
	parent, err := task.GetTask(ctx, snapshot.Owner)
	if err != nil {
		return toolTaskInput{}, point, err
	}
	turn, err := decodeTurnCheckpoint(parent, "")
	if err != nil {
		return toolTaskInput{}, point, err
	}
	if turn.Request.ID != identity.RequestID || identity.Index < 0 || identity.Index >= len(turn.Calls) {
		return toolTaskInput{}, point, errors.New("tool task does not match its round")
	}
	call := turn.Calls[identity.Index]
	if call.Block.ID != identity.CallID || call.Block.Name != identity.Name {
		return toolTaskInput{}, point, errors.New("tool task does not match its call")
	}
	return toolTaskInput{toolTaskIdentity: identity, Request: turn.Request, Call: call}, point, nil
}

// pendingTaskModel extracts the model name from any persisted task kind/phase,
// supporting both root-level requestState checkpoints and nested request structs
// as well as boolean prepare checkpoints falling back to generationStart input.
func pendingTaskModel(task durable.Task) (string, error) {
	switch task.Kind {
	case generationKind:
		if task.Phase != phasePrepare && len(task.Checkpoint) > 0 {
			var checkpoint struct {
				Model   string       `json:"model"`
				Request requestState `json:"request"`
			}
			if err := json.Unmarshal(task.Checkpoint, &checkpoint); err != nil {
				return "", fmt.Errorf("decode generation model checkpoint: %w", err)
			}
			if checkpoint.Request.Model != "" {
				return checkpoint.Request.Model, nil
			}
			if checkpoint.Model != "" {
				return checkpoint.Model, nil
			}
		}
		start, err := readGenerationStart(task)
		return start.Request.Model, err
	case compactionKind:
		var input compactionInput
		err := json.Unmarshal(task.Input, &input)
		return input.Model, err
	default:
		return "", nil
	}
}
