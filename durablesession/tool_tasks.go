package durablesession

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/transcript"
)

type toolTaskIdentity struct {
	RequestID string `json:"requestId"`
	CallID    string `json:"callId"`
	Name      string `json:"name"`
	Index     int    `json:"index"`
}

type toolTaskInput struct {
	toolTaskIdentity
	Request requestState
	Call    agent.ModelToolCall
}

type toolCheckpoint struct {
	IntentID           string               `json:"intentId,omitempty"`
	Replay             durable.ReplayPolicy `json:"replay,omitempty"`
	Park               json.RawMessage      `json:"park,omitempty"`
	Wake               *durable.Wake        `json:"wake,omitempty"`
	EffectiveArguments json.RawMessage      `json:"effectiveArguments,omitempty"`
	PreToolDecision    PreToolDecision      `json:"preToolDecision,omitempty"`
	PreToolReason      string               `json:"preToolReason,omitempty"`
	PreToolOrigSummary string               `json:"preToolOrigSummary,omitempty"`
}

func (s *Session) toolDefinition() durable.TaskDefinition {
	return durable.TaskDefinition{
		Kind: toolTaskKind, Version: 1, InitialPhase: toolCallPhase, Concurrent: true,
		Phases: map[string]durable.PhaseFunc{
			toolCallPhase:    s.runToolCallPhase,
			toolExecutePhase: s.runToolExecutePhase,
			toolParkedPhase:  s.runToolParkedPhase,
		},
		Abort: s.abortToolTask,
	}
}

func (request requestState) toolDeclaration(name string) (declaredTool, bool) {
	for _, tool := range request.Tools {
		if tool.Spec.Name == name {
			return tool, true
		}
	}
	return declaredTool{}, false
}

type preparedToolTask struct {
	snapshot durable.Task
	input    toolTaskInput
	point    toolCheckpoint
	declared declaredTool
	binding  toolBinding
	ordinary bool
	pin      *pinnedTools
}

func (s *Session) prepareToolTask(ctx context.Context, task *durable.TaskContext) (preparedToolTask, bool, error) {
	snapshot := task.Task()
	input, point, err := loadToolTask(ctx, task)
	if err != nil {
		return preparedToolTask{}, false, err
	}
	pin := s.pinRecoveredTools(input.Request)
	declared, offered := input.Request.toolDeclaration(input.Name)
	block := input.Call.Block
	if input.Call.Error != "" {
		return preparedToolTask{}, true, s.failToolTask(ctx, task, input, input.Call.Error)
	}
	if !offered {
		return preparedToolTask{}, true, s.failToolTask(ctx, task, input, fmt.Sprintf("tool %q was not declared for this request", block.Name))
	}
	if !declared.Resumable {
		return preparedToolTask{snapshot: snapshot, input: input, point: point, declared: declared, ordinary: true, pin: pin}, false, nil
	}
	binding := pin.bindings[block.Name]
	if binding.tool == nil {
		return preparedToolTask{}, true, s.failToolTask(ctx, task, input, fmt.Sprintf("declared implementation of tool %q is unavailable", block.Name))
	}
	return preparedToolTask{snapshot: snapshot, input: input, point: point, declared: declared, binding: binding, pin: pin}, false, nil
}

func (s *Session) runToolCallPhase(ctx context.Context, task *durable.TaskContext) error {
	prep, settled, err := s.prepareToolTask(ctx, task)
	if err != nil || settled {
		return err
	}
	if prep.ordinary {
		return s.runOrdinaryToolTask(ctx, task, prep.pin, prep.input, false)
	}
	block := prep.input.Call.Block
	effectiveArgs := toolArguments(prep.input.Call)
	rec, err := s.evalPreToolUse(ctx, toolEntryID(prep.input.Request, prep.input.Index), block.ID, block.Name, prep.binding.tool, effectiveArgs, prep.declared.Spec.Parameters, prep.binding.arguments)
	if err != nil {
		return err
	}
	if rec.Decision == PreToolDeny {
		return s.failToolTaskMeta(ctx, task, prep.input, rec.Reason, toolExecMeta{EffectiveArgs: effectiveArgs, PreToolDenied: true})
	}
	prep.point.PreToolDecision = rec.Decision
	prep.point.PreToolOrigSummary = rec.OrigArgsSummary
	if len(rec.EffectiveArguments) > 0 {
		effectiveArgs = rec.EffectiveArguments
		prep.point.EffectiveArguments = effectiveArgs
	}
	if err := validateToolJSON(prep.binding.arguments, effectiveArgs); err != nil {
		return s.failToolTask(ctx, task, prep.input, fmt.Sprintf("invalid tool arguments: %v", err))
	}
	return s.recordAndExecuteResumableTool(ctx, task, prep)
}

func (s *Session) runToolExecutePhase(ctx context.Context, task *durable.TaskContext) error {
	prep, settled, err := s.prepareToolTask(ctx, task)
	if err != nil || settled {
		return err
	}
	if prep.ordinary {
		return s.runOrdinaryToolTask(ctx, task, prep.pin, prep.input, false)
	}
	if prep.point.Replay != durable.ReplaySafe || prep.binding.declaration.Replay != durable.ReplaySafe {
		reason := "external outcome unknown after interrupted execution"
		if prep.point.Wake != nil {
			reason = withCleanupError(reason, s.cancelToolInvocation(ctx, task, prep.input, prep.point, prep.binding))
		}
		return s.failToolTask(ctx, task, prep.input, reason)
	}
	return s.executeResumableTool(ctx, task, prep)
}

func (s *Session) runToolParkedPhase(ctx context.Context, task *durable.TaskContext) error {
	prep, settled, err := s.prepareToolTask(ctx, task)
	if err != nil || settled {
		return err
	}
	if prep.ordinary {
		return s.runOrdinaryToolTask(ctx, task, prep.pin, prep.input, false)
	}
	return s.recordAndExecuteResumableTool(ctx, task, prep)
}

func (s *Session) recordAndExecuteResumableTool(ctx context.Context, task *durable.TaskContext, prep preparedToolTask) error {
	prep.point.IntentID = rand.Text()
	prep.point.Replay = prep.binding.declaration.Replay
	prep.point.Wake = prep.snapshot.Wake
	if err := task.RecordIntent(ctx, toolExecutePhase, prep.point); err != nil {
		return err
	}
	return s.executeResumableTool(ctx, task, prep)
}

func (s *Session) executeResumableTool(ctx context.Context, task *durable.TaskContext, prep preparedToolTask) error {
	snapshot, input, point, binding := prep.snapshot, prep.input, prep.point, prep.binding
	block := input.Call.Block
	if err := s.startToolProgress(ctx, snapshot.ID, input.RequestID, input.Index); err != nil {
		return err
	}
	s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: block.ID, ToolName: block.Name, Block: &block})
	if err := ctx.Err(); err != nil {
		return err
	}
	invocation := s.toolInvocation(ctx, task, input, point)
	submit := invocation.SubmitChild
	var admission sync.Mutex
	accepting := true
	invocation.SubmitChild = func(ctx context.Context, submission durable.Submission) (durable.TaskID, error) {
		admission.Lock()
		defer admission.Unlock()
		if !accepting {
			return 0, durable.ErrPhaseEnded
		}
		return submit(ctx, submission)
	}
	execCtx := agent.WithToolIdentity(s.identityContext(ctx), block.ID, point.IntentID)
	if s.hasSubagentDriver {
		execCtx = withSubagentHost(execCtx, s.SubagentHost())
	}
	execution, err := callDurableTool(execCtx, binding.tool.(durabletool.DurableTool).ExecuteDurable, invocation)
	admission.Lock()
	accepting = false
	admission.Unlock()
	if execution.Park != nil && execution.Result == nil && err == nil {
		// A cancel mark can win before this new checkpoint is committed.
		// Cleanup receives the checkpoint returned by this invocation.
		parkErr := s.parkTool(ctx, task, input, point, *execution.Park)
		if errors.Is(parkErr, durable.ErrTaskCanceled) || errors.Is(context.Cause(ctx), durable.ErrTaskCanceled) {
			point.Park = execution.Park.Checkpoint
			cleanupErr := s.cancelToolInvocation(task.ShutdownContext(), task, input, point, binding)
			// The abort handler still owns settlement. Keep a local marker so
			// it does not clean up the earlier park a second time in this process.
			if task.ShutdownContext().Err() == nil {
				s.rememberToolCleanup(snapshot.ID, cleanupErr)
			}
			return durable.ErrTaskCanceled
		}
		if parkErr == nil {
			return nil
		}
		var invalid invalidToolPark
		if errors.As(parkErr, &invalid) || errors.Is(parkErr, durable.ErrInvalidSleep) {
			return s.failToolTask(ctx, task, input, invalid.Error())
		}
		return parkErr
	}
	if err == nil && execution.Result != nil && execution.Park == nil {
		result, diagnostic := validateToolResult(binding, *execution.Result)
		receipt := toolTaskResult{Result: result, Diagnostic: diagnostic, EffectiveArgs: point.EffectiveArguments}
		err := task.CompleteTool(receipt, func(tx *durable.Tx) error {
			return s.setToolProgressStatus(tx, input.RequestID, input.Index, ToolDone)
		})
		if err == nil {
			s.emitToolTaskEnd(input, result)
		}
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err != nil {
		return s.failToolTask(ctx, task, input, err.Error())
	}
	return s.failToolTask(ctx, task, input, "tool must return exactly one result or park")
}

func callDurableTool(ctx context.Context, run func(context.Context, durabletool.ToolInvocation) (durabletool.ToolExecution, error), invocation durabletool.ToolInvocation) (result durabletool.ToolExecution, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("tool panicked: %v", value)
		}
	}()
	return run(ctx, invocation)
}

func (s *Session) toolInvocation(ctx context.Context, task *durable.TaskContext, input toolTaskInput, point toolCheckpoint) durabletool.ToolInvocation {
	block := input.Call.Block
	args := point.EffectiveArguments
	if len(args) == 0 {
		args = toolArguments(input.Call)
	}
	return durabletool.ToolInvocation{
		TaskID: task.Task().ID, CallID: block.ID, IntentID: point.IntentID,
		Arguments: bytes.Clone(args), Checkpoint: bytes.Clone(point.Park), Wake: cloneToolWake(point.Wake),
		Progress: func(update string) {
			s.reportToolProgress(ctx, input.RequestID, input.Index, block, update)
		},
		SubmitChild: func(ctx context.Context, submission durable.Submission) (durable.TaskID, error) {
			var id durable.TaskID
			err := task.Commit(ctx, func(tx *durable.Tx) error {
				if submission.Kind == generationKind || submission.Kind == toolTaskKind {
					return errors.New("session task kinds are reserved")
				}
				var err error
				id, err = tx.Child(submission)
				return err
			})
			return id, err
		},
	}
}

func cloneToolWake(wake *durable.Wake) *durable.Wake {
	if wake == nil {
		return nil
	}
	cloned := *wake
	cloned.Value = bytes.Clone(wake.Value)
	cloned.Children = slices.Clone(wake.Children)
	cloned.Tasks = slices.Clone(wake.Tasks)
	return &cloned
}

type invalidToolPark struct{ reason string }

func (err invalidToolPark) Error() string { return "invalid_park: " + err.reason }

func (s *Session) parkTool(ctx context.Context, task *durable.TaskContext, input toolTaskInput, prev toolCheckpoint, park durabletool.ToolPark) error {
	sleep := !park.Until.IsZero() || len(park.Signals) > 0
	wait := park.On != nil
	if sleep == wait || (sleep && park.Policy != "") {
		return invalidToolPark{"specify a deadline or signals, or owned tasks"}
	}
	if len(park.Checkpoint) > 0 && !json.Valid(park.Checkpoint) {
		return invalidToolPark{"checkpoint must be JSON"}
	}
	point := toolCheckpoint{
		IntentID:           prev.IntentID,
		Park:               park.Checkpoint,
		EffectiveArguments: prev.EffectiveArguments,
		PreToolDecision:    prev.PreToolDecision,
		PreToolReason:      prev.PreToolReason,
		PreToolOrigSummary: prev.PreToolOrigSummary,
	}
	if sleep {
		return task.Commit(ctx, func(tx *durable.Tx) error {
			if err := s.setToolProgressStatus(tx, input.RequestID, input.Index, ToolSleeping); err != nil {
				return err
			}
			return tx.Sleep(toolParkedPhase, point, park.Until, park.Signals...)
		})
	}
	policy := park.Policy
	switch policy {
	case "":
		policy = durable.WaitAllSettled
	case durable.WaitAllSettled, durable.WaitAny, durable.WaitFailFast:
	default:
		return invalidToolPark{fmt.Sprintf("unknown wait policy %q", policy)}
	}
	return task.Commit(ctx, func(tx *durable.Tx) error {
		for _, id := range park.On {
			child, err := tx.GetTask(id)
			if errors.Is(err, durable.ErrNotFound) {
				return invalidToolPark{fmt.Sprintf("task %d is not an owned child", id)}
			}
			if err != nil {
				return err
			}
			if child.Owner != task.Task().ID && !s.isAuthorizedSubagentWait(input.Name, policy, child) {
				return invalidToolPark{fmt.Sprintf("task %d is not an owned child", id)}
			}
		}
		if err := s.setToolProgressStatus(tx, input.RequestID, input.Index, ToolWaiting); err != nil {
			return err
		}
		return tx.WaitTasks(toolParkedPhase, point, policy, park.On...)
	})
}

func (s *Session) abortToolTask(ctx context.Context, task *durable.TaskContext) error {
	snapshot := task.Task()
	input, point, err := loadToolTask(ctx, task)
	if err != nil {
		return err
	}
	pin := s.pinRecoveredTools(input.Request)
	declared, offered := input.Request.toolDeclaration(input.Name)
	if offered && !declared.Resumable && input.Call.Error == "" {
		return s.runOrdinaryToolTask(ctx, task, pin, input, true)
	}
	reason := "tool call aborted"
	if !offered {
		reason = fmt.Sprintf("tool %q was not declared for this request", input.Call.Block.Name)
	} else if cleanupErr, done := s.takeToolCleanup(snapshot.ID); done {
		reason = withCleanupError(reason, cleanupErr)
	} else if snapshot.Phase == toolParkedPhase || point.Wake != nil {
		reason = withCleanupError(reason, s.cancelToolInvocation(ctx, task, input, point, pin.bindings[input.Call.Block.Name]))
	}
	result := durabletool.ToolResult{IsError: true, Output: toolError(input.Call.Block.ID, reason).Content}
	return s.settleToolTask(ctx, task, input, result, durable.Canceled)
}

func (s *Session) cancelToolInvocation(ctx context.Context, task *durable.TaskContext, input toolTaskInput, point toolCheckpoint, binding toolBinding) error {
	if binding.tool == nil {
		return errors.New("declared tool implementation is unavailable")
	}
	canceler, ok := binding.tool.(durabletool.ToolCanceler)
	if !ok {
		return nil
	}
	point.Wake = nil
	invocation := s.toolInvocation(ctx, task, input, point)
	invocation.SubmitChild = nil
	_, err := callDurableTool(ctx, func(ctx context.Context, invocation durabletool.ToolInvocation) (durabletool.ToolExecution, error) {
		return durabletool.ToolExecution{}, canceler.CancelDurable(ctx, invocation)
	}, invocation)
	return err
}

func (s *Session) rememberToolCleanup(id durable.TaskID, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.toolCleanup == nil {
		s.toolCleanup = make(map[durable.TaskID]error)
	}
	s.toolCleanup[id] = err
}

func (s *Session) takeToolCleanup(id durable.TaskID) (error, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err, ok := s.toolCleanup[id]
	delete(s.toolCleanup, id)
	return err, ok
}

func withCleanupError(reason string, err error) string {
	if err != nil {
		return fmt.Sprintf("%s (tool cancel: %v)", reason, err)
	}
	return reason
}

func (s *Session) runOrdinaryToolTask(ctx context.Context, task *durable.TaskContext, pin *pinnedTools, input toolTaskInput, abort bool) error {
	block := input.Call.Block
	toolCtx := ctx
	if abort {
		var cancel context.CancelFunc
		toolCtx, cancel = context.WithCancel(ctx)
		cancel()
	} else {
		s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: block.ID, ToolName: block.Name, Block: &block})
	}
	var message agent.Message
	var meta toolExecMeta
	err := task.ToolGroup(func(group *durable.ToolGroup) error {
		turn := turnState{Request: input.Request, Calls: []agent.ModelToolCall{input.Call}}
		var err error
		message, meta, err = s.executeTool(toolCtx, task.Task().ID, group, pin, turn, 0, input.Index)
		return err
	})
	if err != nil {
		return err
	}
	status := durable.Completed
	if abort {
		status = durable.Canceled
	}
	return s.settleToolTaskMeta(ctx, task, input, durabletool.ToolResult{Output: message.Content, IsError: message.IsError}, status, meta)
}

func (s *Session) failToolTask(ctx context.Context, task *durable.TaskContext, input toolTaskInput, reason string) error {
	return s.failToolTaskMeta(ctx, task, input, reason, toolExecMeta{})
}

func (s *Session) failToolTaskMeta(ctx context.Context, task *durable.TaskContext, input toolTaskInput, reason string, meta toolExecMeta) error {
	result := durabletool.ToolResult{Output: toolError(input.Call.Block.ID, reason).Content, IsError: true}
	return s.settleToolTaskMeta(ctx, task, input, result, durable.Failed, meta)
}

type toolTaskResult struct {
	Result        durabletool.ToolResult `json:"result"`
	Diagnostic    string                 `json:"diagnostic,omitempty"`
	EffectiveArgs json.RawMessage        `json:"effectiveArgs,omitempty"`
	PreToolDenied bool                   `json:"preToolDenied,omitempty"`
	Skipped       bool                   `json:"skipped,omitempty"`
}

func (s *Session) settleToolTask(ctx context.Context, task *durable.TaskContext, input toolTaskInput, result durabletool.ToolResult, status durable.TaskStatus) error {
	return s.settleToolTaskMeta(ctx, task, input, result, status, toolExecMeta{})
}

func (s *Session) settleToolTaskMeta(ctx context.Context, task *durable.TaskContext, input toolTaskInput, result durabletool.ToolResult, status durable.TaskStatus, meta toolExecMeta) error {
	receipt := toolTaskResult{
		Result:        result,
		EffectiveArgs: meta.EffectiveArgs,
		PreToolDenied: meta.PreToolDenied,
		Skipped:       meta.Skipped,
	}
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		if err := s.setToolProgressStatus(tx, input.RequestID, input.Index, ToolDone); err != nil {
			return err
		}
		switch status {
		case durable.Failed:
			return tx.Fail(result.Output[0].Text, receipt)
		case durable.Canceled:
			return tx.Abort(receipt)
		default:
			return tx.Complete(receipt)
		}
	})
	if err == nil {
		s.emitToolTaskEnd(input, result)
	}
	return err
}

func (s *Session) emitToolTaskEnd(input toolTaskInput, result durabletool.ToolResult) {
	message := toolResultMessage(input.Call.Block.ID, result)
	entry := transcript.MessageEntry(message)
	entry.ID = toolEntryID(input.Request, input.Index)
	s.emit(entry.ToolEndEvent(input.Call.Block.Name))
}

func toolResultMessage(callID string, result durabletool.ToolResult) agent.Message {
	return agent.Message{Role: "tool", ToolCallID: callID, Content: result.Output, IsError: result.IsError}
}

func resolveToolSchema(raw json.RawMessage) (*jsonschema.Resolved, error) {
	var schema jsonschema.Schema
	if err := json.Unmarshal(raw, &schema); err != nil {
		return nil, err
	}
	return schema.Resolve(nil)
}

func validateToolJSON(schema *jsonschema.Resolved, raw json.RawMessage) error {
	var value any
	if !json.Valid(raw) {
		return errors.New("value must be JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		return err
	}
	return schema.Validate(value)
}

func validateToolResult(binding toolBinding, result durabletool.ToolResult) (durabletool.ToolResult, string) {
	var err error
	switch {
	case len(result.StructuredOutput) == 0 && binding.output != nil && !result.IsError:
		err = errors.New("the declared structured output is missing")
	case len(result.StructuredOutput) > 0 && binding.output == nil:
		err = errors.New("tool returned structured output without a schema")
	case len(result.StructuredOutput) > 0:
		err = validateToolJSON(binding.output, result.StructuredOutput)
	}
	if len(result.Details) > 0 && !json.Valid(result.Details) {
		result.Details = nil
	}
	if err != nil {
		result.StructuredOutput = nil
		return result, "invalid_structured_output: " + err.Error()
	}
	return result, ""
}
