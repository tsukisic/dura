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
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/trace"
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
	IntentID           string                     `json:"intentId,omitempty"`
	Replay             durable.ReplayPolicy       `json:"replay,omitempty"`
	Park               json.RawMessage            `json:"park,omitempty"`
	Wake               *durable.Wake              `json:"wake,omitempty"`
	EffectiveArguments json.RawMessage            `json:"effectiveArguments,omitempty"`
	PinnedFingerprint  string                     `json:"pinnedFingerprint,omitempty"`
	Memos              map[string]json.RawMessage `json:"memos,omitempty"`
	GateDeadline       *time.Time                 `json:"gateDeadline,omitempty"`
	WasGated           bool                       `json:"wasGated,omitempty"`
	CanonicalPath      string                     `json:"canonicalPath,omitempty"`
}

func (s *Session) toolDefinition() durable.TaskDefinition {
	return durable.TaskDefinition{
		Kind: toolTaskKind, Version: 1, InitialPhase: toolCallPhase, Concurrent: true,
		Phases: map[string]durable.PhaseFunc{
			toolCallPhase:    s.routePhase((*Session).runToolCallPhase),
			toolExecutePhase: s.routePhase((*Session).runToolExecutePhase),
			toolParkedPhase:  s.routePhase((*Session).runToolParkedPhase),
		},
		Abort: s.routePhase((*Session).abortToolTask),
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

// containedPathResolver is implemented by ReplayContained tools that can
// resolve the canonical path their arguments mutate.
type containedPathResolver interface {
	ResolveContainedPath(json.RawMessage) (string, error)
}

type preparedToolTask struct {
	snapshot durable.Task
	input    toolTaskInput
	point    toolCheckpoint
	binding  toolBinding
	args     json.RawMessage
}

// toolIntentKey is the durable index key of one tool call inside its task.
func toolIntentKey(input toolTaskInput) string {
	return fmt.Sprintf("%s/%d", input.RequestID, input.Index)
}

// prepareToolTask resolves the live binding for a tool task. In the call phase
// the live catalog decides (policy hot-swap); once an intent was recorded only
// the implementation matching the pinned fingerprint is accepted.
func (s *Session) prepareToolTask(ctx context.Context, task *durable.TaskContext) (preparedToolTask, bool, error) {
	snapshot := task.Task()
	input, point, err := loadToolTask(ctx, task)
	if err != nil {
		return preparedToolTask{}, false, err
	}
	block := input.Call.Block
	if input.Call.Error != "" {
		return preparedToolTask{}, true, s.failToolTask(ctx, task, input, input.Call.Error)
	}
	declared, offered := input.Request.toolDeclaration(block.Name)
	if !offered {
		return preparedToolTask{}, true, s.failToolTask(ctx, task, input,
			fmt.Sprintf("tool %q was not declared for this request", block.Name))
	}
	args := point.EffectiveArguments
	if len(args) == 0 {
		args = toolArguments(input.Call)
	}
	s.pinRecoveredTools(input.Request)
	binding, ok := s.toolBindingFor(snapshot.Phase, declared, point)
	if !ok {
		reason := fmt.Sprintf("declared implementation of tool %q is unavailable", block.Name)
		if snapshot.Phase == toolExecutePhase {
			return preparedToolTask{}, false, errors.New(reason)
		}
		return preparedToolTask{}, true, s.failToolTask(ctx, task, input, reason)
	}
	return preparedToolTask{snapshot: snapshot, input: input, point: point, binding: binding, args: bytes.Clone(args)}, false, nil
}

func (s *Session) toolBindingFor(phase string, declared declaredTool, point toolCheckpoint) (toolBinding, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name := declared.Spec.Name
	binding := s.catalog[name]
	if phase == toolCallPhase {
		return binding, binding.tool != nil
	}
	expected := point.PinnedFingerprint
	if expected == "" {
		expected = fingerprintHex(declared.Fingerprint)
	}
	if binding.tool != nil && fingerprintHex(binding.declaration.Fingerprint) == expected {
		return binding, true
	}
	if s.pin != nil {
		binding = s.pin.bindings[name]
	}
	return binding, binding.tool != nil && fingerprintHex(binding.declaration.Fingerprint) == expected
}

func fingerprintHex(sum [32]byte) string {
	return fmt.Sprintf("%x", sum)
}

func (s *Session) runToolCallPhase(ctx context.Context, task *durable.TaskContext) error {
	prep, settled, err := s.prepareToolTask(ctx, task)
	if err != nil || settled {
		return err
	}
	block := prep.input.Call.Block
	gateCtx := s.observeTool(ctx, prep.snapshot.ID, prep.input)
	started := time.Now()
	eval, err := s.evalPreToolUse(gateCtx, preToolGateInput{
		EventID:  toolEntryID(prep.input.Request, prep.input.Index),
		CallID:   block.ID,
		ToolName: block.Name,
		Tool:     prep.binding.tool,
		RawArgs:  prep.args,
		Schema:   prep.binding.arguments,
		TaskID:   prep.snapshot.ID,
		Memo:     prep.point.Memos,
		Wake:     prep.snapshot.Wake,
	})
	gateStatus := observationStatus(err)
	if eval.Decision == PreToolDeny {
		gateStatus = "denied"
	} else if eval.Sleep != nil {
		gateStatus = "waiting"
	}
	trace.Observe(gateCtx, "tool_gate", gateStatus, started)
	if err != nil {
		return err
	}
	if len(eval.EffectiveArguments) > 0 {
		prep.args = eval.EffectiveArguments
		prep.point.EffectiveArguments = prep.args
	}
	prep.point.Memos = memoSnapshot(eval.Memo)
	if eval.Decision == PreToolDeny {
		// A denied call never records an intent or a pre-image.
		return s.failToolTaskMeta(ctx, task, prep.input, eval.Reason,
			toolExecMeta{EffectiveArgs: prep.args, PreToolDenied: true})
	}
	if eval.Sleep != nil {
		return s.parkOnGate(ctx, task, prep, *eval.Sleep)
	}
	if prep.binding.arguments != nil {
		if err := validateToolJSON(prep.binding.arguments, prep.args); err != nil {
			return s.failToolTask(ctx, task, prep.input, fmt.Sprintf("invalid tool arguments: %v", err))
		}
	}
	return s.enterExecute(ctx, task, prep)
}

func (s *Session) runToolExecutePhase(ctx context.Context, task *durable.TaskContext) error {
	prep, settled, err := s.prepareToolTask(ctx, task)
	if err != nil || settled {
		return err
	}
	return s.enterExecute(ctx, task, prep)
}

func (s *Session) runToolParkedPhase(ctx context.Context, task *durable.TaskContext) error {
	return s.runToolExecutePhase(ctx, task)
}

// parkOnGate parks the call on the beforeTool gate: no intent and no pre-image
// is recorded. The absolute deadline is fixed on the first evaluation so a
// restart cannot extend the wait indefinitely.
func (s *Session) parkOnGate(ctx context.Context, task *durable.TaskContext, prep preparedToolTask, sleep PreToolSleep) error {
	now := s.rt.Now()
	until := derefTime(prep.point.GateDeadline)
	if until.IsZero() {
		switch {
		case !sleep.Until.IsZero():
			until = sleep.Until
		case sleep.Duration > 0:
			until = now.Add(sleep.Duration)
		}
	}
	prep.point.WasGated = true
	prep.point.GateDeadline = nil
	if !until.IsZero() {
		deadline := until
		prep.point.GateDeadline = &deadline
	}
	if len(sleep.Signals) == 0 && until.IsZero() {
		return s.failToolTask(ctx, task, prep.input, "beforeTool sleep requires a deadline or signals")
	}
	if !until.IsZero() && !now.Before(until) {
		return s.failToolTaskMeta(ctx, task, prep.input, "beforeTool approval expired", toolExecMeta{PreToolDenied: true})
	}
	return task.Commit(ctx, func(tx *durable.Tx) error {
		return tx.Sleep(toolCallPhase, prep.point, until, sleep.Signals...)
	})
}

func derefTime(value *time.Time) time.Time {
	if value == nil {
		return time.Time{}
	}
	return *value
}

func memoSnapshot(memo PreToolMemo) map[string]json.RawMessage {
	if len(memo) == 0 {
		return nil
	}
	out := make(map[string]json.RawMessage, len(memo))
	for key, value := range memo {
		out[key] = bytes.Clone(value)
	}
	return out
}

func (s *Session) enterExecute(ctx context.Context, task *durable.TaskContext, prep preparedToolTask) error {
	if s.isChild() && s.slotAcquire != nil {
		release, err := s.slotAcquire(ctx)
		if err != nil {
			return err
		}
		defer release()
	}
	input, point := prep.input, prep.point
	intent := durable.ToolIntent{
		TaskID: prep.snapshot.ID, Key: toolIntentKey(input), Name: input.Name,
		Arguments: prep.args, Replay: prep.binding.declaration.Replay,
	}
	recovering := prep.snapshot.Phase == toolExecutePhase
	var recovery *durable.ToolRecovery
	if intent.Replay == durable.ReplayContained {
		recovery = prep.binding.tool.(containedTool).ToolRecovery()
		intent.CanonicalPath = point.CanonicalPath
		if !recovering {
			path, err := prep.binding.tool.(containedPathResolver).ResolveContainedPath(prep.args)
			if err != nil {
				return s.failToolTask(ctx, task, input, err.Error())
			}
			intent.CanonicalPath, err = sdk.CanonicalMutationKey(path)
			if err != nil {
				return s.failToolTask(ctx, task, input, err.Error())
			}
		}
		locked, release, err := sdk.LockMutationPath(ctx, intent.CanonicalPath)
		if err != nil {
			return err
		}
		defer release()
		ctx = locked
	}

	intent, point, settled, err := s.prepareOrRecoverToolIntent(ctx, task, prep, intent, recovery)
	if err != nil || settled {
		return err
	}
	prep.point = point
	block := input.Call.Block
	s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: block.ID, ToolName: block.Name, Block: &block})
	current, err := s.rt.GetTask(context.WithoutCancel(ctx), intent.TaskID)
	if err != nil {
		return err
	}
	if current.CancelRequested && !recovering && prep.snapshot.Phase == toolCallPhase {
		err := s.finishEffect(ctx, task, prep, intent, durable.ToolSkipped, toolTaskResult{Skipped: true}, agent.SkippedToolCall)
		if err == nil {
			cleanupPreImage(context.WithoutCancel(ctx), recovery, intent.SnapshotRef)
		}
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if tool, ok := prep.binding.tool.(durabletool.DurableTool); ok {
		return s.runDurableTool(ctx, task, prep, intent, tool)
	}
	return s.executeAndSettleBoundTool(ctx, task, prep, intent, recovery)
}

// settled tells the caller to stop after finishEffect or failToolTask, even on a nil error.
func (s *Session) prepareOrRecoverToolIntent(ctx context.Context, task *durable.TaskContext, prep preparedToolTask, intent durable.ToolIntent, recovery *durable.ToolRecovery) (durable.ToolIntent, toolCheckpoint, bool, error) {
	input, point := prep.input, prep.point
	if prep.snapshot.Phase == toolExecutePhase {
		record, err := s.readToolRecord(ctx, intent.TaskID, intent.Key)
		if err != nil {
			return intent, point, false, err
		}
		if record.Status != durable.ToolIntentStatus || record.Intent.ID != point.IntentID ||
			record.Intent.CanonicalPath != intent.CanonicalPath || record.Intent.Replay != intent.Replay {
			return intent, point, false, errors.New("tool checkpoint and intent disagree")
		}
		intent = record.Intent
		switch intent.Replay {
		case durable.ReplayUnsafe:
			reason := "external outcome unknown after interrupted execution"
			var cleanupErr error
			if point.Park != nil || point.Wake != nil {
				cleanupErr = s.cancelToolInvocation(ctx, task, input, point, prep.binding)
				reason = withCleanupError(reason, cleanupErr)
			}
			text := formatInterruptedToolResult(intent.Name, record.PartialOutput, cleanupErr)
			receipt := toolTaskResult{
				Result: durabletool.ToolResult{
					Output:  toolError(input.CallID, text).Content,
					IsError: true,
				},
			}
			return intent, point, true, s.finishEffect(ctx, task, prep, intent, durable.ToolInterrupted, receipt, reason)
		case durable.ReplayContained:
			if err := recovery.Recover(ctx, intent); err != nil {
				return intent, point, false, fmt.Errorf("rollback pre-image: %w", err)
			}
		}
		if err := task.Commit(ctx, func(tx *durable.Tx) error {
			s.startToolProgressTx(tx, intent.TaskID, input.RequestID, input.Index)
			return nil
		}); err != nil {
			return intent, point, false, err
		}
	} else {
		if recovery != nil {
			ref, err := recovery.Prepare(ctx, intent.Key, bytes.Clone(intent.Arguments))
			if err != nil {
				return intent, point, true, s.failToolTask(ctx, task, input, fmt.Sprintf("prepare pre-image: %v", err))
			}
			if ref == "" {
				return intent, point, true, s.failToolTask(ctx, task, input, "prepare pre-image returned an empty reference")
			}
			intent.SnapshotRef = ref
		}
		intent.ID = rand.Text()
		point.IntentID = intent.ID
		point.Replay = intent.Replay
		point.CanonicalPath = intent.CanonicalPath
		point.PinnedFingerprint = fingerprintHex(prep.binding.declaration.Fingerprint)
		if prep.snapshot.Phase == toolParkedPhase {
			point.Wake = prep.snapshot.Wake
		}
		var leaseConflict error
		if err := task.Commit(ctx, func(tx *durable.Tx) error {
			if !s.isChild() && intent.CanonicalPath != "" {
				if err := tx.CheckWriteLeaseConflict(s.conversationID(), intent.CanonicalPath); err != nil {
					leaseConflict = err
					return err
				}
			}
			if err := tx.RecordIntent(toolExecutePhase, point); err != nil {
				return err
			}
			if _, err := tx.RecordToolIntent(intent); err != nil {
				return err
			}
			s.startToolProgressTx(tx, intent.TaskID, input.RequestID, input.Index)
			return nil
		}); err != nil {
			cleanupPreImage(context.WithoutCancel(ctx), recovery, intent.SnapshotRef)
			if leaseConflict != nil {
				return intent, point, true, s.failToolTask(ctx, task, input, leaseConflict.Error())
			}
			return intent, point, false, err
		}
	}

	return intent, point, false, nil
}

func (s *Session) executeAndSettleBoundTool(ctx context.Context, task *durable.TaskContext, prep preparedToolTask, intent durable.ToolIntent, recovery *durable.ToolRecovery) error {
	message, execErr := s.executeBoundTool(ctx, prep, intent)
	status := durable.ToolCompleted
	reason := ""
	if execErr != nil {
		status, reason = durable.ToolFailed, execErr.Error()
	}
	if recovery != nil && ctx.Err() != nil {
		status, reason = durable.ToolInterrupted, ctx.Err().Error()
	}
	if recovery != nil && status != durable.ToolCompleted {
		if err := recovery.Recover(context.WithoutCancel(ctx), intent); err != nil {
			return fmt.Errorf("rollback pre-image: %w", err)
		}
	}
	var receipt toolTaskResult
	if status == durable.ToolCompleted {
		receipt.Result = durabletool.ToolResult{Output: message.Content, IsError: message.IsError}
	}
	err := s.finishEffect(ctx, task, prep, intent, status, receipt, reason)
	switch {
	case err == nil:
		cleanupPreImage(context.WithoutCancel(ctx), recovery, intent.SnapshotRef)
	case recovery != nil:
		// The receipt did not commit: undo a completed write too, so the stale
		// pre-image never outlives this lock.
		if status == durable.ToolCompleted {
			if rbErr := recovery.Recover(context.WithoutCancel(ctx), intent); rbErr != nil {
				return errors.Join(err, fmt.Errorf("rollback pre-image: %w", rbErr))
			}
		}
		if rewindErr := s.rewindRolledBack(ctx, recovery, intent, prep.input, prep.point); rewindErr != nil {
			err = errors.Join(err, fmt.Errorf("rewind rolled-back intent: %w", rewindErr))
		}
	}
	return err
}

// rewindRolledBack runs while the path lock is still held, after the effect was
// rolled back because its receipt could not commit (typically scheduler shutdown).
// It drops the unsettled intent and returns the task to the call phase, so a
// later recovery never re-applies the stale pre-image over writes made after
// the lock is released.
func (s *Session) rewindRolledBack(ctx context.Context, recovery *durable.ToolRecovery, intent durable.ToolIntent, input toolTaskInput, point toolCheckpoint) error {
	point.IntentID, point.Replay, point.CanonicalPath, point.PinnedFingerprint = "", "", "", ""
	cleanupCtx := context.WithoutCancel(ctx)
	if err := s.rt.Transaction(cleanupCtx, func(tx *durable.Tx) error {
		if err := tx.DeleteToolIntent(intent.TaskID, intent.Key); err != nil {
			return err
		}
		s.clearToolProgress(tx, input.RequestID, input.Index)
		return tx.UpdateRunningCheckpoint(intent.TaskID, toolCallPhase, point)
	}); err != nil {
		return err
	}
	cleanupPreImage(cleanupCtx, recovery, intent.SnapshotRef)
	return nil
}

func (s *Session) finishEffect(ctx context.Context, task *durable.TaskContext, prep preparedToolTask, intent durable.ToolIntent, status durable.ToolStatus, receipt toolTaskResult, reason string) error {
	receipt.EffectiveArgs = intent.Arguments
	if status == durable.ToolInterrupted {
		receipt.Interrupted = true
	}
	if status != durable.ToolCompleted && len(receipt.Result.Output) == 0 {
		receipt.Result = durabletool.ToolResult{Output: toolError(prep.input.CallID, reason).Content, IsError: true}
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	settle := func(tx *durable.Tx) error {
		if err := tx.SettleToolIntent(intent.TaskID, intent.Key, status, raw, reason); err != nil {
			return err
		}
		s.clearToolProgress(tx, prep.input.RequestID, prep.input.Index)
		return nil
	}
	if status == durable.ToolFailed || (status == durable.ToolInterrupted && ctx.Err() == nil) {
		err = task.Commit(ctx, func(tx *durable.Tx) error {
			if err := settle(tx); err != nil {
				return err
			}
			return tx.Fail(reason, receipt)
		})
	} else {
		err = task.CommitToolResult(receipt, settle)
	}
	if err == nil {
		s.emitToolTaskEnd(prep.input, receipt.Result)
	}
	return err
}

func cleanupPreImage(ctx context.Context, recovery *durable.ToolRecovery, snapshotRef string) {
	if recovery == nil || recovery.Cleanup == nil || snapshotRef == "" {
		return
	}
	recovery.Cleanup(ctx, snapshotRef)
}

func (s *Session) readToolRecord(ctx context.Context, taskID durable.TaskID, key string) (durable.ToolRecord, error) {
	var record durable.ToolRecord
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		record, err = tx.GetToolRecord(taskID, key)
		return err
	})
	return record, err
}

// executeBoundTool runs the bound implementation with the committed intent in
// its context.
func (s *Session) executeBoundTool(ctx context.Context, prep preparedToolTask, intent durable.ToolIntent) (agent.Message, error) {
	block := prep.input.Call.Block
	execCtx := agent.WithToolIdentity(s.identityContext(ctx), block.ID, intent.ID)
	execCtx = s.observeTool(durable.WithToolIntent(execCtx, intent), prep.snapshot.ID, prep.input)
	started := time.Now()
	var flusher *unsafePartialFlusher
	if intent.Replay == durable.ReplayUnsafe {
		flusher = s.newUnsafePartialFlusher(execCtx, intent, block)
		defer flusher.Stop()
	}
	var (
		content []agent.Block
		err     error
	)
	func() {
		defer func() {
			if value := recover(); value != nil {
				err = fmt.Errorf("tool panicked: %v", value)
			}
		}()
		content, err = prep.binding.tool.Execute(execCtx, bytes.Clone(intent.Arguments), func(update string) {
			s.reportToolProgress(ctx, prep.input.RequestID, prep.input.Index, block, update)
			if flusher != nil {
				flusher.Append(update)
			}
		})
	}()
	flusher.Stop()
	trace.Observe(execCtx, "tool", observationStatus(err), started)
	if err != nil {
		var resultErr *agent.ToolResultError
		if errors.As(err, &resultErr) {
			return agent.ToolResultMessage(block.ID, content, err), nil
		}
		return agent.Message{Role: "tool", ToolCallID: block.ID}, err
	}
	return agent.Message{Role: "tool", ToolCallID: block.ID, Content: content}, nil
}

func (s *Session) runDurableTool(ctx context.Context, task *durable.TaskContext, prep preparedToolTask, intent durable.ToolIntent, tool durabletool.DurableTool) error {
	input, point := prep.input, prep.point
	execCtx := durable.WithToolIntent(agent.WithToolIdentity(s.identityContext(ctx), input.CallID, intent.ID), intent)
	execCtx = s.observeTool(execCtx, prep.snapshot.ID, input)
	var flusher *unsafePartialFlusher
	if intent.Replay == durable.ReplayUnsafe {
		flusher = s.newUnsafePartialFlusher(execCtx, intent, input.Call.Block)
		defer flusher.Stop()
	}
	invocation := s.toolInvocation(ctx, task, input, point, flusher)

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
	started := time.Now()
	execution, err := callDurableTool(execCtx, tool.ExecuteDurable, invocation)
	flusher.Stop()
	status := observationStatus(err)
	if err == nil && execution.Park != nil {
		status = "parked"
	}
	trace.Observe(execCtx, "tool", status, started)
	admission.Lock()
	accepting = false
	admission.Unlock()

	if err == nil && execution.Park != nil && execution.Result == nil {
		parkErr := s.parkTool(ctx, task, prep, *execution.Park)
		if errors.Is(parkErr, durable.ErrTaskCanceled) || errors.Is(context.Cause(ctx), durable.ErrTaskCanceled) {
			point.Park = execution.Park.Checkpoint
			s.rememberToolCleanup(intent.TaskID, s.cancelToolInvocation(task.ShutdownContext(), task, input, point, prep.binding))
			return durable.ErrTaskCanceled
		}
		var invalid invalidToolPark
		if errors.As(parkErr, &invalid) || errors.Is(parkErr, durable.ErrInvalidSleep) || errors.Is(parkErr, durable.ErrWaitCycle) {
			return s.finishEffect(ctx, task, prep, intent, durable.ToolFailed, toolTaskResult{}, parkErr.Error())
		}
		return parkErr
	}
	if err == nil && execution.Result != nil && execution.Park == nil {
		result, diagnostic := validateToolResult(prep.binding, *execution.Result)
		return s.finishEffect(ctx, task, prep, intent, durable.ToolCompleted, toolTaskResult{Result: result, Diagnostic: diagnostic}, "")
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err == nil {
		err = errors.New("tool must return exactly one result or park")
	}
	return s.finishEffect(ctx, task, prep, intent, durable.ToolFailed, toolTaskResult{}, err.Error())
}

func callDurableTool(ctx context.Context, run func(context.Context, durabletool.ToolInvocation) (durabletool.ToolExecution, error), invocation durabletool.ToolInvocation) (result durabletool.ToolExecution, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = fmt.Errorf("tool panicked: %v", value)
		}
	}()
	return run(ctx, invocation)
}

func (s *Session) toolInvocation(ctx context.Context, task *durable.TaskContext, input toolTaskInput, point toolCheckpoint, flusher *unsafePartialFlusher) durabletool.ToolInvocation {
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
			if flusher != nil {
				flusher.Append(update)
			}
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

func (s *Session) parkTool(ctx context.Context, task *durable.TaskContext, prep preparedToolTask, park durabletool.ToolPark) error {
	input, prev := prep.input, prep.point
	sleep := !park.Until.IsZero() || len(park.Signals) > 0
	wait := park.On != nil
	if sleep == wait || (sleep && park.Policy != "") {
		return invalidToolPark{"specify a deadline or signals, or owned tasks"}
	}
	if len(park.Checkpoint) > 0 && !json.Valid(park.Checkpoint) {
		return invalidToolPark{"checkpoint must be JSON"}
	}
	point := prev
	point.Park = park.Checkpoint
	if sleep {
		return task.Commit(ctx, func(tx *durable.Tx) error {
			// A clean park leaves no in-flight effect behind.
			if err := tx.DeleteToolIntent(prep.snapshot.ID, toolIntentKey(input)); err != nil && !errors.Is(err, durable.ErrNotFound) {
				return err
			}
			s.clearToolProgress(tx, input.RequestID, input.Index)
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
			if child.Owner != task.Task().ID {
				return invalidToolPark{fmt.Sprintf("task %d is not an owned child", id)}
			}
		}
		if err := tx.DeleteToolIntent(prep.snapshot.ID, toolIntentKey(input)); err != nil && !errors.Is(err, durable.ErrNotFound) {
			return err
		}
		s.clearToolProgress(tx, input.RequestID, input.Index)
		return tx.WaitTasks(toolParkedPhase, point, policy, park.On...)
	})
}

// abortToolTask settles a canceled tool task. A call that never left the gate
// settles as skipped; an unsettled intent rolls back or is marked interrupted.
func (s *Session) abortToolTask(ctx context.Context, task *durable.TaskContext) error {
	snapshot := task.Task()
	input, point, err := loadToolTask(ctx, task)
	if err != nil {
		return err
	}
	key := toolIntentKey(input)
	reason := "tool call aborted"
	block := input.Call.Block
	record, recordErr := s.readToolRecord(ctx, snapshot.ID, key)
	hasRecord := recordErr == nil
	if recordErr != nil && !errors.Is(recordErr, durable.ErrNotFound) {
		return recordErr
	}
	declared, _ := input.Request.toolDeclaration(input.Name)
	binding, available := s.toolBindingFor(snapshot.Phase, declared, point)
	if !hasRecord && snapshot.Phase == toolCallPhase {
		result := durabletool.ToolResult{IsError: true, Output: toolError(block.ID, agent.SkippedToolCall).Content}
		return s.settleToolTaskMeta(ctx, task, input, result, durable.Canceled, toolExecMeta{Skipped: true})
	}
	if !available {
		return fmt.Errorf("cannot cancel tool %q: pinned implementation unavailable", input.Name)
	}
	var recovery *durable.ToolRecovery
	if hasRecord && record.Intent.Replay == durable.ReplayContained {
		recovery = binding.tool.(containedTool).ToolRecovery()
		locked, release, err := sdk.LockMutationPath(ctx, record.Intent.CanonicalPath)
		if err != nil {
			return err
		}
		defer release()
		ctx = locked
		if err := recovery.Recover(ctx, record.Intent); err != nil {
			return fmt.Errorf("rollback canceled tool: %w", err)
		}
	}
	if _, resumable := binding.tool.(durabletool.DurableTool); resumable {
		cleanupErr, alreadyCleaned := s.takeToolCleanup(snapshot.ID)
		if !alreadyCleaned {
			cleanupErr = s.cancelToolInvocation(ctx, task, input, point, binding)
		}
		reason = withCleanupError(reason, cleanupErr)
	}
	result := durabletool.ToolResult{IsError: true, Output: toolError(block.ID, reason).Content}
	receipt := toolTaskResult{Result: result, EffectiveArgs: point.EffectiveArguments, Interrupted: true}
	err = task.Commit(ctx, func(tx *durable.Tx) error {
		if hasRecord {
			raw, err := json.Marshal(receipt)
			if err != nil {
				return err
			}
			if err := tx.SettleToolIntent(snapshot.ID, key, durable.ToolInterrupted, raw, reason); err != nil {
				return err
			}
		}
		s.clearToolProgress(tx, input.RequestID, input.Index)
		return tx.Abort(receipt)
	})
	if err == nil {
		cleanupPreImage(context.WithoutCancel(ctx), recovery, record.Intent.SnapshotRef)
		s.emitToolTaskEnd(input, result)
	}
	return err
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
	invocation := s.toolInvocation(ctx, task, input, point, nil)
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
	Interrupted   bool                   `json:"interrupted,omitempty"`
}

func (s *Session) settleToolTaskMeta(ctx context.Context, task *durable.TaskContext, input toolTaskInput, result durabletool.ToolResult, status durable.TaskStatus, meta toolExecMeta) error {
	receipt := toolTaskResult{
		Result:        result,
		EffectiveArgs: meta.EffectiveArgs,
		PreToolDenied: meta.PreToolDenied,
		Skipped:       meta.Skipped,
		Interrupted:   meta.Interrupted,
	}
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		s.clearToolProgress(tx, input.RequestID, input.Index)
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
	if err := json.Unmarshal(raw, &value); err != nil {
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
