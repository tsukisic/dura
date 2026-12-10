package durablesession

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/internal/providercap"
	"github.com/tsukisic/dura/transcript"
)

type requestState struct {
	ToolExecution        agent.ToolExecutionMode `json:"toolExecution,omitempty"`
	ID                   string                  `json:"id"`
	Model                string                  `json:"model"`
	System               string                  `json:"system,omitempty"`
	PromptContext        string                  `json:"promptContext,omitempty"`
	PromptContextEntryID string                  `json:"promptContextEntryId,omitempty"`
	Tools                []declaredTool          `json:"tools,omitempty"`
	ProviderVersion      string                  `json:"providerVersion,omitempty"`
	ModelRouteVersion    string                  `json:"modelRouteVersion,omitempty"`
	ProviderPinned       bool                    `json:"providerPinned,omitempty"`
	PreflightDone        bool                    `json:"preflightDone,omitempty"`
	OverflowRetried      bool                    `json:"overflowRetried,omitempty"`
}

func (request requestState) providerAvailable(provider agent.Provider) bool {
	if (request.ProviderPinned || request.ProviderVersion != "") && providerVersion(provider) != request.ProviderVersion {
		return false
	}
	return request.ModelRouteVersion == "" || providercap.ModelRouteVersion(provider, request.Model) == request.ModelRouteVersion
}

func (request requestState) modelRequest(messages []agent.Message, entryIDs []string) agent.Request {
	specs := make([]agent.ToolSpec, len(request.Tools))
	for i, tool := range request.Tools {
		specs[i] = tool.Spec.Clone()
	}
	projected := injectPromptContext(messages, entryIDs, request.PromptContext, request.PromptContextEntryID)
	return agent.Request{Model: request.Model, System: request.System, Messages: projected, Tools: specs}
}

func injectPromptContext(messages []agent.Message, entryIDs []string, promptContext, anchorEntryID string) []agent.Message {
	promptContext = strings.TrimSpace(promptContext)
	if promptContext == "" || len(messages) == 0 {
		return messages
	}
	targetIdx := -1
	if anchorEntryID != "" {
		if len(entryIDs) == len(messages) {
			for i := len(entryIDs) - 1; i >= 0; i-- {
				if entryIDs[i] == anchorEntryID && messages[i].Role == "user" {
					targetIdx = i
					break
				}
			}
		}
		// An explicit anchor that was compacted away or no longer exists in the
		// active context must omit injection rather than attaching to an earlier
		// user message or a compaction summary (which also uses Role == "user").
		if targetIdx < 0 {
			return messages
		}
	} else {
		// Legacy checkpoints without an anchor entry ID fall back to the last
		// user message in context.
		for i := len(messages) - 1; i >= 0; i-- {
			if messages[i].Role == "user" {
				targetIdx = i
				break
			}
		}
	}
	if targetIdx < 0 {
		return messages
	}
	out := make([]agent.Message, len(messages))
	for i, m := range messages {
		out[i] = transcript.CloneMessage(m)
	}
	out[targetIdx].Content = append(out[targetIdx].Content, agent.Block{
		Type: "text",
		Text: "<prompt_context>\n" + promptContext + "\n</prompt_context>",
	})
	return out
}

func (s *Session) buildModelRequest(ctx context.Context, request requestState) agent.Request {
	snap := s.TranscriptStateSnapshot()
	var entryIDs []string
	if strings.TrimSpace(request.PromptContext) != "" && len(snap.Entries) > 0 {
		if tree, err := transcript.NewTree(ctx, snap.Entries); err == nil {
			items := tree.Context()
			if len(items) == len(snap.Messages) {
				entryIDs = make([]string, len(items))
				for i, item := range items {
					entryIDs[i] = item.EntryID
				}
			}
		}
	}
	return request.modelRequest(snap.Messages, entryIDs)
}

type turnState struct {
	Request         requestState            `json:"request"`
	AssistantIndex  int                     `json:"assistantId"`
	StopReason      string                  `json:"stopReason"`
	Usage           agent.Usage             `json:"usage"`
	Calls           []agent.ModelToolCall   `json:"calls,omitempty"`
	ToolMode        agent.ToolExecutionMode `json:"toolMode,omitempty"`
	NextTool        int                     `json:"nextTool,omitempty"`
	ToolTasks       []durable.TaskID        `json:"toolTasks,omitempty"`
	PostToolContext []string                `json:"postToolContext,omitempty"`
	Terminate       bool                    `json:"terminate,omitempty"`
	Handoff         *string                 `json:"handoff,omitempty"`
}

func (s *Session) prepare(ctx context.Context, task *durable.TaskContext) error {
	snapshot := task.Task()
	start, err := readGenerationStart(snapshot)
	if err != nil {
		return err
	}
	request := start.Request
	// Continued turns use a new generation. Earlier task formats have no
	// start snapshot and still prepare from the current configuration.
	if request.ID == "" || isContinuedPrepareCheckpoint(snapshot.Checkpoint) {
		s.mu.Lock()
		request = s.newRequest()
		s.mu.Unlock()
	} else {
		s.pinRecoveredTools(request)
	}
	if start.SystemPrompt != nil {
		s.mu.Lock()
		sessionCtx := s.sessionContext
		s.mu.Unlock()
		request.System = appendPromptSection(*start.SystemPrompt, sessionCtx)
	}

	var routedEntryIDs []string
	if hooks := s.currentHooks(); hooks != nil {
		sid, prompts, err := s.unroutedUserPrompts(ctx)
		if err != nil {
			s.releasePin()
			return err
		}
		if len(prompts) > 0 {
			var contexts []string
			for _, item := range prompts {
				text, err := s.runContextHook(ctx, "BeforePrompt", "", "", func(ctx context.Context) (string, error) {
					res, hookErr := hooks.BeforePrompt(ctx, BeforePromptEvent{
						SessionID: sid,
						EventID:   item.EntryID,
						Prompt:    item.Text,
						CWD:       s.cwd,
						TraceID:   s.TraceID(),
					})
					return res.AdditionalContext, hookErr
				})
				if err != nil {
					s.releasePin()
					return err
				}
				if text != "" {
					contexts = append(contexts, text)
				}
				routedEntryIDs = append(routedEntryIDs, item.EntryID)
			}
			request.PromptContext = strings.Join(contexts, "\n\n")
			if request.PromptContext != "" {
				request.PromptContextEntryID = prompts[len(prompts)-1].EntryID
			} else {
				request.PromptContextEntryID = ""
			}
			if s.testHook != nil {
				if err := s.testHook("prepare_after_before_prompt"); err != nil {
					s.releasePin()
					return err
				}
			}
		}
	}

	var aborted bool
	err = task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Aborted {
			aborted = true
			return s.finishTask(tx, &state, context.Canceled.Error())
		}
		if len(routedEntryIDs) > 0 {
			if state.RoutedUserEntries == nil {
				state.RoutedUserEntries = make(map[string]bool)
			}
			for _, id := range routedEntryIDs {
				state.RoutedUserEntries[id] = true
			}
			state.ActivePromptContext = request.PromptContext
			state.PromptContextEntryID = request.PromptContextEntryID
			if err := tx.PutDocument(stateDocument, state); err != nil {
				return err
			}
		} else if request.PromptContext == "" && state.ActivePromptContext != "" {
			// Inherit the active turn's prompt context across multi-step tool loops
			// (advance -> phasePrepare) so the cached message prefix stays identical.
			request.PromptContext = state.ActivePromptContext
			request.PromptContextEntryID = state.PromptContextEntryID
		}
		return tx.Checkpoint(phaseModel, request)
	})
	if err != nil {
		s.releasePin()
		return err
	}
	if aborted {
		s.notifyTurnEnd(task.Task().ID, "canceled", context.Canceled.Error())
	}
	return nil
}

func (s *Session) generate(ctx context.Context, task *durable.TaskContext) error {
	request, err := decodeRequestCheckpoint(task.Task())
	if err != nil {
		return err
	}
	state, err := s.readTaskState(ctx)
	if err != nil {
		return err
	}
	if aborted, err := s.abortIfCanceled(ctx, task, state); err != nil || aborted {
		return err
	}
	provider := s.pinRecoveredTools(request).provider
	if !request.providerAvailable(provider) {
		return s.failModel(ctx, task, errors.New("the model request's provider configuration is unavailable"))
	}
	modelRequest := s.buildModelRequest(ctx, request)
	if s.controls.AutoCompaction() && !request.PreflightDone && !request.OverflowRetried && s.autoCompaction.ShouldCompactForModel(modelRequest, provider) {
		return s.startModelCompaction(ctx, task, request, "threshold", s.autoCompaction.Retain(), nil)
	}
	if s.controls.AutoCompaction() && !request.PreflightDone && !request.OverflowRetried &&
		s.autoCompaction.BackgroundThresholdTokens > 0 &&
		agent.EstimateInputTokens(modelRequest) >= s.autoCompaction.BackgroundThresholdTokens {
		return s.startBackgroundCompaction(ctx, task, request)
	}
	if err := s.startAssistantProgress(ctx, task, request.ID); err != nil {
		return err
	}
	s.emit(agent.Event{Type: agent.EventTurnStart})
	s.emit(agent.Event{Type: agent.EventMessageStart, Message: &agent.Message{Role: "assistant"}})
	if err := ctx.Err(); err != nil {
		return err
	}
	var retryEnd agent.Event
	report := func(event agent.Event) {
		switch event.Type {
		case agent.EventAutoRetryEnd:
			retryEnd = event
			return
		case agent.EventAgentAttemptEnd, agent.EventAgentAttemptStart:
			s.setModelAttemptEnded(event.Type == agent.EventAgentAttemptEnd)
		}
		s.emit(event)
	}
	modelCtx := s.identityContext(ctx)
	reply, err := s.controls.Stream(modelCtx, provider, modelRequest, func(block agent.Block) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.appendAssistantProgress(ctx, task, request.ID, block); err != nil {
			return err
		}
		s.emit(agent.Event{Type: agent.EventMessageDelta, Block: &block})
		return ctx.Err()
	}, report)
	if err == nil && reply.StopReason == "deferred" {
		err = task.Commit(ctx, s.clearAssistantProgress)
		if err == nil {
			err = s.acceptDeferred(ctx, task, request, provider, reply.Deferred)
		}
		if retryEnd.Type != "" {
			s.emit(retryEnd)
		}
		return err
	}
	if err := ctx.Err(); err != nil {
		if retryEnd.Type != "" {
			s.endModelAttempt(err, false)
			s.emit(retryEnd)
		}
		return err
	}
	return s.completeModel(ctx, task, request, reply, err, retryEnd)
}

func (s *Session) completeModel(ctx context.Context, task *durable.TaskContext, request requestState, reply agent.Reply, err error, retryEnd agent.Event) error {
	finishRetry := func() {
		if retryEnd.Type != "" {
			s.emit(retryEnd)
			retryEnd = agent.Event{}
		}
	}
	defer finishRetry()
	var stopError error
	if err == nil && agent.ContextOverflowReason(reply.StopReason) {
		err = fmt.Errorf("%w: %s", agent.ErrContextOverflow, reply.StopReason)
	}
	if err == nil {
		switch reply.StopReason {
		case "error", "aborted", "cancelled", "canceled", "pending":
			stopError = fmt.Errorf("model stopped with reason %q", reply.StopReason)
		}
	}
	if retryEnd.Type != "" {
		reason := err
		if reason == nil {
			reason = stopError
		}
		if reason != nil {
			if retryEnd.Error == "" {
				retryEnd.Error = reason.Error()
			}
			s.endModelAttempt(reason, false)
			finishRetry()
		}
	}
	if s.controls.AutoCompaction() && agent.IsContextOverflow(err) && !request.OverflowRetried {
		if err := task.Commit(ctx, s.clearAssistantProgress); err != nil {
			return err
		}
		if err := s.startModelCompaction(ctx, task, request, "overflow", 1, err); err != nil {
			return err
		}
		s.endModelAttempt(err, false)
		return nil
	}
	if request.OverflowRetried && agent.IsContextOverflow(err) {
		s.endModelAttempt(err, false)
		s.emit(transcript.OverflowRecoveryFailed(err))
	}
	if err != nil {
		return s.failModel(ctx, task, fmt.Errorf("stream assistant response: %w", err))
	}
	if stopError != nil {
		return s.failModel(ctx, task, stopError)
	}
	calls, err := agent.PrepareToolCalls(&reply)
	if err != nil {
		return s.failModel(ctx, task, err)
	}
	entry := transcript.MessageEntry(agent.Message{Role: "assistant", Content: reply.Content})
	entry.StopReason, entry.Usage = reply.StopReason, &reply.Usage
	entry.ModelUsage = []agent.ModelUsage{reply.AccountedUsage(request.Model)}
	turn := turnState{Request: request, StopReason: reply.StopReason, Usage: reply.Usage, Calls: calls}
	next := phaseAdvance
	if len(calls) > 0 {
		// Requests checkpointed before batch scheduling keep their serial policy.
		turn.ToolMode = agent.ToolExecutionSequential
		if request.ToolExecution != "" {
			turn.ToolMode = agent.ToolBatchMode(request.ToolExecution, calls, request.toolMode)
		}
		next = phaseTools
	}
	if err := task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if err := appendEntry(tx, &state, &entry); err != nil {
			return err
		}
		turn.AssistantIndex = state.Count
		if err := s.startToolRoundProgress(tx, turn); err != nil {
			return err
		}
		if turn.hasResumableTools() {
			return waitToolTasks(tx, &turn)
		}
		return tx.Checkpoint(next, turn)
	}); err != nil {
		return err
	}
	s.publishMessage(entry, false)
	return nil
}

func (s *Session) failModel(ctx context.Context, task *durable.TaskContext, reason error) error {
	s.mu.Lock()
	ended := s.active.modelAttemptEnded
	s.mu.Unlock()
	if !ended {
		s.emit(agent.Event{Type: agent.EventTurnEnd, Error: reason.Error()})
	}
	status := "failed"
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Aborted && reason.Error() == context.Canceled.Error() {
			status = "canceled"
		}
		return s.finishTask(tx, &state, reason.Error())
	})
	if err == nil {
		s.notifyTurnEnd(task.Task().ID, status, reason.Error())
	}
	return err
}

func (s *Session) setModelAttemptEnded(ended bool) (wasEnded bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	wasEnded = s.active.modelAttemptEnded
	s.active.modelAttemptEnded = ended
	return wasEnded
}

func (s *Session) endModelAttempt(reason error, willRetry bool) {
	if !s.setModelAttemptEnded(true) {
		s.emit(agent.Event{Type: agent.EventTurnEnd, Error: reason.Error()})
		s.emit(agent.Event{Type: agent.EventAgentAttemptEnd, Error: reason.Error(), WillRetry: willRetry})
	}
}

func (s *Session) runTool(ctx context.Context, task *durable.TaskContext) error {
	turn, err := decodeTurnCheckpoint(task.Task(), "tool checkpoint")
	if err != nil {
		return err
	}
	if turn.NextTool < 0 || turn.NextTool >= len(turn.Calls) {
		return errors.New("tool checkpoint has no pending tool call")
	}
	state, err := s.readTaskState(ctx)
	if err != nil {
		return err
	}
	toolCtx, settle := s.toolContext(ctx, state.Aborted)
	defer settle()
	pin := s.pinRecoveredTools(turn.Request)
	first := turn.NextTool
	count := 1
	// Older tool checkpoints have only NextTool. Keep their remaining calls
	// serial and use their original indexes as journal keys.
	if turn.ToolMode == agent.ToolExecutionParallel {
		count = len(turn.Calls) - first
	}
	entries := make([]transcript.Entry, count)
	metas := make([]toolExecMeta, count)
	type toolBatchItem struct {
		entry transcript.Entry
		meta  toolExecMeta
	}
	err = task.ToolGroup(func(group *durable.ToolGroup) error {
		return agent.RunToolBatch(turn.ToolMode, count, func(i int) {
			block := turn.Calls[first+i].Block
			s.emit(agent.Event{Type: agent.EventToolExecutionStart, ToolCallID: block.ID, ToolName: block.Name, Block: &block})
		}, func(i int) (toolBatchItem, error) {
			index := first + i
			message, meta, err := s.executeTool(toolCtx, task.Task().ID, group, pin, turn, index, index)
			if err != nil {
				return toolBatchItem{}, err
			}
			entry := transcript.MessageEntry(message)
			entry.ID = fmt.Sprintf("%s-tool-%d", turn.Request.ID, index)
			s.emit(entry.ToolEndEvent(turn.Calls[index].Block.Name))
			return toolBatchItem{entry: entry, meta: meta}, nil
		}, func(i int, item toolBatchItem) error {
			entries[i] = item.entry
			metas[i] = item.meta
			return nil
		})
	})
	if err != nil {
		return err
	}
	var batchContexts []string
	if s.currentHooks() != nil {
		postItems := make([]postToolItem, 0, count)
		for i := 0; i < count; i++ {
			index := first + i
			call := turn.Calls[index]
			effArgs := metas[i].EffectiveArgs
			if len(effArgs) == 0 {
				effArgs = toolArguments(call)
			}
			var aliases []string
			if binding, ok := pin.bindings[call.Block.Name]; ok {
				aliases, _ = resolveHookTargetAliases(binding.tool, effArgs)
			}
			postItems = append(postItems, postToolItem{
				EventID:       entries[i].ID,
				CallID:        call.Block.ID,
				ToolName:      call.Block.Name,
				ToolAliases:   aliases,
				EffectiveArgs: effArgs,
				Message:       *entries[i].Message,
				Skip:          metas[i].Skipped || metas[i].PreToolDenied,
			})
		}
		batchContexts, err = s.runPostToolHooks(ctx, postItems)
		if err != nil {
			return err
		}
	}
	allContexts := append(slices.Clone(turn.PostToolContext), batchContexts...)
	turn.NextTool += count
	next := phaseAdvance
	if turn.NextTool < len(turn.Calls) {
		next = phaseTools
		turn.PostToolContext = allContexts
	} else {
		turn.PostToolContext = nil
	}
	var contextEntry *transcript.Entry
	if err := task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if toolCtx.Err() != nil {
			state.Aborted = true
		}
		for i := range entries {
			if err := s.setToolProgressStatus(tx, turn.Request.ID, first+i, ToolDone); err != nil {
				return err
			}
			entries[i].ParentID = state.head()
			entries[i].Time = time.Now().UTC()
			if err := appendEntry(tx, &state, &entries[i]); err != nil {
				return err
			}
		}
		if next == phaseAdvance {
			if len(allContexts) > 0 {
				ctxEntry := transcript.MessageEntry(textMessage("custom", strings.Join(allContexts, "\n\n")))
				ctxEntry.ID = fmt.Sprintf("%s-post-tool-context", turn.Request.ID)
				ctxEntry.ParentID = state.head()
				ctxEntry.Time = time.Now().UTC()
				if err := appendEntry(tx, &state, &ctxEntry); err != nil {
					return err
				}
				contextEntry = &ctxEntry
			}
			if err := s.clearToolRoundProgress(tx, turn.Request.ID); err != nil {
				return err
			}
		}
		return tx.Checkpoint(next, turn)
	}); err != nil {
		return err
	}
	for _, entry := range entries {
		s.publishMessage(entry, false)
	}
	if contextEntry != nil {
		s.publishMessage(*contextEntry, false)
	}
	return nil
}

func (s *Session) advance(ctx context.Context, task *durable.TaskContext) error {
	turn, err := decodeTurnCheckpoint(task.Task(), "turn checkpoint")
	if err != nil {
		return err
	}
	s.releasePin()
	s.mu.Lock()
	assistant := s.entries[turn.AssistantIndex-1]
	s.mu.Unlock()
	s.emit(agent.Event{
		Type: agent.EventTurnEnd, EntryID: assistant.ID, Message: assistant.Message,
		StopReason: turn.StopReason, Usage: &turn.Usage,
	})

	var entries []transcript.Entry
	var handoff *transcript.Entry
	var placements []compactionPlacement
	var finishedStatus string
	var finishedErr string
	err = task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if state.Aborted {
			finishedStatus = "canceled"
			finishedErr = context.Canceled.Error()
			return s.finishTask(tx, &state, context.Canceled.Error())
		}
		if turn.Handoff != nil {
			entry, err := appendHandoff(tx, &state, *turn.Handoff, s.rt.Now())
			if err != nil {
				return err
			}
			handoff = &entry
		}
		if len(state.CompactionWrites) > 0 {
			placements, err = s.placeCompactionWrites(ctx, tx, &state, handoff)
			if err != nil {
				return err
			}
		}
		steering, followUp := s.controls.QueueModes()
		var inputs []agent.Message
		switch {
		case len(state.Steer) > 0:
			inputs = takeQueuedMessages(&state.Steer, steering)
		case len(turn.Calls) > 0 && !turn.Terminate:
			return tx.Checkpoint(phasePrepare, true)
		case len(state.FollowUp) > 0:
			inputs = takeQueuedMessages(&state.FollowUp, followUp)
		default:
			finishedStatus = "completed"
			return s.finishTask(tx, &state, "")
		}
		for _, input := range inputs {
			entry := transcript.MessageEntry(input)
			if err := appendEntry(tx, &state, &entry); err != nil {
				return err
			}
			entries = append(entries, entry)
		}
		return tx.Checkpoint(phasePrepare, true)
	})
	if err == nil {
		if handoff != nil {
			s.publishHandoff(*handoff)
		}
		s.publishCompactionPlacements(placements)
		for _, entry := range entries {
			s.publishMessage(entry, true)
		}
		if finishedStatus != "" {
			s.notifyTurnEnd(task.Task().ID, finishedStatus, finishedErr)
		}
	}
	return err
}

func providerVersion(provider agent.Provider) string {
	if versioned, ok := providercap.Find[interface{ DurableProviderVersion() string }](provider); ok {
		return versioned.DurableProviderVersion()
	}
	return ""
}

type generationStart struct {
	Request requestState `json:"request"`
	// Older submissions stored a separate override for the first request.
	SystemPrompt *string `json:"systemPrompt,omitempty"`
}

func (s *Session) newRequest() requestState {
	return s.newRequestWithID(rand.Text())
}

// buildRequestWithID constructs a request snapshot and candidate pin under mu
// without installing s.pin yet (so callers can check dedup/ErrBusy first).
func (s *Session) buildRequestWithID(id string) (requestState, *pinnedTools) {
	system := appendPromptSection(s.system, s.sessionContext)
	request := requestState{
		ID: id, Model: s.model, System: system, Tools: s.specs,
		ToolExecution:     s.controls.ToolExecution(),
		ProviderVersion:   providerVersion(s.provider),
		ProviderPinned:    true,
		ModelRouteVersion: providercap.ModelRouteVersion(s.provider, s.model),
	}
	pin := &pinnedTools{requestID: request.ID, provider: s.provider, bindings: s.catalog, done: make(chan struct{})}
	return request, pin
}

func (s *Session) newRequestWithID(id string) requestState {
	// Called under mu to pin the current provider and tools.
	request, pin := s.buildRequestWithID(id)
	if s.pin != nil {
		close(s.pin.done)
	}
	s.pin = pin
	return request
}

func readGenerationStart(task durable.Task) (generationStart, error) {
	var start generationStart
	if len(task.Input) > 0 {
		if err := json.Unmarshal(task.Input, &start); err != nil {
			return start, fmt.Errorf("decode generation start: %w", err)
		}
	}
	return start, nil
}
