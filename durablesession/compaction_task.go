package durablesession

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

type compactionInput struct {
	Reason            string `json:"reason"`
	Instructions      string `json:"instructions,omitempty"`
	KeepLast          int    `json:"keepLast"`
	Tail              string `json:"tail"`
	Model             string `json:"model"`
	RequestID         string `json:"requestId"`
	ProviderVersion   string `json:"providerVersion,omitempty"`
	ModelRouteVersion string `json:"modelRouteVersion,omitempty"`
	ProviderPinned    bool   `json:"providerPinned,omitempty"`
}

type summaryRequest struct {
	FirstKept string    `json:"firstKept"`
	Attempt   int       `json:"attempt,omitempty"`
	Until     time.Time `json:"until,omitzero"`
	Failure   string    `json:"failure,omitempty"`
}

type compactionResult struct {
	EntryID string `json:"entryId,omitempty"`
	// SubmissionID is the inbox write submission (submissions.id), not the
	// compaction task id; the two sequences are unrelated.
	SubmissionID int64 `json:"submissionId,omitempty"`
}

func (s *Session) registerCompaction() error {
	return s.rt.Register(durable.TaskDefinition{
		Kind: compactionKind, Version: compactionV1, InitialPhase: phaseSelect,
		Phases: map[string]durable.PhaseFunc{
			phaseSelect: s.routePhase((*Session).compactTask), phaseSummarize: s.routePhase((*Session).compactTask),
			phaseSummaryRetry: s.routePhase((*Session).resumeSummaryRetry),
		},
		Abort: s.routePhase((*Session).abortCompaction),
	})
}

func newCompactionInput(
	ctx context.Context, request requestState, tail string, keepLast int,
) compactionInput {
	reason, instructions := transcript.CompactionOptions(ctx)
	return compactionInput{
		Reason: reason, Instructions: instructions, KeepLast: keepLast, Tail: tail,
		Model: request.Model, RequestID: request.ID,
		ProviderVersion: request.ProviderVersion, ProviderPinned: request.ProviderPinned,
		ModelRouteVersion: request.ModelRouteVersion,
	}
}

func (input compactionInput) submission(key string) durable.Submission {
	return durable.Submission{Key: key, Kind: compactionKind, Version: compactionV1, Input: input}
}

func (s *Session) compactTask(ctx context.Context, task *durable.TaskContext) error {
	snapshot := task.Task()
	var input compactionInput
	if err := json.Unmarshal(snapshot.Input, &input); err != nil {
		return fmt.Errorf("decode compaction input: %w", err)
	}
	// The owner holds transcript admission while compaction selects and places
	// its summary. The saved tail also fences placement against a stale branch.
	if !snapshot.Background && s.Head() != input.Tail {
		return s.settleCompaction(ctx, task, input, nil, transcript.ErrStoreConflict, agent.Usage{})
	}
	request := requestState{ID: input.RequestID, Model: input.Model, ModelRouteVersion: input.ModelRouteVersion}
	if snapshot.Owner != 0 {
		parent, err := task.GetTask(ctx, snapshot.Owner)
		if err != nil {
			return err
		}
		if parent.Kind != generationKind || parent.Phase != phaseCompaction {
			return errors.New("compaction requires a waiting generation")
		}
		wait, err := decodeCompactionWaitCheckpoint(parent)
		if err != nil {
			return err
		}
		// Rebuild the generation's entire provider and tool pin after reopen.
		request = wait.Request
	}
	var provider agent.Provider
	if snapshot.Background {
		var release func()
		provider, release = s.acquireBackgroundProvider()
		defer release()
	} else {
		provider = s.pinRecoveredTools(request).provider
	}
	end := agent.Event{Type: agent.EventCompactionEnd, Reason: input.Reason, Background: snapshot.Background}
	var unavailable error
	switch {
	case request.ModelRouteVersion != "" && !request.providerAvailable(provider):
		unavailable = errors.New("the compaction request's model route is unavailable")
	case (input.ProviderPinned || input.ProviderVersion != "") && providerVersion(provider) != input.ProviderVersion:
		unavailable = errors.New("the compaction request's provider configuration is unavailable")
	}
	if unavailable != nil {
		if err := s.settleCompaction(ctx, task, input, nil, unavailable, agent.Usage{}); err != nil {
			return err
		}
		if snapshot.Background {
			end.Error = unavailable.Error()
			s.emitCompactionEvent(end)
		}
		return nil
	}

	attempt := &compactionAttempt{Provider: provider, task: task}
	if snapshot.Phase == phaseSummarize {
		req, err := decodeSummaryCheckpoint(snapshot, "compaction range")
		if err != nil {
			return err
		}
		req.Attempt = max(req.Attempt, 1)
		attempt.request = &req
		if !snapshot.Background {
			s.compactionStarted(snapshot.ID, agent.Event{Type: agent.EventCompactionStart, Reason: input.Reason})
		}
		if attempt.request.Attempt > 1 {
			s.emitCompactionEvent(agent.Event{Type: agent.EventSummaryRetryAttemptStart, Background: snapshot.Background, Source: "compaction", Reason: input.Reason, Attempt: attempt.request.Attempt})
		}
	}

	s.mu.Lock()
	entries := slices.Clone(s.entries)
	s.mu.Unlock()
	if snapshot.Background {
		tail := slices.IndexFunc(entries, func(entry transcript.Entry) bool { return entry.ID == input.Tail })
		if tail < 0 {
			return s.settleCompaction(ctx, task, input, nil, transcript.ErrStoreConflict, agent.Usage{})
		}
		entries = entries[:tail+1]
	}
	tree, err := transcript.NewTree(ctx, entries)
	if err != nil {
		return err
	}
	plan, err := transcript.PlanCompaction(tree.Context(), input.KeepLast)
	var entry transcript.Entry
	if err == nil {
		start := agent.Event{Type: agent.EventCompactionStart, Reason: input.Reason, Background: snapshot.Background}
		if !snapshot.Background {
			s.compactionStarted(snapshot.ID, start)
		} else if snapshot.Phase == phaseSelect {
			s.emitCompactionEvent(start)
		}
		ctx = transcript.WithCompactionReason(transcript.WithCompactionInstructions(ctx, input.Instructions), input.Reason)
		ev := trace.Event{}
		if attempt.request != nil {
			ev.Attempt = attempt.request.Attempt
		}
		ctx = s.observeStep(s.identityContext(ctx), snapshot.ID, ev)
		entry, err = transcript.BuildCompaction(ctx, plan, input.Model, attempt.Stream, attempt.checkpointRange)
	}
	if errors.Is(err, errCompactionSelected) {
		return nil
	}
	if attempt.commitErr != nil {
		return attempt.commitErr
	}
	if err == nil {
		entry.ID, entry.Time, entry.ParentID = rand.Text(), time.Now().UTC(), tree.Head()
		err = tree.ValidateAppend(entry)
	}
	if err == nil {
		if err := s.settleCompaction(ctx, task, input, &entry, nil, attempt.usage); err != nil {
			return err
		}
		if !snapshot.Background {
			tree.AppendValidated(entry)
			messages := tree.Messages()
			s.mu.Lock()
			s.entries = append(s.entries, entry)
			s.messages = messages
			s.mu.Unlock()
			message := entry.Compaction.Message()
			end.EntryID, end.StopReason, end.Usage, end.Message = entry.ID, entry.StopReason, entry.Usage, &message
			end.WillRetry = input.Reason == "overflow"
			end.FirstKeptEntryID = plan.FirstKeptID
			end.TokensBefore = plan.TokensBefore
			end.EstimatedTokensAfter = agent.EstimateInputTokens(agent.Request{Messages: messages})
		}
	} else {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt.request != nil {
			delay, retry := s.controls.ModelRetryDelay(attempt.request.Attempt, err)
			if retry {
				return s.scheduleSummaryRetry(ctx, task, input, attempt, err, delay)
			}
		}
		if commitErr := s.settleCompaction(ctx, task, input, nil, err, attempt.usage); commitErr != nil {
			return commitErr
		}
		end.Error = err.Error()
		end.Aborted = errors.Is(err, context.Canceled)
	}
	if attempt.request != nil && attempt.request.Attempt > 1 {
		event := agent.Event{Type: agent.EventSummaryRetryFinished, Background: snapshot.Background, Reason: input.Reason, Attempt: attempt.request.Attempt}
		if err != nil {
			event.Error = err.Error()
		}
		s.emitCompactionEvent(event)
	}
	if (snapshot.Owner != 0 || snapshot.Background && err != nil) && !errors.Is(err, transcript.ErrNothingToCompact) {
		s.emitCompactionEvent(end)
	}
	return nil
}

func (s *Session) abortCompaction(ctx context.Context, task *durable.TaskContext) error {
	snapshot := task.Task()
	var input compactionInput
	if err := json.Unmarshal(snapshot.Input, &input); err != nil {
		return err
	}
	if err := task.Commit(ctx, func(tx *durable.Tx) error { return tx.Abort(nil) }); err != nil {
		return err
	}
	if snapshot.Phase == phaseSummaryRetry {
		s.emitCompactionEvent(agent.Event{
			Type: agent.EventSummaryRetryFinished, Reason: input.Reason, Error: snapshot.CancelReason, Background: snapshot.Background, Aborted: true,
		})
	}
	s.mu.Lock()
	started := s.active != nil && s.active.compactionStarted == snapshot.ID
	s.mu.Unlock()
	// These checkpoints are written only after compaction_start. After reopen,
	// announce the saved attempt before reporting its cancellation.
	if !started && snapshot.Owner != 0 && (snapshot.Phase == phaseSummarize || snapshot.Phase == phaseSummaryRetry) {
		s.compactionStarted(snapshot.ID, agent.Event{Type: agent.EventCompactionStart, Reason: input.Reason})
		started = true
	}
	if snapshot.Owner != 0 && started || snapshot.Background && snapshot.Phase == phaseSummaryRetry {
		s.emitCompactionEvent(agent.Event{
			Type: agent.EventCompactionEnd, Reason: input.Reason, Error: snapshot.CancelReason, Background: snapshot.Background, Aborted: true,
		})
	}
	return nil
}

func (s *Session) compactionStarted(id durable.TaskID, event agent.Event) {
	s.mu.Lock()
	started := s.active != nil && s.active.compactionStarted == id
	if s.active != nil {
		s.active.compactionStarted = id
	}
	s.mu.Unlock()
	if !started {
		s.emit(event)
	}
}

func (s *Session) settleCompaction(
	ctx context.Context, task *durable.TaskContext, input compactionInput, entry *transcript.Entry, reason error, usage agent.Usage,
) error {
	snapshot := task.Task()
	if snapshot.Background {
		return s.settleBackgroundCompaction(ctx, task, input, entry, reason, usage)
	}
	owner := snapshot.Owner
	if owner == 0 {
		owner = snapshot.ID
	}
	return task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := s.readStateTx(tx)
		if err != nil {
			return err
		}
		if state.Active != owner || state.Aborted {
			return context.Canceled
		}
		if entry != nil && state.head() != input.Tail {
			return transcript.ErrStoreConflict
		}
		if err := s.recordCompactionUsage(tx, input.Model, usage); err != nil {
			return err
		}
		var result compactionResult
		if entry != nil {
			if err := s.appendEntryTx(tx, &state, entry); err != nil {
				return err
			}
			result.EntryID = entry.ID
		}
		if snapshot.Owner == 0 {
			if err := s.putStateTx(tx, state.idle()); err != nil {
				return err
			}
		}
		return completeCompaction(tx, result, reason)
	})
}

func completeCompaction(tx *durable.Tx, result compactionResult, reason error) error {
	if reason != nil && !errors.Is(reason, transcript.ErrNothingToCompact) {
		return tx.Fail(reason.Error(), nil)
	}
	return tx.Complete(result)
}

var errCompactionSelected = errors.New("compaction range checkpointed")

// The immutable tail and retention reproduce the cut on replay. Verify the
// saved boundary before any summary request can reach the model.
type compactionAttempt struct {
	agent.Provider
	task      *durable.TaskContext
	request   *summaryRequest
	commitErr error
	usage     agent.Usage
}

func (a *compactionAttempt) checkpointRange(ctx context.Context, firstKept string) error {
	if a.request != nil {
		if firstKept != a.request.FirstKept {
			return transcript.ErrStoreConflict
		}
		return nil
	}
	a.commitErr = a.task.Commit(ctx, func(tx *durable.Tx) error {
		return tx.Checkpoint(phaseSummarize, summaryRequest{FirstKept: firstKept, Attempt: 1})
	})
	if a.commitErr != nil {
		return a.commitErr
	}
	return errCompactionSelected
}
