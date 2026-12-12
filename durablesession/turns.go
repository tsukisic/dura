package durablesession

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
	"github.com/tsukisic/dura/transcript"
)

func hashTurnPrompt(prompt string) string {
	sum := sha256.Sum256([]byte(prompt))
	return hex.EncodeToString(sum[:])
}

func hashTurnMessage(msg agent.Message) (string, error) {
	raw, err := json.Marshal(msg)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// turnRecordOf projects a durable submission plus its answer entry into the
// stable TurnRecord shape external callers already depend on.
func turnRecordOf(sub durable.TurnSubmission, summary string) TurnRecord {
	return TurnRecord{
		GenerationID: sub.GenerationID,
		UserEntryID:  sub.UserEntryID,
		InputHash:    sub.InputHash,
		Status:       string(sub.Status),
		Summary:      summary,
		Error:        sub.Error,
	}
}

// ReadTurn reads one keyed turn and the conversation's active generation
// from the same committed snapshot.
func ReadTurn(ctx context.Context, path, convID, key string) (rec TurnRecord, active durable.TaskID, found bool, err error) {
	err = durable.ReadSubmissionSnapshot(ctx, path, convID, key, func(view durable.SubmissionSnapshot) error {
		state, err := transcriptState(view.Document)
		if err != nil {
			return err
		}
		active, found = state.Active, view.Found
		if !found {
			return nil
		}
		var summary string
		if view.Answer.ID != "" {
			entry, err := decodeEntry(view.Answer)
			if err != nil {
				return err
			}
			summary = assistantText(entry)
		}
		rec = turnRecordOf(view.Submission, summary)
		return nil
	})
	return rec, active, found, err
}

func turnOutcomeWithSummary(sub durable.TurnSubmission, summary string) TurnOutcome {
	return TurnOutcome{
		GenerationID: sub.GenerationID,
		UserEntryID:  sub.UserEntryID,
		Status:       string(sub.Status),
		Summary:      summary,
		Error:        sub.Error,
	}
}

// readTurnSubmission reads one submission and materializes its answer summary
// via a single indexed entry lookup.
func (s *Session) readTurnSubmission(ctx context.Context, turnKey string) (durable.TurnSubmission, string, bool, error) {
	var sub durable.TurnSubmission
	var summary string
	var found bool
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		stored, err := tx.SubmissionByKey(durable.RootConversationID, turnKey)
		if errors.Is(err, durable.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		sub = stored
		found = true
		summary, err = submissionSummaryTx(tx, stored)
		return err
	})
	return sub, summary, found, err
}

// PromptWithKey atomically admits or resumes a keyed user turn.
//
// In a single SQLite transaction it checks the durable submissions row for
// turnKey:
//   - If already recorded with a different prompt hash, returns durable.ErrConflict.
//   - If already terminal (completed/failed/canceled), immediately returns the stored
//     TurnOutcome with zero transcript appends and zero model calls.
//   - If already admitted and still running, resumes driving the original generation
//     without appending a duplicate user entry.
//   - Otherwise admits a deterministic generation (Key=turnKey, RequestID=turnKey+":req:0"),
//     appends exactly one user entry, records the submission, and drives it.
//
// Terminal outcomes ("completed", "failed", "canceled") are returned in TurnOutcome
// with a nil error; parked generations return durabletool.ErrSessionParked; context
// cancellation or storage/admission failures return a non-nil error.
func (s *Session) PromptWithKey(ctx context.Context, turnKey string, prompt string) (outcome TurnOutcome, retErr error) {
	outcome, _, err := s.promptKeyedMessage(ctx, turnKey, textMessage("user", prompt), hashTurnPrompt(prompt))
	return outcome, err
}

// PromptMessageWithKey atomically admits or resumes a keyed user turn while
// preserving all agent.Message content blocks (text, images, etc.) and
// recording an auditable TurnOutcome on the durable submissions row.
// Unlike PromptWithKey, failed or canceled outcomes return a non-nil error so
// supervised ACP and queue callers observe provider/cancellation failures.
func (s *Session) PromptMessageWithKey(ctx context.Context, turnKey string, msg agent.Message) error {
	if err := validatePrompt(msg); err != nil {
		return err
	}
	cloned := transcript.CloneMessage(msg)
	inputHash, err := hashTurnMessage(cloned)
	if err != nil {
		return err
	}
	outcome, driveErr, err := s.promptKeyedMessage(ctx, turnKey, cloned, inputHash)
	if err != nil {
		return err
	}
	return turnOutcomeError("turn", turnKey, outcome, driveErr)
}

func (s *Session) promptKeyedMessage(ctx context.Context, turnKey string, message agent.Message, inputHash string) (outcome TurnOutcome, driveErr error, retErr error) {
	turnKey = strings.TrimSpace(turnKey)
	if turnKey == "" {
		return TurnOutcome{}, nil, errors.New("durable session requires a non-empty turn key")
	}
	if strings.HasPrefix(turnKey, inboxKeyPrefix) {
		return TurnOutcome{}, nil, fmt.Errorf("%w: turn key %q uses the reserved inbox prefix", durable.ErrConflict, turnKey)
	}
	if err := validatePrompt(message); err != nil {
		return TurnOutcome{}, nil, err
	}
	message = transcript.CloneMessage(message)

	op, pending, err := s.begin(ctx, false)
	if err != nil {
		return TurnOutcome{}, nil, err
	}
	var end agent.Event
	defer func() {
		retErr = s.endOperation(op, end, retErr)
	}()

	if err := s.ensureSessionStartHook(op.ctx); err != nil {
		return TurnOutcome{}, nil, err
	}

	var (
		admittedID      durable.TaskID
		userEntryID     string
		existingOutcome *TurnOutcome
		newEntries      []transcript.Entry
		placements      []compactionPlacement
		admittedNew     bool
		cancelPending   bool
	)

	// Build candidate request and pin WITHOUT installing s.pin yet so dedup
	// lookups, conflicts, or ErrBusy never clobber an existing parked s.pin.
	s.mu.Lock()
	request, candidatePin := s.buildRequestWithID(turnKey + ":req:0")
	lastSelection := transcript.BranchModel(s.entries, s.head())
	s.mu.Unlock()

	userEntry := transcript.MessageEntry(message)
	userEntry.ID, userEntry.Time = turnKey+":user", s.rt.Now()
	if lastSelection != request.Model {
		userEntry.Model = request.Model
	}

	admit := func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		if sub, subErr := tx.SubmissionByKey(durable.RootConversationID, turnKey); subErr == nil {
			if sub.InputHash != inputHash {
				return fmt.Errorf("%w: turn key %q input mismatch", durable.ErrConflict, turnKey)
			}
			outcome, err := replayTurnSubmissionTx(tx, state, sub)
			if err != nil {
				return err
			}
			if outcome != nil {
				existingOutcome = outcome
				return nil
			}
			admittedID, userEntryID = sub.GenerationID, sub.UserEntryID
			s.cacheAdmittedTx(tx, state, nil, nil)
			return nil
		} else if !errors.Is(subErr, durable.ErrNotFound) {
			return subErr
		}
		if state.Active != 0 {
			if !cancelPending && state.Active == pending {
				task, err := tx.GetTask(pending)
				if err != nil {
					return err
				}
				if task.Kind == generationKind && isSessionAbortCancel(state, task) {
					cancelPending = true
					return nil
				}
			}
			return sdk.ErrBusy
		}
		newEntries = append(incompleteToolResults(s.Messages()), userEntry)
		admitted, placed, err := s.admitRootTurnTx(op.ctx, tx, &state, boundaryAdmitInput, admission{
			submission: durable.TurnSubmission{ConversationID: durable.RootConversationID, TurnKey: turnKey, InputHash: inputHash},
			start:      generationStart{Request: request}, entries: newEntries,
			traceID: agent.IdentityFromContext(ctx).TraceID,
		})
		if err != nil {
			return err
		}
		admittedID, userEntryID, placements, admittedNew = admitted.GenerationID, admitted.UserEntryID, placed, true
		return nil
	}
	if err := s.rt.Transaction(op.ctx, admit); err != nil {
		return TurnOutcome{}, nil, err
	}
	if cancelPending {
		settledEnd := agent.Event{Type: agent.EventAgentEnd}
		s.emit(agent.Event{Type: agent.EventAgentStart})
		settleErr := s.drive(op, pending)
		s.mu.Lock()
		abortedDuringRun := op.aborted
		s.mu.Unlock()
		if settleErr != nil {
			if abortedDuringRun || op.life.Err() != nil || !isPlainCanceledErr(settleErr) {
				end = settledEnd
				return TurnOutcome{}, settleErr, settleErr
			}
			settledEnd.Error = settleErr.Error()
		}
		s.emit(settledEnd)
		if err := s.rt.Transaction(op.ctx, admit); err != nil {
			return TurnOutcome{}, nil, err
		}
	}

	if existingOutcome != nil {
		op.skipIdleFlush = true
		s.retireProjection(existingOutcome.GenerationID)
		return *existingOutcome, nil, nil
	}
	if admittedNew && pending != 0 {
		s.retireProjection(pending)
	}
	s.startAdmittedTurn(admittedID, admittedNew, candidatePin, placements, newEntries, true, &end)

	driveErr = s.drive(op, admittedID)
	if errors.Is(driveErr, durabletool.ErrSessionParked) {
		return TurnOutcome{
			GenerationID: admittedID,
			UserEntryID:  userEntryID,
			Status:       "parked",
		}, driveErr, driveErr
	}
	if op.life.Err() != nil {
		return TurnOutcome{}, driveErr, driveErr
	}

	// Read back the committed terminal submission from SQLite.
	sub, summary, found, readErr := s.readTurnSubmission(op.life, turnKey)
	if readErr != nil {
		return TurnOutcome{}, driveErr, errors.Join(driveErr, readErr)
	}
	if found && sub.Status.Terminal() {
		return turnOutcomeWithSummary(sub, summary), driveErr, nil
	}
	if driveErr != nil {
		return TurnOutcome{}, driveErr, driveErr
	}
	return TurnOutcome{}, nil, fmt.Errorf("durablesession: generation %d has no terminal submission", admittedID)
}

// RetryFailedTurn preserves the original failed turn record and any committed
// tool receipts while submitting a real next generation attempt under
// nextAttemptKey against the preserved original user message in the transcript.
func (s *Session) RetryFailedTurn(ctx context.Context, baseTurnKey, nextAttemptKey string) (retErr error) {
	baseTurnKey = strings.TrimSpace(baseTurnKey)
	nextAttemptKey = strings.TrimSpace(nextAttemptKey)
	if baseTurnKey == "" || nextAttemptKey == "" {
		return errors.New("durable session retry requires non-empty baseTurnKey and nextAttemptKey")
	}
	if strings.HasPrefix(nextAttemptKey, inboxKeyPrefix) {
		return fmt.Errorf("%w: retry key %q uses the reserved inbox prefix", durable.ErrConflict, nextAttemptKey)
	}
	if baseTurnKey == nextAttemptKey {
		return fmt.Errorf("%w: nextAttemptKey must differ from baseTurnKey %q", durable.ErrConflict, baseTurnKey)
	}

	op, _, err := s.begin(ctx, false)
	if err != nil {
		return err
	}
	var end agent.Event
	defer func() {
		retErr = s.endOperation(op, end, retErr)
	}()

	if err := s.ensureSessionStartHook(op.ctx); err != nil {
		return err
	}

	var (
		admittedID      durable.TaskID
		existingOutcome *TurnOutcome
		newEntries      []transcript.Entry
		placements      []compactionPlacement
		admittedNew     bool
	)

	s.mu.Lock()
	request, candidatePin := s.buildRequestWithID(nextAttemptKey + ":req:0")
	s.mu.Unlock()

	txErr := s.rt.Transaction(op.ctx, func(tx *durable.Tx) error {
		state, err := readState(tx)
		if err != nil {
			return err
		}
		baseRec, err := tx.SubmissionByKey(durable.RootConversationID, baseTurnKey)
		if errors.Is(err, durable.ErrNotFound) {
			return fmt.Errorf("%w: base turn %q", durable.ErrNotFound, baseTurnKey)
		}
		if err != nil {
			return err
		}

		if baseRec.Status != durable.SubmissionFailed {
			return fmt.Errorf("durable session: base turn %q is in status %q, not failed", baseTurnKey, baseRec.Status)
		}

		if err := validateSubmissionReplay(tx, state, baseRec); err != nil {
			return err
		}

		if baseRec.UserEntryID == "" {
			return fmt.Errorf("durable session: base turn %q has no original user entry", baseTurnKey)
		}

		// Verify the original user message entry exists in the transcript via point lookup.
		userRecord, err := tx.EntryByID(durable.RootConversationID, baseRec.UserEntryID)
		if errors.Is(err, durable.ErrNotFound) {
			return fmt.Errorf("durable session: original user entry %q for turn %q not found", baseRec.UserEntryID, baseTurnKey)
		}
		if err != nil {
			return err
		}
		userEntry, err := decodeEntry(userRecord)
		if err != nil {
			return err
		}
		if userEntry.Message == nil || userEntry.Message.Role != "user" {
			return fmt.Errorf("durable session: original user entry %q for turn %q not found", baseRec.UserEntryID, baseTurnKey)
		}

		// Idempotent replay of an already-admitted retry attempt.
		if nextRec, nextErr := tx.SubmissionByKey(durable.RootConversationID, nextAttemptKey); nextErr == nil {
			if nextRec.UserEntryID != baseRec.UserEntryID || nextRec.InputHash != baseRec.InputHash {
				return fmt.Errorf("%w: retry key %q belongs to a different input", durable.ErrConflict, nextAttemptKey)
			}
			outcome, err := replayTurnSubmissionTx(tx, state, nextRec)
			if err != nil {
				return err
			}
			if outcome != nil {
				existingOutcome = outcome
				return nil
			}
			admittedID = nextRec.GenerationID
			s.cacheAdmittedTx(tx, state, nil, nil)
			return nil
		} else if !errors.Is(nextErr, durable.ErrNotFound) {
			return nextErr
		}

		if state.Active != 0 {
			return sdk.ErrBusy
		}
		res, err := placeInbox(op.ctx, tx, durable.RootConversationID, &state, inboxOptions{Boundary: boundaryAdmitRetry})
		if err != nil {
			return err
		}
		retryCtx, err := validateRetryContextTx(op.ctx, tx, baseRec)
		if err != nil {
			return err
		}
		incomplete := retryCtx.Incomplete
		// The base turn was already routed before it failed, so BeforePrompt will
		// not run again: replay the retained injection against the same anchor.
		attemptReq := request
		attemptReq.PromptContext, attemptReq.PromptContextEntryID = retryCtx.retained(state)
		routed, err := tx.UserEntryRouted(durable.RootConversationID, baseRec.UserEntryID)
		if err != nil {
			return err
		}
		admitted, err := s.admitSubmission(tx, &state, admission{
			submission: durable.TurnSubmission{
				ConversationID: durable.RootConversationID, TurnKey: nextAttemptKey,
				Kind: durable.SubmissionKindContinue, SourceEntryID: baseRec.UserEntryID,
				InputHash: baseRec.InputHash, UserEntryID: baseRec.UserEntryID, Routed: routed,
			},
			start: generationStart{Request: attemptReq}, entries: incomplete,
			traceID: agent.IdentityFromContext(ctx).TraceID,
		})
		if err != nil {
			return err
		}
		s.cacheAdmittedTx(tx, state, res.Placements, incomplete)
		admittedID, newEntries, placements, admittedNew = admitted.GenerationID, incomplete, res.Placements, true
		return nil
	})
	if txErr != nil {
		return txErr
	}

	if existingOutcome != nil {
		op.skipIdleFlush = true
		s.retireProjection(existingOutcome.GenerationID)
		return turnOutcomeError("retry", nextAttemptKey, *existingOutcome, nil)
	}
	s.startAdmittedTurn(admittedID, admittedNew, candidatePin, placements, newEntries, false, &end)

	driveErr := s.drive(op, admittedID)
	if driveErr != nil {
		return driveErr
	}
	if op.life.Err() != nil {
		return op.life.Err()
	}
	sub, summary, found, readErr := s.readTurnSubmission(op.life, nextAttemptKey)
	if readErr != nil {
		return readErr
	}
	if found && sub.Status.Terminal() {
		return turnOutcomeError("retry", nextAttemptKey, turnOutcomeWithSummary(sub, summary), nil)
	}
	return fmt.Errorf("durablesession: generation %d has no terminal submission", admittedID)
}

// retryContext is the validated transcript context a retry attempt may reopen.
type retryContext struct {
	Incomplete []transcript.Entry
	// AllowedUsers and ActiveUsers hold the user entries this attempt may anchor
	// to; the retained BeforePrompt injection is only reusable while its entry
	// is still an allowed, non-summary user entry in the active context.
	AllowedUsers map[string]bool
	ActiveUsers  map[string]bool
}

// retained returns the failed generation's BeforePrompt injection when its
// anchor is still part of this retry, otherwise it returns empty values.
func (rc retryContext) retained(state persistedState) (string, string) {
	entryID := state.RetainedPromptContextEntryID
	if state.RetainedPromptContext == "" || entryID == "" || !rc.AllowedUsers[entryID] || !rc.ActiveUsers[entryID] {
		return "", ""
	}
	return state.RetainedPromptContext, entryID
}

func validateRetryContextTx(ctx context.Context, tx *durable.Tx, baseRec durable.TurnSubmission) (retryContext, error) {
	entries, _, err := readConversationTranscriptTx(tx, durable.RootConversationID)
	if err != nil {
		return retryContext{}, err
	}
	tree, err := transcript.NewTree(ctx, entries)
	if err != nil {
		return retryContext{}, err
	}
	activeContext := tree.Context()
	anchorIdx := slices.IndexFunc(activeContext, func(item transcript.ContextMessage) bool {
		return !item.Summary && item.EntryID == baseRec.UserEntryID
	})
	if anchorIdx < 0 {
		return retryContext{}, fmt.Errorf("%w: original user entry %q for turn %q is no longer in the active context",
			durable.ErrConflict, baseRec.UserEntryID, baseRec.TurnKey)
	}
	subs, err := tx.Submissions(durable.RootConversationID)
	if err != nil {
		return retryContext{}, err
	}
	// A finished attempt already answered this user entry; admitting another
	// retry key for it would duplicate the turn instead of replaying it.
	for _, sub := range subs {
		if sub.IsPrimary && sub.Status == durable.SubmissionCompleted &&
			(sub.SourceEntryID == baseRec.UserEntryID || sub.UserEntryID == baseRec.UserEntryID) {
			return retryContext{}, fmt.Errorf("%w: turn %q already succeeded in attempt %q",
				durable.ErrConflict, baseRec.TurnKey, sub.TurnKey)
		}
	}
	relatedGens := make(map[durable.TaskID]bool)
	if baseRec.GenerationID != 0 {
		relatedGens[baseRec.GenerationID] = true
	}
	for _, sub := range subs {
		if sub.GenerationID != 0 && (sub.SourceEntryID == baseRec.UserEntryID || sub.UserEntryID == baseRec.UserEntryID) {
			relatedGens[sub.GenerationID] = true
		}
	}
	allowedUsers := map[string]bool{baseRec.UserEntryID: true}
	for _, sub := range subs {
		if sub.GenerationID != 0 && relatedGens[sub.GenerationID] {
			if sub.UserEntryID != "" {
				allowedUsers[sub.UserEntryID] = true
			}
			if sub.PlacedEntryID != "" {
				allowedUsers[sub.PlacedEntryID] = true
			}
		}
	}
	activeUsers := make(map[string]bool, len(activeContext))
	for _, item := range activeContext {
		if item.Summary || item.Message.Role != "user" {
			continue
		}
		activeUsers[item.EntryID] = true
	}
	for _, item := range activeContext[anchorIdx+1:] {
		if item.Summary || item.Message.Role != "user" {
			continue
		}
		if !allowedUsers[item.EntryID] {
			return retryContext{}, fmt.Errorf("%w: turn %q was superseded by a later user turn %q",
				durable.ErrConflict, baseRec.TurnKey, item.EntryID)
		}
	}
	return retryContext{Incomplete: incompleteToolResults(tree.Messages()), AllowedUsers: allowedUsers, ActiveUsers: activeUsers}, nil
}

// ConversationSummary is a read-only decoded view of the persisted
// dura.conversation document and native submissions extracted from a
// durable.RawInspection.
type ConversationSummary struct {
	Active    durable.TaskID
	SessionID string
	TraceID   string
	NextModel string
	Count     int
	Head      string
	Aborted   bool
	Turns     map[string]TurnRecord
}

// ParseRawConversation decodes dura.conversation and the root conversation's
// submissions from a durable.RawInspection without opening SQLite again.
func ParseRawConversation(raw durable.RawInspection) (ConversationSummary, error) {
	state, found, err := readRawState(raw)
	if err != nil || !found {
		return ConversationSummary{}, err
	}
	summary := ConversationSummary{
		Active:    state.Active,
		SessionID: state.SessionID,
		TraceID:   state.TraceID,
		NextModel: state.NextModel,
		Count:     state.Count,
		Head:      state.head(),
		Aborted:   state.Aborted,
	}
	submissions := slices.DeleteFunc(raw.ConversationSubmissions(durable.RootConversationID), func(sub durable.TurnSubmission) bool {
		return !sub.IsPrimary
	})
	if len(submissions) == 0 {
		return summary, nil
	}
	entries, err := decodeEntries(raw.ConversationEntries(durable.RootConversationID))
	if err != nil {
		return ConversationSummary{}, err
	}
	entriesByID := indexEntriesByID(entries)
	summary.Turns = make(map[string]TurnRecord, len(submissions))
	for _, sub := range submissions {
		summary.Turns[sub.TurnKey] = turnRecordOf(sub, submissionSummary(entriesByID, sub))
	}
	return summary, nil
}

func readRawState(raw durable.RawInspection) (persistedState, bool, error) {
	var state persistedState
	doc, found := raw.Document(stateDocument.Key)
	if !found {
		return state, false, nil
	}
	err := json.Unmarshal(doc.Value, &state)
	return state, true, err
}

// ReadGenerationStateFromRaw reads the root conversation's active generation
// and abort flag without decoding the transcript.
func ReadGenerationStateFromRaw(raw durable.RawInspection) (durable.TaskID, bool, error) {
	state, _, err := readRawState(raw)
	return state.Active, state.Aborted, err
}

// ReadSavedModelFromRaw extracts the authoritative model selector from a
// durable.RawInspection (NextModel -> active branch model -> pending task model).
func ReadSavedModelFromRaw(raw durable.RawInspection) string {
	conv, _, err := readRawState(raw)
	if err != nil {
		return ""
	}
	if strings.TrimSpace(conv.NextModel) != "" {
		return strings.TrimSpace(conv.NextModel)
	}
	entries, err := decodeEntries(raw.ConversationEntries(durable.RootConversationID))
	if err == nil && len(entries) > 0 {
		if m := strings.TrimSpace(transcript.BranchModel(entries, conv.Head)); m != "" {
			return m
		}
	}
	if conv.Active != 0 {
		for _, t := range raw.Tasks {
			if t.ID == conv.Active {
				if m, err := pendingTaskModel(t); err == nil && strings.TrimSpace(m) != "" {
					return strings.TrimSpace(m)
				}
			}
		}
	}
	return ""
}

// SessionSnapshot is a lock-free read-only WAL snapshot of a persisted durable session.
type SessionSnapshot struct {
	ActiveTaskID       durable.TaskID
	ActiveStatus       durable.TaskStatus
	ActivePhase        string
	ActiveCancelReason string
	LatestTurnKey      string
	EntryCount         int
	ToolCalls          int
	ActiveTools        []string
	Turns              map[string]TurnRecord
	Progress           Progress
}

// InspectSnapshot reads committed state, recovery progress, and tool statistics from a
// durable session database without acquiring the exclusive .dura-owner.lock.
func InspectSnapshot(ctx context.Context, path string) (SessionSnapshot, error) {
	return InspectConversationSnapshot(ctx, path, durable.RootConversationID)
}

// InspectConversationSnapshot reads committed state, recovery progress, and tool
// statistics for one conversation (root or subagent) in the session database
// without acquiring the exclusive .dura-owner.lock.
func InspectConversationSnapshot(ctx context.Context, path, convID string) (SessionSnapshot, error) {
	return inspectConversationSnapshot(ctx, path, convID, durable.ReadConversationSnapshot)
}

// InspectRecentConversationSnapshot projects progress and the last two turns
// from one WAL snapshot for subagent inspection.
func InspectRecentConversationSnapshot(ctx context.Context, path, convID string) (SessionSnapshot, error) {
	return inspectConversationSnapshot(ctx, path, convID, durable.ReadRecentConversationSnapshot)
}

func inspectConversationSnapshot(ctx context.Context, path, convID string,
	read func(context.Context, string, string, func(durable.ConversationSnapshot) error) error,
) (SessionSnapshot, error) {
	var snap SessionSnapshot
	err := read(ctx, path, convID, func(view durable.ConversationSnapshot) error {
		if view.Meta.Uninitialized {
			return nil
		}
		state, err := transcriptStateConv(convID, view.Document)
		if err != nil {
			return err
		}
		entries, err := decodeEntries(view.Entries)
		if err != nil {
			return err
		}
		snap.ActiveTaskID = state.Active
		snap.EntryCount = state.Count
		var entriesByID map[string]transcript.Entry
		var latestGen durable.TaskID
		var latestID int64
		for _, sub := range view.Submissions {
			if !sub.IsPrimary {
				continue
			}
			if snap.Turns == nil {
				entriesByID = indexEntriesByID(entries)
				snap.Turns = make(map[string]TurnRecord)
			}
			if snap.LatestTurnKey == "" || sub.GenerationID > latestGen ||
				(sub.GenerationID == latestGen && sub.ID > latestID) {
				snap.LatestTurnKey = sub.TurnKey
				latestGen, latestID = sub.GenerationID, sub.ID
			}
			snap.Turns[sub.TurnKey] = turnRecordOf(sub, submissionSummary(entriesByID, sub))
		}
		snap.Progress, err = readProgress(view.Document)
		if err != nil {
			return err
		}
		if state.Active != 0 {
			task, err := view.Task(state.Active)
			if err != nil && !errors.Is(err, durable.ErrNotFound) {
				return err
			}
			snap.ActiveStatus, snap.ActivePhase = task.Status, task.Phase
			snap.ActiveCancelReason = task.CancelReason
			if task.Kind == generationKind && !task.Status.Terminal() && task.Phase == phaseToolTasks {
				tools, err := toolRoundProgress(task, view.Task)
				if err != nil {
					return err
				}
				for _, tool := range tools {
					if tool.Status != ToolDone {
						snap.ActiveTools = append(snap.ActiveTools, tool.Name)
					}
				}
			}
		}
		for _, entry := range entries {
			if entry.Message != nil && entry.Message.Role == "assistant" {
				for _, blk := range entry.Message.Content {
					if blk.Type == "tool_call" {
						snap.ToolCalls++
					}
				}
			}
		}
		return nil
	})
	return snap, err
}

func turnOutcomeError(kind, key string, outcome TurnOutcome, driveErr error) error {
	switch outcome.Status {
	case "completed":
		return nil
	case "canceled":
		if driveErr != nil {
			return driveErr
		}
		return context.Canceled
	default:
		if driveErr != nil {
			return driveErr
		}
		if outcome.Error != "" {
			return errors.New(outcome.Error)
		}
		return fmt.Errorf("durable %s %q failed", kind, key)
	}
}

func replayTurnSubmissionTx(tx *durable.Tx, state persistedState, sub durable.TurnSubmission) (*TurnOutcome, error) {
	if err := validateSubmissionReplay(tx, state, sub); err != nil {
		return nil, err
	}
	if !sub.Status.Terminal() {
		return nil, nil
	}
	summary, err := submissionSummaryTx(tx, sub)
	if err != nil {
		return nil, err
	}
	out := turnOutcomeWithSummary(sub, summary)
	return &out, nil
}

func (s *Session) startAdmittedTurn(
	admittedID durable.TaskID, admittedNew bool, pin *pinnedTools,
	placements []compactionPlacement, entries []transcript.Entry, emitUserStart bool, end *agent.Event,
) {
	s.mu.Lock()
	if admittedNew {
		if s.pin != nil {
			close(s.pin.done)
		}
		s.pin = pin
	}
	s.pending = admittedID
	s.mu.Unlock()

	if admittedNew {
		s.emitCompactionPlacements(placements)
	}
	end.Type = agent.EventAgentEnd
	s.emit(agent.Event{Type: agent.EventAgentStart})
	for _, entry := range entries {
		start := emitUserStart && entry.Message != nil && entry.Message.Role == "user"
		s.emitMessage(entry, start, "")
	}
}
