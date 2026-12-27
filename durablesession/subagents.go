package durablesession

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
	"github.com/tsukisic/dura/transcript"
)

// SubagentHooks registers lifecycle callbacks invoked on parent Abort/AbortPending and Close.
// Hooks are always called outside Session mutexes and SQLite transactions.
type SubagentHooks struct {
	OnAbort func(context.Context)
	OnClose func()
}

type subagentHookEntry struct {
	hooks SubagentHooks
}

// ChildSpec describes how to lazily materialize a child conversation's Session
// view inside the root durable.Runtime.
type ChildSpec struct {
	Config            sdk.Config
	Hooks             HookMiddleware
	Trace             *trace.Recorder
	MaxTurns          int
	DoomLoopThreshold int
	Close             func() error
}

// ChildResolver resolves a child conversation ID into its runtime configuration
// when a phase executes for that conversation.
type ChildResolver func(ctx context.Context, root *Session, convID string) (ChildSpec, error)

// ChildTurnRequest describes one child conversation turn admitted atomically
// inside a root SQLite transaction.
type ChildTurnRequest struct {
	ConversationID string
	ParentID       string
	OwnerTaskID    durable.TaskID
	TurnKey        string
	Prompt         string
	NotifyTaskID   durable.TaskID
	NotifyKey      string
}

// ChildTurnReceipt is the admitted generation and submission for a child turn.
type ChildTurnReceipt struct {
	Submission durable.TurnSubmission
	UserEntry  transcript.Entry
}

// Path returns the backing SQLite file path, or empty for in-memory sessions.
func (s *Session) Path() string {
	return s.path
}

// CWD returns the session's working directory.
func (s *Session) CWD() string {
	return s.cwd
}

// Now returns the session runtime clock.
func (s *Session) Now() time.Time {
	return s.rt.Now()
}

// Hooks returns the session's current HookMiddleware.
func (s *Session) Hooks() HookMiddleware {
	return s.currentHooks()
}

// ConversationID returns the conversation ID this Session view operates on.
func (s *Session) ConversationID() string {
	if s.convID == "" {
		return durable.RootConversationID
	}
	return s.convID
}

func (s *Session) conversationID() string {
	return s.ConversationID()
}

func (s *Session) isChild() bool {
	return s.root != nil
}

// Root returns the root Session (or s itself if s is already the root).
func (s *Session) Root() *Session {
	if s.root != nil {
		return s.root
	}
	return s
}

// Transaction executes fn atomically on the session's SQLite runtime.
func (s *Session) Transaction(ctx context.Context, fn func(*durable.Tx) error) error {
	return s.rt.Transaction(ctx, fn)
}

// EnsureBackgroundScheduler starts the shared background scheduler if not
// already running.
func (s *Session) EnsureBackgroundScheduler() {
	s.ensureBackgroundScheduler()
}

// RegisterHooks registers Abort/Close lifecycle callbacks and returns an unregister function.
func (s *Session) RegisterHooks(hooks SubagentHooks) func() {
	root := s.Root()
	entry := &subagentHookEntry{hooks: hooks}
	root.mu.Lock()
	root.subagentHooks = append(root.subagentHooks, entry)
	root.mu.Unlock()
	return func() {
		root.mu.Lock()
		defer root.mu.Unlock()
		if idx := slices.Index(root.subagentHooks, entry); idx >= 0 {
			root.subagentHooks = slices.Delete(root.subagentHooks, idx, idx+1)
		}
	}
}

func (s *Session) snapshotSubagentAbortHooks() []func(context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.subagentHooks) == 0 {
		return nil
	}
	out := make([]func(context.Context), 0, len(s.subagentHooks))
	for _, entry := range s.subagentHooks {
		if entry.hooks.OnAbort != nil {
			out = append(out, entry.hooks.OnAbort)
		}
	}
	return out
}

func (s *Session) snapshotSubagentCloseHooksLocked() []func() {
	if len(s.subagentHooks) == 0 {
		return nil
	}
	out := make([]func(), 0, len(s.subagentHooks))
	for _, entry := range s.subagentHooks {
		if entry.hooks.OnClose != nil {
			out = append(out, entry.hooks.OnClose)
		}
	}
	return out
}

func (s *Session) runSubagentAbortHooks(ctx context.Context) {
	for _, fn := range s.snapshotSubagentAbortHooks() {
		fn(ctx)
	}
}

// SubmitChildTurnTx atomically ensures the child conversation row, appends the
// user prompt entry, submits a background generation task on that conversation,
// and writes the durable submissions row (with optional foreground notification).
func (s *Session) SubmitChildTurnTx(tx *durable.Tx, req ChildTurnRequest) (ChildTurnReceipt, error) {
	root := s.Root()
	if req.ConversationID == "" || req.ConversationID == durable.RootConversationID {
		return ChildTurnReceipt{}, errors.New("durablesession: child turn requires a non-root conversation id")
	}
	if req.TurnKey == "" {
		return ChildTurnReceipt{}, errors.New("durablesession: child turn requires a turn key")
	}

	if strings.HasPrefix(req.TurnKey, inboxKeyPrefix) || strings.HasPrefix(req.ConversationID, inboxKeyPrefix) {
		return ChildTurnReceipt{}, fmt.Errorf("%w: child turn uses the reserved inbox prefix", durable.ErrConflict)
	}

	inputHash := hashTurnPrompt(req.Prompt)
	state, err := readStateConv(tx, req.ConversationID)
	if err != nil {
		return ChildTurnReceipt{}, err
	}
	if existing, err := tx.SubmissionByKey(req.ConversationID, req.TurnKey); err == nil {
		if existing.InputHash != inputHash {
			return ChildTurnReceipt{}, fmt.Errorf("%w: child turn key %q input mismatch", durable.ErrConflict, req.TurnKey)
		}
		if err := validateSubmissionReplay(tx, state, existing); err != nil {
			return ChildTurnReceipt{}, err
		}
		if req.NotifyTaskID != 0 && req.NotifyKey != "" && !existing.Status.Terminal() {
			updated, subErr := tx.SubscribeSubmission(req.ConversationID, req.TurnKey, req.NotifyTaskID, req.NotifyKey)
			if subErr != nil {
				return ChildTurnReceipt{}, subErr
			}
			existing = updated
		}
		return ChildTurnReceipt{Submission: existing}, nil
	} else if !errors.Is(err, durable.ErrNotFound) {
		return ChildTurnReceipt{}, err
	}

	if state.Active != 0 {
		return ChildTurnReceipt{}, sdk.ErrBusy
	}
	parentID := req.ParentID
	if parentID == "" {
		parentID = durable.RootConversationID
	}
	ownerTaskID := req.OwnerTaskID
	if ownerTaskID != 0 {
		if _, err := tx.GetTask(ownerTaskID); errors.Is(err, durable.ErrNotFound) {
			ownerTaskID = 0
		} else if err != nil {
			return ChildTurnReceipt{}, err
		}
	}
	if err := tx.EnsureConversation(durable.Conversation{
		ID:          req.ConversationID,
		ParentID:    parentID,
		OwnerTaskID: ownerTaskID,
		Kind:        "subagent",
		Status:      "active",
	}); err != nil {
		return ChildTurnReceipt{}, err
	}

	res, err := placeInbox(root.lifeCtx, tx, req.ConversationID, &state, inboxOptions{Boundary: boundaryAdmitInput})
	if err != nil {
		return ChildTurnReceipt{}, err
	}

	entries := []transcript.Entry{transcript.MessageEntry(textMessage("user", req.Prompt))}
	entries[0].ID = req.TurnKey + ":user"
	entries[0].Time = root.rt.Now().UTC()
	sub, err := root.admitSubmission(tx, &state, admission{
		submission: durable.TurnSubmission{
			ConversationID: req.ConversationID, TurnKey: req.TurnKey, InputHash: inputHash,
			NotifyTaskID: req.NotifyTaskID, NotifyKey: req.NotifyKey,
		},
		entries: entries, traceID: root.TraceID(),
	})
	if err != nil {
		return ChildTurnReceipt{}, err
	}

	userEntry := entries[0]
	convID := req.ConversationID
	placements := res.Placements
	tx.AfterCommit(func() {
		if child := root.loadedConversation(convID); child != nil {
			child.cacheCompactionPlacements(placements)
			child.cacheCommittedMessages(entries, false)
		}
	})
	return ChildTurnReceipt{Submission: sub, UserEntry: userEntry}, nil
}

// loadedConversation returns an existing projection without resolving a
// provider or opening a transaction.
func (s *Session) loadedConversation(convID string) *Session {
	root := s.Root()
	if convID == "" || convID == durable.RootConversationID {
		return root
	}
	root.childrenMu.Lock()
	defer root.childrenMu.Unlock()
	return root.children[convID]
}

func (s *Session) cacheCommittedMessages(entries []transcript.Entry, emitOnRetire bool) {
	if len(entries) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, entry := range entries {
		if slices.ContainsFunc(s.entries, func(existing transcript.Entry) bool { return existing.ID == entry.ID }) {
			continue
		}
		s.entries = append(s.entries, entry)
		if emitOnRetire {
			s.retiredMessages = append(s.retiredMessages, entry)
		}
		if visible, included := transcript.ProjectMessage(*entry.Message); included {
			s.messages = append(s.messages, visible)
		}
	}
}

func (s *Session) resolveSession(ctx context.Context, convID string) (resolved *Session, err error) {
	root := s.Root()
	if convID == "" || convID == durable.RootConversationID {
		return root, nil
	}
	root.childrenMu.Lock()
	if child, ok := root.children[convID]; ok {
		root.childrenMu.Unlock()
		return child, nil
	}
	initMu := root.childInitMu[convID]
	if initMu == nil {
		initMu = &sync.Mutex{}
		root.childInitMu[convID] = initMu
	}
	root.childrenMu.Unlock()

	initMu.Lock()
	defer initMu.Unlock()

	if child := root.loadedConversation(convID); child != nil {
		return child, nil
	}
	if root.childResolver == nil {
		return nil, fmt.Errorf("durablesession: no ChildResolver configured for conversation %q", convID)
	}
	spec, err := root.childResolver(ctx, root, convID)
	if err != nil {
		return nil, err
	}
	defer func() {
		if resolved == nil && spec.Close != nil {
			err = errors.Join(err, spec.Close())
		}
	}()
	childConfig := spec.Config
	if childConfig.AutoCompaction == (sdk.AutoCompactionConfig{}) {
		childConfig.AutoCompaction = root.autoCompaction
	}
	childControls := sdk.NewControls(false)
	childControls.SetAutoCompaction(root.controls.AutoCompaction())
	if source := childConfig.Controls; source != nil {
		childControls.SetAutoCompaction(source.AutoCompaction())
		childControls.SetAutoRetry(source.AutoRetry())
		steering, followUp := source.QueueModes()
		if err := errors.Join(childControls.SetQueueMode(true, steering),
			childControls.SetQueueMode(false, followUp), childControls.SetToolExecution(source.ToolExecution())); err != nil {
			return nil, err
		}
	}
	childConfig.Controls = childControls
	controls, err := executionControls(childConfig)
	if err != nil {
		return nil, err
	}
	doomLoopThreshold := spec.DoomLoopThreshold
	if doomLoopThreshold == 0 {
		doomLoopThreshold = root.doomLoopThreshold
	}
	child := &Session{
		rt:                    root.rt,
		path:                  root.path,
		cwd:                   childConfig.CWD,
		conversationExecution: conversationExecution{convID: convID, autoCompaction: childConfig.AutoCompaction, controls: controls},
		root:                  root,
		maxTurns:              spec.MaxTurns,
		doomLoopThreshold:     doomLoopThreshold,
		childCloser:           spec.Close,
		slotAcquire:           root.slotAcquire,
		hooks:                 spec.Hooks,
		traceRec:              spec.Trace,
		testHook:              root.testHook,
		provider:              spec.Config.Provider,
		model:                 spec.Config.Model,
		baseModel:             spec.Config.Model,
		system:                spec.Config.System,
	}
	child.lifeCtx, child.cancelLife = context.WithCancel(context.WithoutCancel(root.lifeCtx))
	defer func() {
		if resolved == nil {
			child.cancelLife()
		}
	}()
	if _, err := child.SetTools(spec.Config.Tools); err != nil {
		return nil, err
	}
	child.detachSummaryRetry = controls.OnRetryInterrupted(child.interruptSummaryRetries)
	if err := child.restoreConversation(ctx); err != nil {
		child.detachSummaryRetry()
		return nil, err
	}
	return child, nil
}

// CloseChild closes and evicts a cached child Session view (if any).
func (s *Session) CloseChild(convID string) error {
	return s.evictChild(convID, nil)
}

// An individual projection can close itself without evicting its replacement.
func (s *Session) evictChild(convID string, expected *Session) error {
	root := s.Root()
	root.childrenMu.Lock()
	child := root.children[convID]
	if child == nil || (expected != nil && child != expected) {
		root.childrenMu.Unlock()
		return nil
	}
	delete(root.children, convID)
	root.childrenMu.Unlock()
	return child.closeChildResources()
}

func (s *Session) closeChildResources() error {
	s.detachSummaryRetry()
	s.cancelLife()
	s.releasePin()
	if s.childCloser != nil {
		return s.childCloser()
	}
	return nil
}

// CloseAllChildren closes and evicts all cached child Session views.
func (s *Session) CloseAllChildren() error {
	root := s.Root()
	root.childrenMu.Lock()
	children := make([]*Session, 0, len(root.children))
	for id, child := range root.children {
		children = append(children, child)
		delete(root.children, id)
	}
	root.childrenMu.Unlock()
	var errs []error
	for _, child := range children {
		errs = append(errs, child.closeChildResources())
	}
	return errors.Join(errs...)
}

func (s *Session) routePhase(fn func(*Session, context.Context, *durable.TaskContext) error) durable.PhaseFunc {
	return func(ctx context.Context, task *durable.TaskContext) error {
		target, err := s.resolveSession(ctx, task.Task().ConversationID)
		if err != nil {
			return err
		}
		return fn(target, ctx, task)
	}
}

// EnqueueFollowUpKeepTx appends a QueueOnAbortKeep follow-up message to convID's
// state document inside an existing transaction.
func EnqueueFollowUpKeepTx(tx *durable.Tx, convID string, text string) error {
	state, err := readStateConv(tx, convID)
	if err != nil {
		return err
	}
	if convID == "" {
		convID = durable.RootConversationID
	}
	return enqueueInput(tx, convID, &state, inboxFollowUp, QueuedMessage{
		Message: textMessage("user", text),
		OnAbort: QueueOnAbortKeep,
	})
}

// SubmissionSummaryTx returns the assistant answer text for a settled submission.
func SubmissionSummaryTx(tx *durable.Tx, sub durable.TurnSubmission) (string, error) {
	return submissionSummaryTx(tx, sub)
}
