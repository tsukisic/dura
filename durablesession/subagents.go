package durablesession

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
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
	Config   sdk.Config
	Hooks    HookMiddleware
	Trace    *trace.Recorder
	MaxTurns int
	Close    func() error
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
	s.Root().ensureBackgroundScheduler()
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

	inputHash := hashTurnPrompt(req.Prompt)
	if existing, err := tx.SubmissionByKey(req.ConversationID, req.TurnKey); err == nil {
		if existing.InputHash != inputHash {
			return ChildTurnReceipt{}, fmt.Errorf("%w: child turn key %q input mismatch", durable.ErrConflict, req.TurnKey)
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

	state, err := readStateConv(tx, req.ConversationID)
	if err != nil {
		return ChildTurnReceipt{}, err
	}
	if state.Active != 0 {
		activeTask, taskErr := tx.GetTask(state.Active)
		if taskErr == nil && !activeTask.Status.Terminal() {
			return ChildTurnReceipt{}, sdk.ErrBusy
		}
		state = state.idle()
	}

	genID, err := tx.Submit(durable.Submission{
		Key:            req.ConversationID + ":" + req.TurnKey,
		Kind:           generationKind,
		Version:        schemaVersion,
		ConversationID: req.ConversationID,
		Background:     true,
		Input:          generationStart{},
	})
	if err != nil {
		return ChildTurnReceipt{}, err
	}

	if err := root.clearConversationProgress(tx, req.ConversationID, true); err != nil {
		return ChildTurnReceipt{}, err
	}
	state.Active = genID
	state.Aborted = false
	state.TurnCount = 0
	if state.TraceID == "" {
		state.TraceID = root.TraceID()
	}
	if state.SessionID == "" {
		state.SessionID = rand.Text()
	}

	userEntry := transcript.MessageEntry(textMessage("user", req.Prompt))
	userEntry.ID = req.TurnKey + ":user"
	userEntry.ParentID = state.head()
	userEntry.Time = root.rt.Now().UTC()
	if err := appendEntryConv(tx, req.ConversationID, &state, &userEntry); err != nil {
		return ChildTurnReceipt{}, err
	}

	sub, err := tx.PutSubmission(durable.TurnSubmission{
		ConversationID: req.ConversationID,
		TurnKey:        req.TurnKey,
		InputHash:      inputHash,
		GenerationID:   genID,
		UserEntryID:    userEntry.ID,
		Status:         durable.SubmissionRunning,
		NotifyTaskID:   req.NotifyTaskID,
		NotifyKey:      req.NotifyKey,
	})
	if err != nil {
		return ChildTurnReceipt{}, err
	}

	entryCopy := userEntry
	convID := req.ConversationID
	tx.AfterCommit(func() {
		root.publishChildEntry(convID, entryCopy)
	})
	return ChildTurnReceipt{Submission: sub, UserEntry: userEntry}, nil
}

func (s *Session) publishChildEntry(convID string, entry transcript.Entry) {
	s.childrenMu.Lock()
	child := s.children[convID]
	s.childrenMu.Unlock()
	if child == nil {
		return
	}
	child.mu.Lock()
	defer child.mu.Unlock()
	for i := len(child.entries) - 1; i >= 0; i-- {
		if child.entries[i].ID == entry.ID {
			return
		}
	}
	child.entries = append(child.entries, entry)
	if entry.Message != nil {
		if visible, included := transcript.ProjectMessage(*entry.Message); included {
			child.messages = append(child.messages, visible)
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
		if root.childInitMu == nil {
			root.childInitMu = make(map[string]*sync.Mutex)
		}
		root.childInitMu[convID] = initMu
	}
	root.childrenMu.Unlock()

	initMu.Lock()
	defer initMu.Unlock()

	root.childrenMu.Lock()
	if child, ok := root.children[convID]; ok {
		root.childrenMu.Unlock()
		return child, nil
	}
	resolver := root.childResolver
	root.childrenMu.Unlock()

	if resolver == nil {
		return nil, fmt.Errorf("durablesession: no ChildResolver configured for conversation %q", convID)
	}
	spec, err := resolver(ctx, root, convID)
	if err != nil {
		return nil, err
	}
	// Child conversations never run root-scoped auto-compaction.
	childConfig := spec.Config
	childControls := sdk.NewControls(false)
	if childConfig.Controls != nil {
		childControls = sdk.NewControls(childConfig.Controls.AutoRetry())
		steering, followUp := childConfig.Controls.QueueModes()
		if err := childControls.SetQueueMode(true, steering); err != nil {
			if spec.Close != nil {
				_ = spec.Close()
			}
			return nil, err
		}
		if err := childControls.SetQueueMode(false, followUp); err != nil {
			if spec.Close != nil {
				_ = spec.Close()
			}
			return nil, err
		}
		if err := childControls.SetToolExecution(childConfig.Controls.ToolExecution()); err != nil {
			if spec.Close != nil {
				_ = spec.Close()
			}
			return nil, err
		}
	}
	childControls.SetAutoCompaction(false)
	childConfig.Controls = childControls
	childConfig.AutoCompaction = sdk.AutoCompactionConfig{}
	controls, err := executionControls(childConfig)
	if err != nil {
		if spec.Close != nil {
			_ = spec.Close()
		}
		return nil, err
	}
	child := &Session{
		rt:              root.rt,
		path:            root.path,
		cwd:             childConfig.CWD,
		convID:          convID,
		root:            root,
		maxTurns:        spec.MaxTurns,
		childCloser:     spec.Close,
		slotAcquire:     root.slotAcquire,
		onChildSettleTx: root.onChildSettleTx,
		onChildSettled:  root.onChildSettled,
		autoCompaction:  childConfig.AutoCompaction,
		controls:        controls,
		hooks:           spec.Hooks,
		traceRec:        spec.Trace,
		testHook:        root.testHook,
		provider:        spec.Config.Provider,
		model:           spec.Config.Model,
		baseModel:       spec.Config.Model,
		system:          spec.Config.System,
	}
	child.lifeCtx, child.cancelLife = context.WithCancel(context.WithoutCancel(root.lifeCtx))
	defer func() {
		if resolved == nil {
			child.cancelLife()
		}
	}()
	if _, err := child.SetTools(spec.Config.Tools); err != nil {
		if spec.Close != nil {
			_ = spec.Close()
		}
		return nil, err
	}
	entries, state, err := restoreConversation(ctx, root.rt, convID)
	if err != nil {
		if spec.Close != nil {
			_ = spec.Close()
		}
		return nil, err
	}
	projection, err := transcript.NewTree(ctx, entries)
	if err != nil {
		if spec.Close != nil {
			_ = spec.Close()
		}
		return nil, err
	}
	child.entries = entries
	child.messages = projection.Messages()
	child.pending = state.Active
	child.traceID = state.TraceID
	if child.traceID == "" {
		child.traceID = root.TraceID()
	}
	child.sessionID = state.SessionID
	child.sessionContext = state.SessionContext
	child.sessionHookApplied = state.SessionHookApplied
	if branchModel := child.branchModel(); branchModel != "" {
		child.model = branchModel
	}
	if state.NextModel != "" {
		child.model = state.NextModel
	}

	root.childrenMu.Lock()
	if root.children == nil {
		root.children = make(map[string]*Session)
	}
	root.children[convID] = child
	root.childrenMu.Unlock()
	return child, nil
}

// CloseChild closes and evicts a cached child Session view (if any).
func (s *Session) CloseChild(convID string) error {
	root := s.Root()
	root.childrenMu.Lock()
	child := root.children[convID]
	delete(root.children, convID)
	root.childrenMu.Unlock()
	if child == nil {
		return nil
	}
	child.cancelLife()
	child.releasePin()
	if child.childCloser != nil {
		return child.childCloser()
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
		child.cancelLife()
		child.releasePin()
		if child.childCloser != nil {
			if err := child.childCloser(); err != nil {
				errs = append(errs, err)
			}
		}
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
	state.FollowUp = append(state.FollowUp, QueuedMessage{
		Message: textMessage("user", text),
		OnAbort: QueueOnAbortKeep,
	})
	return putStateConv(tx, convID, state)
}

// SubmissionSummaryTx returns the assistant answer text for a settled submission.
func SubmissionSummaryTx(tx *durable.Tx, sub durable.TurnSubmission) (string, error) {
	return submissionSummaryTx(tx, sub)
}
