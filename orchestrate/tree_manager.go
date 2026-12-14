package orchestrate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/internal/procmanager"
	"github.com/tsukisic/dura/internal/sandboxfactory"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
)

// TreeConfig configures a durable tree subagent manager attached to one root session.
type TreeConfig struct {
	Processes             *procmanager.Manager
	ProcessRootAlias      string
	Pool                  *Pool
	Provider              agent.Provider
	Model                 string
	System                string
	WorkDir               string
	ParentSandboxMode     string // Defaults to read-only.
	ParentNetworkAccess   bool
	ParentReadableRoots   []string
	ParentAllowedTools    []string // nil = unrestricted; non-nil = exact built-in tool ceiling inherited from parent
	ParentNoBuiltins      bool
	MaxDepth              int // default 1
	MaxTurns              int // default 16 per subagent turn
	MaxOutputBytes        int // default 16 KiB
	MCPTools              []agent.Tool
	ExtraChildTools       []agent.Tool
	Trace                 *trace.Recorder
	Hooks                 durablesession.HookMiddleware
	SessionDB, JournalDir string               // persisted paths used for child sandbox policy identity
	ExtraOptionalDenyRead []string             // explicit runtime HomeDir/DataDir deny-read paths inherited by child sandboxes
	Journal               *filejournal.Journal // shared root journal for writable subagents
	StateDir              string               // fallback root journal dir when Journal is nil and session is in-memory
	SandboxRunnerFactory  func(policy codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error)
}

// TreeRuntimePolicy updates the parent runtime's monotonic security ceiling
// inherited by subagents (used on startup and mode switches).
type TreeRuntimePolicy struct {
	ParentSandboxMode   string
	ParentNetworkAccess bool
	ParentReadableRoots []string
	ParentAllowedTools  []string
	ParentNoBuiltins    bool
}

// TreeManager coordinates a persistent tree of durable subagent conversations
// stored directly in the root session's SQLite database.
type TreeManager struct {
	mu               sync.RWMutex
	cfg              TreeConfig
	rootSession      *durablesession.Session
	sessionDetachers map[*durablesession.Session]func()
	leaseDetachers   map[*durablesession.Session]func()
	sharedJournal    *filejournal.Journal

	notifiedMu    sync.Mutex
	notifiedStops map[string]bool
	settledMeta   map[string]settledChildMeta

	lifecycleMu    sync.Mutex
	subagentEvents map[durable.TaskID]subagentGenLifecycle
}

type settledChildMeta struct {
	parentID string
	workDir  string
	turn     int
}

type subagentGenLifecycle struct {
	agentID string
	title   string
	cwd     string
	started bool
	settled bool
}

// NewTreeManager creates a TreeManager. Pass mgr.SessionOptions() to
// durablesession.OpenWithOptions or workspace.OpenWithOptions so child
// conversation routing and pool slot hooks are attached before recovery starts.
func NewTreeManager(cfg TreeConfig) *TreeManager {
	if cfg.MaxDepth <= 0 {
		cfg.MaxDepth = 1
	}
	if cfg.MaxTurns <= 0 {
		cfg.MaxTurns = 16
	}
	if cfg.MaxOutputBytes <= 0 {
		cfg.MaxOutputBytes = defaultMaxSummarySize
	}
	if cfg.ParentSandboxMode == "" {
		cfg.ParentSandboxMode = readOnly
	}
	if cfg.Pool == nil {
		cfg.Pool = NewPool(PoolConfig{
			MaxConcurrency: 4,
			AllowedMode:    codingtools.ModeExecute,
			MaxOutputBytes: cfg.MaxOutputBytes,
			Trace:          cfg.Trace,
		})
	}
	return &TreeManager{
		cfg:              cfg,
		sessionDetachers: make(map[*durablesession.Session]func()),
		leaseDetachers:   make(map[*durablesession.Session]func()),
		notifiedStops:    make(map[string]bool),
		settledMeta:      make(map[string]settledChildMeta),
	}
}

func (m *TreeManager) SetProcessManager(processes *procmanager.Manager) {
	m.mu.Lock()
	m.cfg.Processes = processes
	for root := range m.sessionDetachers {
		m.watchWriteLeases(root)
	}
	m.mu.Unlock()
}

func (m *TreeManager) watchWriteLeases(root *durablesession.Session) {
	if detach := m.leaseDetachers[root]; detach != nil {
		detach()
		delete(m.leaseDetachers, root)
	}
	if m.cfg.Processes != nil {
		m.leaseDetachers[root] = m.cfg.Processes.WatchWriteLeases(root, probeSessionWriteLeases(root))
	}
}

func (m *TreeManager) RootSessionID() string {
	if m != nil {
		if root := m.session(); root != nil {
			return root.SessionID()
		}
	}
	return ""
}

// SessionOptions returns durablesession.Options that wire child conversation
// resolution, pool slot acquisition, settlement callbacks, and session attachment.
func (m *TreeManager) SessionOptions() durablesession.Options {
	return durablesession.Options{
		OnOpen:          m.AttachSession,
		ChildResolver:   m.resolveChild,
		SlotAcquire:     m.acquirePoolSlot,
		OnChildSettleTx: m.onChildSettleTx,
		OnChildSettled:  m.onChildSettled,
	}
}

// AttachSession binds the manager to an opened root durablesession.Session.
func (m *TreeManager) AttachSession(s *durablesession.Session) error {
	if s == nil {
		return errors.New("orchestrate: nil root session")
	}
	root := s.Root()
	m.mu.Lock()
	if m.sessionDetachers == nil {
		m.sessionDetachers = make(map[*durablesession.Session]func())
	}
	if prevDetach, exists := m.sessionDetachers[root]; exists && prevDetach != nil {
		prevDetach()
	}
	m.rootSession = root
	detach := root.RegisterHooks(durablesession.SubagentHooks{
		OnClose: func() {
			m.mu.Lock()
			if detach := m.leaseDetachers[root]; detach != nil {
				detach()
				delete(m.leaseDetachers, root)
			}
			if fn := m.sessionDetachers[root]; fn != nil {
				delete(m.sessionDetachers, root)
				defer fn()
			}
			if m.rootSession == root {
				m.rootSession = nil
				m.sharedJournal = nil
			}
			m.mu.Unlock()
		},
	})
	m.sessionDetachers[root] = detach
	m.watchWriteLeases(root)
	m.mu.Unlock()
	return nil
}

// UpdateConfig dynamically updates provider, model, workDir, and MCP tools.
func (m *TreeManager) UpdateConfig(provider agent.Provider, model, workDir string, mcpTools []agent.Tool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if provider != nil {
		m.cfg.Provider = provider
	}
	if strings.TrimSpace(model) != "" {
		m.cfg.Model = model
	}
	if strings.TrimSpace(workDir) != "" {
		m.cfg.WorkDir = workDir
	}
	if mcpTools != nil {
		m.cfg.MCPTools = slices.Clone(mcpTools)
	}
}

// UpdateRuntimePolicy updates the parent execution/sandbox policy ceiling
// inherited by subsequent subagent spawns and turns.
func (m *TreeManager) UpdateRuntimePolicy(p TreeRuntimePolicy) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cfg.ParentSandboxMode = p.ParentSandboxMode
	m.cfg.ParentNetworkAccess = p.ParentNetworkAccess
	m.cfg.ParentReadableRoots = slices.Clone(p.ParentReadableRoots)
	if p.ParentAllowedTools != nil {
		m.cfg.ParentAllowedTools = slices.Clone(p.ParentAllowedTools)
	} else {
		m.cfg.ParentAllowedTools = nil
	}
	m.cfg.ParentNoBuiltins = p.ParentNoBuiltins
}

// SetTrace updates the execution trace recorder used for subagent lifecycle events.
func (m *TreeManager) SetTrace(rec *trace.Recorder) {
	m.mu.Lock()
	m.cfg.Trace = rec
	pool := m.cfg.Pool
	m.mu.Unlock()
	if pool != nil {
		pool.SetTrace(rec)
	}
}

// SetJournal updates the shared root FileJournal used by writable subagents.
func (m *TreeManager) SetJournal(j *filejournal.Journal) {
	m.mu.Lock()
	m.cfg.Journal = j
	if j != nil {
		m.sharedJournal = nil
	}
	m.mu.Unlock()
}

// SetHooks updates the hook middleware inherited by subagents (PreToolUse policy)
// and used for SubagentStop notifications.
func (m *TreeManager) SetHooks(hooks durablesession.HookMiddleware) {
	m.mu.Lock()
	m.cfg.Hooks = hooks
	m.mu.Unlock()
}

// Pool returns the currently configured bounded concurrency pool.
func (m *TreeManager) Pool() *Pool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cfg.Pool
}

// SetPool replaces the bounded concurrency pool used for subagent execution.
func (m *TreeManager) SetPool(pool *Pool) {
	if pool == nil {
		return
	}
	m.mu.Lock()
	m.cfg.Pool = pool
	m.mu.Unlock()
}

func (m *TreeManager) config() TreeConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cfg := m.cfg
	cfg.MCPTools = slices.Clone(cfg.MCPTools)
	cfg.ExtraChildTools = slices.Clone(cfg.ExtraChildTools)
	cfg.ParentReadableRoots = slices.Clone(cfg.ParentReadableRoots)
	if cfg.ParentAllowedTools != nil {
		cfg.ParentAllowedTools = slices.Clone(cfg.ParentAllowedTools)
	}
	return cfg
}

func (m *TreeManager) session() *durablesession.Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.rootSession
}

func (m *TreeManager) sessionForScope(scope callerScope) *durablesession.Session {
	if scope.rootSession != nil {
		return scope.rootSession
	}
	return m.session()
}

func (m *TreeManager) rootJournal(ctx context.Context, root *durablesession.Session, cfg TreeConfig) (*filejournal.Journal, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.Journal != nil {
		return cfg.Journal, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cfg.Journal != nil {
		return m.cfg.Journal, nil
	}
	if m.sharedJournal != nil {
		return m.sharedJournal, nil
	}
	var journalDir string
	if cfg.JournalDir != "" {
		journalDir = cfg.JournalDir
	} else if root != nil && strings.TrimSpace(root.Path()) != "" {
		abs, err := filepath.Abs(root.Path())
		if err != nil {
			return nil, err
		}
		journalDir = DefaultJournalDir(abs)
	} else if strings.TrimSpace(cfg.StateDir) != "" {
		abs, err := filepath.Abs(cfg.StateDir)
		if err != nil {
			return nil, err
		}
		journalDir = abs
	} else {
		return nil, errors.New("orchestrate: writable subagent requires shared root journal or persisted session")
	}
	workDir := strings.TrimSpace(cfg.WorkDir)
	if workDir == "" && root != nil {
		workDir = strings.TrimSpace(root.CWD())
	}
	j, err := filejournal.Open(workDir, journalDir)
	if err != nil {
		return nil, fmt.Errorf("orchestrate: open shared root file journal: %w", err)
	}
	m.sharedJournal = j
	return j, nil
}

// Tools returns the 5 durable tree subagent tools bound to the root session (depth 0).
func (m *TreeManager) Tools() []agent.Tool {
	return m.toolsForCaller(callerScope{})
}

type callerScope struct {
	agentID     string // "" for root
	depth       int
	rootSession *durablesession.Session
}

// childCeiling checks the persisted effective scope against the entire current
// ancestry. Persisted inheritance never implicitly increases access.
func childCeiling(state SubagentTreeState, cfg TreeConfig, id string) (subagentPolicy, string, error) {
	if id == "" {
		return rootChildCeiling(cfg), cfg.WorkDir, nil
	}
	rec, ok := state.Agents[id]
	if !ok || rec.Cancelled || rec.Depth < 1 || rec.Depth > cfg.MaxDepth {
		return subagentPolicy{}, "", fmt.Errorf("orchestrate: subagent %q has no active policy scope", id)
	}
	if rec.ParentID != "" {
		parent, ok := state.Agents[rec.ParentID]
		if !ok || parent.Depth != rec.Depth-1 {
			return subagentPolicy{}, "", fmt.Errorf("orchestrate: invalid parent scope for %q", id)
		}
	}
	parent, _, err := childCeiling(state, cfg, rec.ParentID)
	if err != nil {
		return subagentPolicy{}, "", err
	}
	child := subagentPolicy{sandbox: rec.Sandbox, network: rec.Network}
	return child, rec.WorkDir, checkChildPolicy(parent, child)
}

func (m *TreeManager) acquirePoolSlot(ctx context.Context) (func(), error) {
	pool := m.config().Pool
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case pool.sem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() {
				<-pool.sem
			})
		}, nil
	}
}

func parentLabelFor(parentID string) string {
	if parentID == "" {
		return "root"
	}
	return parentID
}

func isTerminalOutcomeStatus(status string) bool {
	return status == "completed" || status == "failed" || status == "canceled"
}

// resolveChild constructs a durablesession.ChildSpec for a child conversation ID
// when the shared durable.Runtime executes a phase for that conversation.
func (m *TreeManager) resolveChild(ctx context.Context, root *durablesession.Session, convID string) (durablesession.ChildSpec, error) {
	cfg := m.config()
	var rec SubagentRecord
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		if _, _, err := childCeiling(state, cfg, convID); err != nil {
			return err
		}
		rec = state.Agents[convID]
		_, parentDir, err := childCeiling(state, cfg, rec.ParentID)
		if err != nil {
			return err
		}
		dir, err := validateChildWorkDir(ctx, parentDir, rec.WorkDir)
		if err != nil {
			return err
		}
		if dir != rec.WorkDir {
			return fmt.Errorf("orchestrate: subagent working directory changed from %q to %q", rec.WorkDir, dir)
		}
		return nil
	}); err != nil {
		return durablesession.ChildSpec{}, err
	}

	if cfg.Provider == nil || strings.TrimSpace(cfg.Model) == "" {
		return durablesession.ChildSpec{}, fmt.Errorf("orchestrate: subagent %q requires provider and model", convID)
	}

	childTools, closer, err := m.buildChildToolsWithCloser(ctx, root, rec, cfg)
	if err != nil {
		return durablesession.ChildSpec{}, err
	}

	policyHooks := m.childHooks(root, cfg, rec, childTools)

	return durablesession.ChildSpec{
		Config: sdk.Config{
			Provider: cfg.Provider,
			Model:    cfg.Model,
			System:   mcpclient.WithDeferredCatalog(cfg.System, childTools),
			Tools:    childTools,
			CWD:      rec.WorkDir,
		},
		Hooks:    policyHooks,
		Trace:    cfg.Trace,
		MaxTurns: cfg.MaxTurns,
		Close:    closer,
	}, nil
}

// onChildSettleTx releases write leases and records cancellation inside the
// exact transaction that settles a child conversation's submission. For unwaited
// background subagents (NotifyTaskID == 0), it also enqueues a FollowUpKeep
// notification into the parent conversation.
func (m *TreeManager) onChildSettleTx(tx *durable.Tx, sub durable.TurnSubmission, summary string) error {
	state, err := readTreeStateTx(tx)
	if err != nil {
		return err
	}
	rec, ok := state.Agents[sub.ConversationID]
	if !ok {
		return fmt.Errorf("orchestrate: subagent %q not found at settlement", sub.ConversationID)
	}
	target, err := turnTarget(sub)
	if err != nil {
		return err
	}
	turn := target.Turn
	cfg := m.config()
	truncated := truncateSummary(summary, cfg.MaxOutputBytes)
	status := string(sub.Status)

	if err := tx.DeleteWriteLeasesByConversation(rec.ID); err != nil {
		return err
	}
	rec.Cancelled = rec.Cancelled || sub.Status == durable.SubmissionCanceled
	rec.UpdatedAt = time.Now().UTC()
	if root := m.session(); root != nil {
		rec.UpdatedAt = root.Now()
	}
	state.Agents[rec.ID] = rec
	if err := writeTreeStateTx(tx, state); err != nil {
		return err
	}

	// Background subagent (no live waiting parent tool task): inject result into parent's next turn.
	isBackground := sub.NotifyTaskID == 0
	if !isBackground {
		waiter, err := tx.GetTask(sub.NotifyTaskID)
		if errors.Is(err, durable.ErrNotFound) {
			isBackground = true
		} else if err != nil {
			return err
		} else if waiter.Status.Terminal() {
			isBackground = true
		}
	}
	if isBackground && sub.Status != durable.SubmissionCanceled {
		parentConv := rec.ParentID
		if parentConv == "" {
			parentConv = durable.RootConversationID
		}
		var body string
		if sub.Status == durable.SubmissionCompleted {
			body = fmt.Sprintf("[subagent_result id=%s turn=%d status=completed]\n%s", rec.ID, turn, truncated)
		} else {
			body = fmt.Sprintf("[subagent_result id=%s turn=%d status=%s error=%s]\n%s", rec.ID, turn, status, sub.Error, truncated)
		}
		if err := durablesession.EnqueueFollowUpKeepTx(tx, parentConv, body); err != nil {
			return err
		}
	}

	metaKey := sub.ConversationID + "\x00" + sub.TurnKey
	meta := settledChildMeta{
		parentID: rec.ParentID,
		workDir:  rec.WorkDir,
		turn:     turn,
	}
	tx.AfterCommit(func() {
		m.notifiedMu.Lock()
		if m.settledMeta == nil {
			m.settledMeta = make(map[string]settledChildMeta)
		}
		m.settledMeta[metaKey] = meta
		m.notifiedMu.Unlock()
	})
	return nil
}

// onChildSettled emits post-commit trace and SubagentStop hook notifications.
func (m *TreeManager) onChildSettled(sub durable.TurnSubmission, summary string) {
	root := m.session()
	metaKey := sub.ConversationID + "\x00" + sub.TurnKey
	m.notifiedMu.Lock()
	meta, hasMeta := m.settledMeta[metaKey]
	delete(m.settledMeta, metaKey)
	m.notifiedMu.Unlock()

	parentID := meta.parentID
	workDir := meta.workDir
	turn := meta.turn
	if !hasMeta || turn <= 0 {
		turn = parseSubagentTurnNumber(sub.TurnKey)
	}
	cfg := m.config()
	truncated := truncateSummary(summary, cfg.MaxOutputBytes)
	parentLabel := parentLabelFor(parentID)
	traceID := m.traceIDForSession(root, "")
	status := string(sub.Status)

	m.recordTrace(root, trace.Event{
		Kind:          "subagent_complete",
		TaskID:        int64(sub.GenerationID),
		StepID:        sub.TurnKey,
		TraceID:       traceID,
		AgentID:       sub.ConversationID,
		ParentAgentID: parentLabel,
		Phase:         fmt.Sprintf("turn:%d", turn),
		Status:        status,
		Engine:        string(EngineDurable),
	})
	if root != nil {
		if err := root.CloseChild(sub.ConversationID); err != nil {
			slog.Warn("orchestrate: close settled child", "conversation_id", sub.ConversationID, "error", err)
		}
		// Post-commit only: the settlement above is already durable, so the
		// subscriber cannot observe an unsettled turn.
		m.emitSubagentEnd(root, sub, workDir)
	}
	m.notifySubagentStopForSession(root, sub.ConversationID, parentLabel, turn, status, truncated, sub.Error, workDir, traceID)
}

// stageSubagentLifecycle records metadata for a subagent generation before its
// admitting transaction commits, so a fast background settlement can never emit
// EventSubagentEnd ahead of EventSubagentStart or lose the full prompt title.
func (m *TreeManager) stageSubagentLifecycle(genID durable.TaskID, agentID, title, cwd string) {
	if genID == 0 {
		return
	}
	m.lifecycleMu.Lock()
	if m.subagentEvents == nil {
		m.subagentEvents = make(map[durable.TaskID]subagentGenLifecycle)
	}
	m.subagentEvents[genID] = subagentGenLifecycle{
		agentID: agentID,
		title:   title,
		cwd:     cwd,
	}
	m.lifecycleMu.Unlock()
}

// discardSubagentLifecycle removes staged metadata if the admitting transaction
// rolled back.
func (m *TreeManager) discardSubagentLifecycle(genID durable.TaskID) {
	if genID == 0 {
		return
	}
	m.lifecycleMu.Lock()
	delete(m.subagentEvents, genID)
	m.lifecycleMu.Unlock()
}

// emitSubagentStart publishes EventSubagentStart once after commit. If a fast
// child already settled and emitted both Start and End, this cleans up the
// tombstone without double-emitting.
func (m *TreeManager) emitSubagentStart(root *durablesession.Session, genID durable.TaskID, agentID, title, cwd string) {
	if root == nil || genID == 0 {
		return
	}
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	entry, ok := m.subagentEvents[genID]
	if ok && entry.settled {
		delete(m.subagentEvents, genID)
		return
	}
	if ok && entry.started {
		return
	}
	if !ok {
		entry = subagentGenLifecycle{agentID: agentID, title: title, cwd: cwd}
	}
	entry.started = true
	if m.subagentEvents == nil {
		m.subagentEvents = make(map[durable.TaskID]subagentGenLifecycle)
	}
	m.subagentEvents[genID] = entry
	root.EmitEvent(agent.Event{
		Type:       agent.EventSubagentStart,
		SubagentID: entry.agentID,
		Title:      entry.title,
		CWD:        entry.cwd,
	})
}

// emitSubagentEnd publishes EventSubagentEnd after commit, emitting the paired
// EventSubagentStart first if the child settled faster than its spawner returned.
func (m *TreeManager) emitSubagentEnd(root *durablesession.Session, sub durable.TurnSubmission, workDir string) {
	if root == nil {
		return
	}
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	title := ""
	cwd := workDir
	if entry, ok := m.subagentEvents[sub.GenerationID]; ok {
		title = entry.title
		if cwd == "" {
			cwd = entry.cwd
		}
		if !entry.started {
			root.EmitEvent(agent.Event{
				Type:       agent.EventSubagentStart,
				SubagentID: entry.agentID,
				Title:      entry.title,
				CWD:        entry.cwd,
			})
			entry.started = true
			entry.settled = true
			m.subagentEvents[sub.GenerationID] = entry
		} else {
			delete(m.subagentEvents, sub.GenerationID)
		}
	}
	root.EmitEvent(agent.Event{
		Type:       agent.EventSubagentEnd,
		SubagentID: sub.ConversationID,
		Title:      title,
		CWD:        cwd,
		StopReason: mapSubagentStopReason(sub.Status),
		Error:      sub.Error,
	})
}

// subagentTitle renders a short readable title for a subagent lifecycle event:
// the role and id followed by the truncated first line of its prompt.
func subagentTitle(agentID, role, prompt string) string {
	label := strings.TrimSpace(agentID)
	if role = strings.TrimSpace(role); role != "" {
		label = role + " " + label
	}
	line := strings.TrimSpace(prompt)
	if idx := strings.IndexByte(line, '\n'); idx >= 0 {
		line = strings.TrimSpace(line[:idx])
	}
	if line == "" {
		return label
	}
	const maxTitlePromptRunes = 80
	if runes := []rune(line); len(runes) > maxTitlePromptRunes {
		line = string(runes[:maxTitlePromptRunes]) + "..."
	}
	return label + ": " + line
}

// mapSubagentStopReason maps a settled child submission onto an ACP stop reason.
func mapSubagentStopReason(status durable.SubmissionStatus) string {
	switch status {
	case durable.SubmissionCompleted:
		return "end_turn"
	case durable.SubmissionCanceled:
		return "cancelled"
	default:
		return "error"
	}
}

func lastAssistantText(messages []agent.Message, limit int) (string, bool) {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role != "assistant" {
			continue
		}
		var b strings.Builder
		for _, block := range messages[i].Content {
			if block.Type == "text" && block.Text != "" {
				if b.Len() > 0 {
					b.WriteByte('\n')
				}
				b.WriteString(block.Text)
			}
		}
		text := b.String()
		if limit > 0 && len(text) > limit {
			return text[:limit] + "\n[truncated]", true
		}
		return text, false
	}
	return "", false
}

// DefaultJournalDir returns the default file journal directory derived from a
// persisted session database path.
func DefaultJournalDir(dbPath string) string {
	return strings.TrimSuffix(dbPath, filepath.Ext(dbPath)) + ".journal"
}

func filterChildBuiltinNames(desired []string, cfg TreeConfig) []string {
	if cfg.ParentNoBuiltins {
		return nil
	}
	if cfg.ParentAllowedTools == nil {
		return desired
	}
	allowed := make(map[string]bool, len(cfg.ParentAllowedTools))
	for _, n := range cfg.ParentAllowedTools {
		allowed[n] = true
	}
	out := make([]string, 0, len(desired))
	for _, n := range desired {
		if allowed[n] {
			out = append(out, n)
		}
	}
	return out
}

// BuildChildToolCatalog checks recovery candidates against the same persisted
// ancestry and current root ceiling as the live child resolver.
func (m *TreeManager) BuildChildToolCatalog(ctx context.Context, records map[string]SubagentRecord, id string) ([]agent.Tool, func() error, error) {
	cfg := m.config()
	if _, _, err := childCeiling(SubagentTreeState{Agents: records}, cfg, id); err != nil {
		return nil, nil, err
	}
	return m.buildChildToolsWithCloser(ctx, nil, records[id], cfg)
}

func (m *TreeManager) buildChildToolsWithCloser(ctx context.Context, root *durablesession.Session, rec SubagentRecord, cfg TreeConfig) ([]agent.Tool, func() error, error) {
	if err := checkChildPolicy(rootChildCeiling(cfg), subagentPolicy{sandbox: rec.Sandbox, network: rec.Network}); err != nil {
		return nil, nil, err
	}
	readOnlyChild := rec.Sandbox == readOnly
	mode := codingtools.ModeExecute
	sandbox := codingtools.WorkspaceWriteSandboxPolicy(rec.WorkDir, rec.Network, cfg.ParentReadableRoots)
	switch rec.Sandbox {
	case readOnly:
		mode = codingtools.ModeReadOnly
		sandbox = codingtools.ReadOnlySandboxPolicy(rec.WorkDir, cfg.ParentReadableRoots)
	case dangerFullAccess:
		// Inherit host write access for bash while retaining kernel enforcement
		// of session storage protections and the requested network boundary.
		sandbox.WritableRoots = []string{string(filepath.Separator)}
	}
	names, err := codingtools.ToolNames(mode)
	if err != nil {
		return nil, nil, err
	}
	names = filterChildBuiltinNames(names, cfg)
	var journal *filejournal.Journal
	if slices.Contains(names, "edit") {
		journal, err = m.rootJournal(ctx, root, cfg)
		if err != nil {
			return nil, nil, err
		}
	}
	db, journalDir := cfg.SessionDB, cfg.JournalDir
	if db == "" && root != nil {
		db = root.Path()
	}
	if journalDir == "" {
		switch {
		case journal != nil:
			journalDir = journal.StateDir()
		case cfg.Journal != nil:
			journalDir = cfg.Journal.StateDir()
		case db != "":
			journalDir = DefaultJournalDir(db)
		default:
			journalDir = cfg.StateDir
		}
	}
	sandbox.ProtectedPaths, err = sandboxfactory.ProtectedPaths(ctx, db, journalDir)
	if err != nil {
		return nil, nil, err
	}
	sandbox.ProtectRuntimeFiles = true
	sandbox.OptionalDenyRead = append(sandbox.OptionalDenyRead, cfg.ExtraOptionalDenyRead...)
	built, err := sandboxfactory.Build(ctx, sandboxfactory.Config{
		Policy: sandbox, Names: names, Journal: journal, Runner: cfg.SandboxRunnerFactory,
	})
	if err != nil {
		return nil, nil, err
	}
	tools := codingtools.WithBackground(built.Tools, built.Backend, codingtools.ProcessScope{
		Manager: cfg.Processes, RootAlias: cfg.ProcessRootAlias, RootID: func() string {
			if root != nil {
				return root.SessionID()
			}
			return ""
		}, Owner: rec.ID,
		WorkDir: rec.WorkDir, Sandbox: rec.Sandbox, Network: rec.Network,
		AcquireWrite: childBackgroundWriteGuard(readOnlyChild),
		CheckStart:   m.checkChildProcessStart(root, rec.ID, cfg.ParentReadableRoots),
	})
	tools = append(tools, mcpclient.ApplyDeferredProxy(cfg.MCPTools, readOnlyChild, mcpclient.DeferredOptions{})...)
	tools = append(tools, cfg.ExtraChildTools...)
	if rec.Depth < cfg.MaxDepth {
		tools = append(tools, m.toolsForCaller(callerScope{
			agentID: rec.ID, depth: rec.Depth, rootSession: root,
		})...)
	}
	return tools, built.Backend.Close, nil
}

func (m *TreeManager) checkChildProcessStart(root *durablesession.Session, id string, readableRoots []string) func(context.Context) error {
	return func(ctx context.Context) error {
		if root == nil {
			return errors.New("orchestrate: no live root session")
		}
		cfg := m.config()
		if !slices.Equal(readableRoots, cfg.ParentReadableRoots) || len(filterChildBuiltinNames([]string{"bash"}, cfg)) == 0 {
			return errors.New("orchestrate: child bash scope changed during the turn")
		}
		return root.Transaction(ctx, func(tx *durable.Tx) error {
			state, err := readTreeStateTx(tx)
			if err != nil {
				return err
			}
			rec, ok := state.Agents[id]
			if !ok || rec.Cancelled {
				return fmt.Errorf("orchestrate: subagent %q is canceled", id)
			}
			_, _, err = childCeiling(state, cfg, id)
			return err
		})
	}
}

// Writable background processes are initially restricted to root sessions.
func childBackgroundWriteGuard(readOnly bool) func(context.Context) (func() error, error) {
	if readOnly {
		return nil
	}
	return func(context.Context) (func() error, error) {
		return nil, errors.New("writable background bash requires the root conversation")
	}
}

// CancelSubtree durably cancels targetID and all of its descendants from the root scope.
func (m *TreeManager) CancelSubtree(ctx context.Context, targetID, reason string) ([]string, error) {
	return m.CancelSubtreeForCaller(ctx, "", targetID, reason)
}

// CancelSubtreeForCaller durably cancels targetID and all of its descendants on
// behalf of callerAgentID ("" for the root session).
func (m *TreeManager) CancelSubtreeForCaller(ctx context.Context, callerAgentID, targetID, reason string) ([]string, error) {
	return m.cancelSubtreeOnSession(ctx, m.session(), callerAgentID, targetID, reason)
}

func (m *TreeManager) cancelSubtreeOnSession(ctx context.Context, root *durablesession.Session, callerAgentID, targetID, reason string) ([]string, error) {
	if root == nil {
		return nil, errors.New("orchestrate: tree manager not attached")
	}
	return m.cancelTree(ctx, root, callerAgentID, targetID, reason, false)
}

// CancelAllActive cancels every currently active subagent (both foreground and
// background) across the entire subagent tree.
func (m *TreeManager) CancelAllActive(ctx context.Context, reason string) error {
	return m.cancelAllActiveForSession(ctx, m.session(), reason)
}

func (m *TreeManager) cancelAllActiveForSession(ctx context.Context, root *durablesession.Session, reason string) error {
	if root == nil {
		return nil
	}
	_, err := m.cancelTree(ctx, root, "", durable.RootConversationID, reason, true)
	return err
}

func (m *TreeManager) cancelTree(ctx context.Context, root *durablesession.Session, callerID, targetID, reason string, activeOnly bool) ([]string, error) {
	if callerID != "" && callerID == targetID {
		return nil, fmt.Errorf("orchestrate: subagent %q cannot cancel itself", callerID)
	}
	if reason == "" {
		reason = "canceled"
	}
	type canceledAgent struct {
		rec  SubagentRecord
		turn int
	}
	var canceled []canceledAgent
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		var ids []string
		if activeOnly {
			for id := range state.Agents {
				ids = append(ids, id)
			}
		} else {
			if _, ok := state.Agents[targetID]; !ok {
				return fmt.Errorf("orchestrate: subagent %q not found", targetID)
			}
			if callerID != "" && !isStrictDescendant(state.Agents, callerID, targetID) {
				return fmt.Errorf("orchestrate: subagent %q is not authorized to cancel %q (not a descendant)", callerID, targetID)
			}
			ids = collectSubtreeIDs(state.Agents, targetID)
		}
		if _, err := tx.CancelConversationSubtree(targetID, reason, !activeOnly); err != nil {
			return err
		}
		now := root.Now()
		for _, id := range ids {
			rec := state.Agents[id]
			view, err := readTurnViewTx(tx, rec)
			if err != nil {
				return err
			}
			running := view.running() && !rec.Cancelled
			if activeOnly && !running {
				continue
			}
			item := canceledAgent{rec: rec}
			if running {
				item.turn = view.Turn
			}
			canceled = append(canceled, item)
			rec.Cancelled, rec.UpdatedAt = true, now
			state.Agents[id] = rec
		}
		if len(canceled) == 0 {
			return nil
		}
		return writeTreeStateTx(tx, state)
	}); err != nil {
		return nil, err
	}
	if len(canceled) == 0 {
		return nil, nil
	}
	root.EnsureBackgroundScheduler()
	var ids []string
	var cleanupErr error
	cfg := m.config()
	processRoot := cfg.ProcessRootAlias
	if processRoot == "" {
		processRoot = root.SessionID()
	}
	traceID := m.traceIDForSession(root, "")
	for _, item := range canceled {
		rec := item.rec
		ids = append(ids, rec.ID)
		if err := root.CloseChild(rec.ID); err != nil {
			slog.Warn("orchestrate: close canceled child", "conversation_id", rec.ID, "error", err)
		}
		if cfg.Processes != nil && processRoot != "" {
			cleanupErr = errors.Join(cleanupErr, cfg.Processes.Stop(context.WithoutCancel(ctx), processRoot, func(info procmanager.Info) bool {
				return info.Owner == rec.ID
			}))
		}
		parentLabel := parentLabelFor(rec.ParentID)
		if !activeOnly {
			m.recordTrace(root, trace.Event{
				Kind: "subagent_cancel", TraceID: traceID, AgentID: rec.ID, ParentAgentID: parentLabel,
				Phase: "cancel", Status: "canceled", Engine: string(EngineDurable),
			})
		}
		if item.turn != 0 {
			m.notifySubagentStopForSession(root, rec.ID, parentLabel, item.turn, "canceled", "", reason, rec.WorkDir, traceID)
		}
	}
	return ids, cleanupErr
}

func (m *TreeManager) traceIDForSession(root *durablesession.Session, explicit string) string {
	if explicit != "" {
		return explicit
	}
	if root != nil {
		return root.TraceID()
	}
	return ""
}

func (m *TreeManager) recordTrace(root *durablesession.Session, ev trace.Event) {
	cfg := m.config()
	if cfg.Trace == nil {
		return
	}
	if root != nil {
		ev.SessionID = root.SessionID()
	}
	if ev.ConversationID == "" {
		ev.ConversationID = ev.AgentID
	}
	if err := cfg.Trace.Record(ev); err != nil {
		slog.Warn("orchestrate: record trace", "kind", ev.Kind, "conversation_id", ev.ConversationID, "error", err)
	}
}

type childPreToolPolicyHooks struct {
	parent durablesession.HookMiddleware
	check  func(string) error
}

func (w childPreToolPolicyHooks) PreToolFailPolicy() durablesession.FailPolicy {
	return durablesession.FailClosed
}

func (w childPreToolPolicyHooks) SessionStart(context.Context, durablesession.SessionStartEvent) (durablesession.SessionStartResult, error) {
	return durablesession.SessionStartResult{}, nil
}

func (w childPreToolPolicyHooks) BeforePrompt(context.Context, durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
	return durablesession.BeforePromptResult{}, nil
}

func (w childPreToolPolicyHooks) PreToolUse(ctx context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
	if err := w.check(ev.ToolName); err != nil {
		return durablesession.PreToolUseResult{}, err
	}
	if w.parent == nil {
		return durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}, nil
	}
	result, err := w.parent.PreToolUse(ctx, ev)
	if err == nil && (result.Decision == "" || result.Decision == durablesession.PreToolAllow) {
		// A user approval or shell hook may have waited while policy changed.
		if scopeErr := w.check(ev.ToolName); scopeErr != nil {
			return durablesession.PreToolUseResult{}, scopeErr
		}
	}
	return result, err
}

func (w childPreToolPolicyHooks) PostToolUse(context.Context, durablesession.PostToolUseEvent) (durablesession.PostToolUseResult, error) {
	return durablesession.PostToolUseResult{}, nil
}

func (w childPreToolPolicyHooks) TurnEnd(context.Context, durablesession.TurnEndEvent) error {
	return nil
}

func (w childPreToolPolicyHooks) SubagentStop(context.Context, durablesession.SubagentStopEvent) error {
	return nil
}

type childScopeBindableHooks interface {
	WithChildScope(string, string, func(string) agent.Tool) durablesession.HookMiddleware
}

func (m *TreeManager) childHooks(root *durablesession.Session, cfg TreeConfig, rec SubagentRecord, childTools []agent.Tool) durablesession.HookMiddleware {
	parent := cfg.Hooks
	if parent == nil && root != nil {
		parent = root.Hooks()
	}
	if bindable, ok := parent.(childScopeBindableHooks); ok {
		tools := slices.Clone(childTools)
		parent = bindable.WithChildScope(rec.ID, rec.Sandbox, func(name string) agent.Tool {
			for _, tl := range tools {
				if tl != nil && tl.Spec().Name == name {
					return tl
				}
			}
			return nil
		})
	}
	return childPreToolPolicyHooks{parent: parent, check: func(name string) error {
		current := m.config()
		if err := checkChildPolicy(rootChildCeiling(current), subagentPolicy{sandbox: rec.Sandbox, network: rec.Network}); err != nil {
			return err
		}
		switch name {
		case "read", "edit", "bash", "bash_io":
			if name == "bash_io" {
				name = "bash"
			}
			if len(filterChildBuiltinNames([]string{name}, current)) == 0 {
				return fmt.Errorf("orchestrate: child tool %q exceeds current parent tool ceiling", name)
			}
		}
		return nil
	}}
}

func (m *TreeManager) notifySubagentStopForSession(root *durablesession.Session, subagentID, parentID string, turn int, status, summary, errMsg, workDir, traceID string) {
	eventID := fmt.Sprintf("%s:turn:%d:%s", subagentID, turn, status)
	dedupKey := fmt.Sprintf("%p:%s", root, eventID)
	m.notifiedMu.Lock()
	if m.notifiedStops == nil {
		m.notifiedStops = make(map[string]bool)
	}
	if m.notifiedStops[dedupKey] {
		m.notifiedMu.Unlock()
		return
	}
	m.notifiedStops[dedupKey] = true
	m.notifiedMu.Unlock()

	sessionID := ""
	if root != nil {
		sessionID = root.SessionID()
	}
	ev := durablesession.SubagentStopEvent{
		SessionID:     sessionID,
		EventID:       eventID,
		SubagentID:    subagentID,
		ParentAgentID: parentID,
		Turn:          turn,
		Status:        status,
		Summary:       summary,
		Error:         errMsg,
		CWD:           workDir,
		TraceID:       traceID,
	}
	cfg := m.config()
	if root != nil {
		if cfg.Hooks != nil {
			root.NotifySubagentStopWithHooks(context.Background(), cfg.Hooks, ev)
			return
		}
		root.NotifySubagentStop(context.Background(), ev)
		return
	}
	if cfg.Hooks != nil {
		hooks := cfg.Hooks
		go func() {
			notifyCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			started := time.Now()
			err := hooks.SubagentStop(notifyCtx, ev)
			dur := time.Since(started).Milliseconds()
			if err != nil {
				m.recordTrace(root, trace.Event{
					Kind:          "hook_degraded",
					Phase:         "SubagentStop",
					TraceID:       traceID,
					AgentID:       subagentID,
					ParentAgentID: parentID,
					Disposition:   string(durablesession.FailOpen),
					Status:        status,
					DurationMS:    dur,
					ErrorKind:     "hook_error",
				})
				return
			}
			m.recordTrace(root, trace.Event{
				Kind:          "hook_run",
				Phase:         "SubagentStop",
				TraceID:       traceID,
				AgentID:       subagentID,
				ParentAgentID: parentID,
				Disposition:   "notified",
				Status:        status,
				DurationMS:    dur,
			})
		}()
	}
}
