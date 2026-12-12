package orchestrate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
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
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/trace"
)

// TreeConfig configures a durable tree subagent manager attached to one root session.
type TreeConfig struct {
	Pool                     *Pool
	Provider                 agent.Provider
	Model                    string
	System                   string
	WorkDir                  string
	ParentMode               string // "readonly" | "sandbox" | "container" | "host" (default "host")
	ParentSandboxMode        string // "" (legacy) | "read-only" | "workspace-write" | "danger-full-access"
	ParentSandboxBackend     string // "" | "os" | "docker"
	ParentNetworkAccess      bool
	ParentSandboxImage       string
	ParentReadableRoots      []string
	ParentAllowedTools       []string // nil = unrestricted; non-nil = exact built-in tool ceiling inherited from parent
	ParentNoBuiltins         bool
	MaxDepth                 int // default 1
	MaxTurns                 int // default 16 per subagent turn
	MaxOutputBytes           int // default 16 KiB
	MCPTools                 []agent.Tool
	ExtraChildTools          []agent.Tool
	Trace                    *trace.Recorder
	Hooks                    durablesession.HookMiddleware
	SessionDB, JournalDir    string               // persisted paths used for child sandbox policy identity
	Journal                  *filejournal.Journal // shared root journal for writable subagents
	StateDir                 string               // fallback root journal dir when Journal is nil and session is in-memory
	SandboxRunnerFactory     func(policy codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error)
	EnableSandboxedSubagents bool
	EnableV3Roles            bool // enables SchemaVersion 3 ("explorer" / "worker")
	SchemaVersion            int  // 0/1 preserves v1 golden schema; 2 exposes "sandbox"; 3 exposes "explorer"/"worker"
}

// TreeRuntimePolicy updates the parent runtime's monotonic security ceiling
// inherited by explorer/worker subagents (used on startup and mode switches).
type TreeRuntimePolicy struct {
	ParentMode           string
	ParentSandboxMode    string
	ParentSandboxBackend string
	ParentNetworkAccess  bool
	ParentSandboxImage   string
	ParentReadableRoots  []string
	ParentAllowedTools   []string
	ParentNoBuiltins     bool
	EnableV3Roles        bool
	SchemaVersion        int
}

func (cfg TreeConfig) effectiveSchemaVersion() int {
	if cfg.SchemaVersion == 1 {
		return 1
	}
	if cfg.SchemaVersion >= 3 || cfg.EnableV3Roles {
		return 3
	}
	if cfg.SchemaVersion >= 2 || cfg.EnableSandboxedSubagents {
		return 2
	}
	return 1
}

// TreeManager coordinates a persistent tree of durable subagent conversations
// stored directly in the root session's SQLite database.
type TreeManager struct {
	mu               sync.RWMutex
	cfg              TreeConfig
	rootSession      *durablesession.Session
	sessionDetachers map[*durablesession.Session]func()
	sharedJournal    *filejournal.Journal

	notifiedMu    sync.Mutex
	notifiedStops map[string]bool
	settledMeta   map[string]settledChildMeta
}

type settledChildMeta struct {
	parentID string
	workDir  string
	turn     int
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
	if cfg.ParentMode == "" {
		cfg.ParentMode = "host"
	}
	if cfg.Pool == nil {
		allowed := codingtools.ModeReadOnly
		if effectiveParentSandboxMode(cfg) != "read-only" {
			allowed = codingtools.ModeExecute
		}
		cfg.Pool = NewPool(PoolConfig{
			MaxConcurrency: 4,
			AllowedMode:    allowed,
			MaxOutputBytes: cfg.MaxOutputBytes,
			Trace:          cfg.Trace,
		})
	}
	return &TreeManager{
		cfg:              cfg,
		sessionDetachers: make(map[*durablesession.Session]func()),
		notifiedStops:    make(map[string]bool),
		settledMeta:      make(map[string]settledChildMeta),
	}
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
	m.mu.Unlock()
	return nil
}

// UpdateConfig dynamically updates provider, model, parent mode, workDir, and MCP tools.
func (m *TreeManager) UpdateConfig(provider agent.Provider, model, parentMode, workDir string, mcpTools []agent.Tool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if provider != nil {
		m.cfg.Provider = provider
	}
	if strings.TrimSpace(model) != "" {
		m.cfg.Model = model
	}
	if parentMode != "" {
		m.cfg.ParentMode = parentMode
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
	if p.ParentMode != "" {
		m.cfg.ParentMode = p.ParentMode
	}
	m.cfg.ParentSandboxMode = p.ParentSandboxMode
	m.cfg.ParentSandboxBackend = p.ParentSandboxBackend
	m.cfg.ParentNetworkAccess = p.ParentNetworkAccess
	m.cfg.ParentSandboxImage = p.ParentSandboxImage
	m.cfg.ParentReadableRoots = slices.Clone(p.ParentReadableRoots)
	if p.ParentAllowedTools != nil {
		m.cfg.ParentAllowedTools = slices.Clone(p.ParentAllowedTools)
	} else {
		m.cfg.ParentAllowedTools = nil
	}
	m.cfg.ParentNoBuiltins = p.ParentNoBuiltins
	m.cfg.EnableV3Roles = p.EnableV3Roles
	m.cfg.SchemaVersion = p.SchemaVersion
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

// SetHooks updates the hook middleware inherited by writable subagents (PreToolUse policy)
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

func (m *TreeManager) rootJournal(root *durablesession.Session, cfg TreeConfig) (*filejournal.Journal, error) {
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
	if root != nil && strings.TrimSpace(root.Path()) != "" {
		abs, err := filepath.Abs(root.Path())
		if err != nil {
			return nil, err
		}
		journalDir = defaultRootJournalDir(abs)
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
	return m.toolsForCaller(callerScope{agentID: "", depth: 0})
}

type callerScope struct {
	agentID     string // "" for root
	depth       int
	mode        string // empty means read from current TreeConfig.ParentMode
	workDir     string // empty means read from current TreeConfig.WorkDir
	rootSession *durablesession.Session
}

func (m *TreeManager) resolveCaller(scope callerScope) (agentID string, depth int, mode, workDir string) {
	cfg := m.config()
	agentID = scope.agentID
	depth = scope.depth
	mode = scope.mode
	if mode == "" {
		mode = cfg.ParentMode
	}
	workDir = scope.workDir
	if workDir == "" {
		workDir = cfg.WorkDir
	}
	return agentID, depth, mode, workDir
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
	var (
		rec   SubagentRecord
		found bool
	)
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		rec, found = state.Agents[convID]
		return nil
	}); err != nil {
		return durablesession.ChildSpec{}, err
	}
	if !found {
		return durablesession.ChildSpec{}, fmt.Errorf("orchestrate: subagent %q not found", convID)
	}

	cfg := m.config()
	callerCheckMode := cfg.ParentMode
	if cfg.ParentSandboxMode != "" {
		callerCheckMode = cfg.ParentSandboxMode
	}
	if err := checkSubagentModeAllowedWithConfig(callerCheckMode, cfg, rec.Mode, true, true); err != nil {
		return durablesession.ChildSpec{}, err
	}
	if cfg.Provider == nil || strings.TrimSpace(cfg.Model) == "" {
		return durablesession.ChildSpec{}, fmt.Errorf("orchestrate: subagent %q requires provider and model", convID)
	}

	childTools, closer, err := m.buildChildToolsWithCloser(ctx, root, rec, cfg)
	if err != nil {
		return durablesession.ChildSpec{}, err
	}

	childSystem := cfg.System
	if deferredBlock := mcpclient.FormatDeferredCatalogBlock(childTools); deferredBlock != "" && !strings.Contains(childSystem, "<deferred_mcp_tools>") {
		if childSystem != "" {
			childSystem += "\n\n"
		}
		childSystem += deferredBlock + "\nUse mcp_tool_search to inspect input schemas and mcp_tool_call to execute tools listed in <deferred_mcp_tools>."
	}

	var policyHooks durablesession.HookMiddleware
	if isWritableSubagentMode(rec.Mode) {
		policyHooks = parentPolicyHooks(root, cfg)
	}

	return durablesession.ChildSpec{
		Config: sdk.Config{
			Provider: cfg.Provider,
			Model:    cfg.Model,
			System:   childSystem,
			Tools:    childTools,
			CWD:      rec.WorkDir,
		},
		Hooks:    policyHooks,
		Trace:    cfg.Trace,
		MaxTurns: cfg.MaxTurns,
		Close:    closer,
	}, nil
}

// onChildSettleTx updates SubagentTreeState and releases write leases inside the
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
		return nil
	}
	cfg := m.config()
	turn := parseSubagentTurnNumber(sub.TurnKey)
	if turn <= 0 {
		turn = rec.ActiveTurn
	}
	truncated := truncateSummary(summary, cfg.MaxOutputBytes)
	status := string(sub.Status)
	now := time.Now().UTC()
	if root := m.session(); root != nil {
		now = root.Now()
	}

	rec.Running = false
	if sub.Status == durable.SubmissionCanceled {
		rec.Cancelled = true
	}
	if turn >= rec.LastTurn {
		rec.LastTurn = turn
		rec.LastStatus = status
		rec.LastSummary = truncated
		rec.LastError = sub.Error
	}
	if rec.ActiveTaskID == sub.GenerationID || rec.ActiveKey == sub.TurnKey {
		rec.ActiveTaskID = 0
		rec.ActiveKey = ""
	}
	rec.UpdatedAt = now
	state.Agents[rec.ID] = rec
	if err := tx.DeleteWriteLeasesByConversation(rec.ID); err != nil {
		return err
	}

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

	m.recordTrace(trace.Event{
		Kind:          "subagent_complete",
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
	}
	m.notifySubagentStopForSession(root, sub.ConversationID, parentLabel, turn, status, truncated, sub.Error, workDir, traceID)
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

func (m *TreeManager) buildChildTools(ctx context.Context, root *durablesession.Session, rec SubagentRecord, cfg TreeConfig) ([]agent.Tool, error) {
	tools, _, err := m.buildChildToolsWithCloser(ctx, root, rec, cfg)
	return tools, err
}

func defaultRootJournalDir(dbPath string) string {
	return strings.TrimSuffix(dbPath, filepath.Ext(dbPath)) + ".journal"
}

func appendSubagentProtectedPaths(policy *codingtools.SandboxPolicy, dbPath, journalDir string) error {
	if strings.TrimSpace(dbPath) == "" {
		return errors.New("orchestrate: child sandbox requires the session database path")
	}
	db, err := filepath.Abs(dbPath)
	if err != nil {
		return err
	}
	if strings.TrimSpace(journalDir) == "" {
		journalDir = defaultRootJournalDir(db)
	}
	journal, err := filepath.Abs(journalDir)
	if err != nil {
		return err
	}
	// Match filejournal.Open for existing journals, including workspace links.
	if resolved, err := filepath.EvalSymlinks(journal); err == nil {
		journal = resolved
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	policy.ProtectedPaths = append(policy.ProtectedPaths, db, db+"-wal", db+"-shm",
		db+".dura-owner.lock", db+".name", db+".subagents", journal)
	return nil
}

func protectChildSandbox(policy *codingtools.SandboxPolicy, root *durablesession.Session, cfg TreeConfig, j *filejournal.Journal) error {
	db, journalDir := cfg.SessionDB, cfg.JournalDir
	if root != nil {
		db, journalDir = root.Path(), j.StateDir()
		if db == "" { // An in-memory session has only the journal to protect.
			policy.ProtectedPaths = append(policy.ProtectedPaths, journalDir)
			return nil
		}
	}
	return appendSubagentProtectedPaths(policy, db, journalDir)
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

// BuildChildToolCatalog constructs the live tool catalog for rec using the same
// builder as resolveChild, without requiring an attached live session.
func (m *TreeManager) BuildChildToolCatalog(ctx context.Context, rec SubagentRecord) ([]agent.Tool, func() error, error) {
	return m.buildChildToolsWithCloser(ctx, nil, rec, m.config())
}

func (m *TreeManager) buildChildToolsWithCloser(ctx context.Context, root *durablesession.Session, rec SubagentRecord, cfg TreeConfig) ([]agent.Tool, func() error, error) {
	var (
		tools  []agent.Tool
		closer func() error
	)
	callerCheckMode := cfg.ParentMode
	if cfg.ParentSandboxMode != "" {
		callerCheckMode = cfg.ParentSandboxMode
	}
	switch rec.Mode {
	case "readonly", "explorer":
		backend, err := newConfinedSubagentBackendWithReadableRoots(rec.WorkDir, true, cfg.ParentReadableRoots)
		if err != nil {
			return nil, nil, err
		}
		names, err := codingtools.ToolNames(codingtools.ModeReadOnly)
		if err != nil {
			return nil, nil, err
		}
		names = filterChildBuiltinNames(names, cfg)
		if len(names) > 0 {
			built, err := codingtools.NewWithBackend(backend, names)
			if err != nil {
				return nil, nil, err
			}
			tools = append(tools, built...)
		}
		tools = append(tools, mcpclient.ApplyDeferredProxy(cfg.MCPTools, true, mcpclient.DeferredOptions{})...)
	case "host":
		if err := checkSubagentModeAllowedWithConfig(callerCheckMode, cfg, rec.Mode, true, true); err != nil {
			return nil, nil, err
		}
		backend, err := newConfinedSubagentBackendWithReadableRoots(rec.WorkDir, false, cfg.ParentReadableRoots)
		if err != nil {
			return nil, nil, err
		}
		names := filterChildBuiltinNames([]string{"read", "write", "edit"}, cfg)
		if len(names) > 0 {
			built, err := codingtools.NewWithBackend(backend, names)
			if err != nil {
				return nil, nil, err
			}
			j, err := m.rootJournal(root, cfg)
			if err != nil {
				return nil, nil, err
			}
			tools = append(tools, wrapSubagentJournalTools(built, backend, j)...)
		}
	case "sandbox":
		if err := checkSubagentModeAllowedWithConfig(callerCheckMode, cfg, rec.Mode, true, true); err != nil {
			return nil, nil, err
		}
		j, err := m.rootJournal(root, cfg)
		if err != nil {
			return nil, nil, err
		}
		policy := codingtools.DefaultSandboxPolicy(rec.WorkDir)
		if err := protectChildSandbox(&policy, root, cfg, j); err != nil {
			return nil, nil, err
		}
		policy.AllowNetwork = cfg.ParentNetworkAccess
		policy.ReadableRoots = slices.Clone(cfg.ParentReadableRoots)
		sbxBackend := effectiveParentSandboxBackend(cfg)
		if sbxBackend == "docker" {
			policy.DockerImageRef = strings.TrimSpace(cfg.ParentSandboxImage)
		}
		norm, err := codingtools.NormalizeSandboxPolicy(policy)
		if err != nil {
			return nil, nil, err
		}
		var runner codingtools.CommandRunner
		if cfg.SandboxRunnerFactory != nil {
			runner, err = cfg.SandboxRunnerFactory(norm)
		} else if sbxBackend == "docker" {
			runner, err = codingtools.NewDockerSandboxRunner(ctx, norm, codingtools.DockerRunnerOptions{
				Image:     norm.DockerImageRef,
				SessionID: rec.ID,
			})
		} else {
			runner, err = codingtools.NewOSSandboxRunner(norm)
		}
		if err != nil {
			return nil, nil, err
		}
		backend, err := newSandboxedSubagentBackend(rec.WorkDir, runner, policy)
		if err != nil {
			return nil, nil, errors.Join(err, runner.Close())
		}
		names, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			return nil, nil, errors.Join(err, backend.Close())
		}
		names = filterChildBuiltinNames(names, cfg)
		if len(names) > 0 {
			built, err := codingtools.NewWithBackend(backend, names)
			if err != nil {
				return nil, nil, errors.Join(err, backend.Close())
			}
			tools = append(tools, wrapSubagentJournalTools(built, backend, j)...)
		}
		closer = backend.Close
	case "worker":
		if err := checkSubagentModeAllowedWithConfig(callerCheckMode, cfg, rec.Mode, true, true); err != nil {
			return nil, nil, err
		}
		j, err := m.rootJournal(root, cfg)
		if err != nil {
			return nil, nil, err
		}
		allExecNames, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			return nil, nil, err
		}
		names := filterChildBuiltinNames(allExecNames, cfg)
		parentSbxMode := effectiveParentSandboxMode(cfg)
		switch parentSbxMode {
		case "workspace-write":
			policy := codingtools.WorkspaceWriteSandboxPolicy(rec.WorkDir, cfg.ParentNetworkAccess, cfg.ParentReadableRoots)
			if err := protectChildSandbox(&policy, root, cfg, j); err != nil {
				return nil, nil, err
			}
			sbxBackend := effectiveParentSandboxBackend(cfg)
			if sbxBackend == "docker" {
				policy.DockerImageRef = strings.TrimSpace(cfg.ParentSandboxImage)
			}
			norm, err := codingtools.NormalizeSandboxPolicy(policy)
			if err != nil {
				return nil, nil, err
			}
			var runner codingtools.CommandRunner
			if cfg.SandboxRunnerFactory != nil {
				runner, err = cfg.SandboxRunnerFactory(norm)
			} else if sbxBackend == "docker" {
				runner, err = codingtools.NewDockerSandboxRunner(ctx, norm, codingtools.DockerRunnerOptions{
					Image:     norm.DockerImageRef,
					SessionID: rec.ID,
				})
			} else {
				runner, err = codingtools.NewOSSandboxRunner(norm)
			}
			if err != nil {
				return nil, nil, err
			}
			backend, err := newSandboxedSubagentBackend(rec.WorkDir, runner, policy)
			if err != nil {
				return nil, nil, errors.Join(err, runner.Close())
			}
			if len(names) > 0 {
				built, err := codingtools.NewWithBackend(backend, names)
				if err != nil {
					return nil, nil, errors.Join(err, backend.Close())
				}
				tools = append(tools, wrapSubagentJournalTools(built, backend, j)...)
			}
			closer = backend.Close
		case "danger-full-access":
			backend, err := newConfinedSubagentBackendWithReadableRoots(rec.WorkDir, false, cfg.ParentReadableRoots)
			if err != nil {
				return nil, nil, err
			}
			var nonBash []string
			hasBash := false
			for _, n := range names {
				if n == "bash" {
					hasBash = true
					continue
				}
				nonBash = append(nonBash, n)
			}
			if len(nonBash) > 0 {
				built, err := codingtools.NewWithBackend(backend, nonBash)
				if err != nil {
					return nil, nil, err
				}
				tools = append(tools, wrapSubagentJournalTools(built, backend, j)...)
			}
			if hasBash {
				hostBash, err := codingtools.New(rec.WorkDir, []string{"bash"})
				if err != nil {
					return nil, nil, err
				}
				tools = append(tools, hostBash...)
			}
		default:
			return nil, nil, fmt.Errorf("orchestrate: %s parent cannot run worker subagent", parentSbxMode)
		}
		tools = append(tools, mcpclient.ApplyDeferredProxy(cfg.MCPTools, false, mcpclient.DeferredOptions{})...)
	default:
		return nil, nil, fmt.Errorf("orchestrate: unsupported subagent mode %q", rec.Mode)
	}

	tools = append(tools, cfg.ExtraChildTools...)

	if rec.Depth < cfg.MaxDepth {
		tools = append(tools, m.toolsForCaller(callerScope{
			agentID:     rec.ID,
			depth:       rec.Depth,
			mode:        rec.Mode,
			workDir:     rec.WorkDir,
			rootSession: root,
		})...)
	}
	return tools, closer, nil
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
	if callerAgentID != "" && callerAgentID == targetID {
		return nil, fmt.Errorf("orchestrate: subagent %q cannot cancel itself", callerAgentID)
	}
	if reason == "" {
		reason = "canceled"
	}
	type canceledStop struct {
		agentID  string
		parentID string
		turn     int
		workDir  string
	}
	var (
		ids      []string
		parents  = make(map[string]string)
		stops    []canceledStop
		notFound bool
		authErr  error
	)
	now := root.Now()
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		if _, ok := state.Agents[targetID]; !ok {
			notFound = true
			return nil
		}
		if callerAgentID != "" && !isStrictDescendant(state.Agents, callerAgentID, targetID) {
			authErr = fmt.Errorf("orchestrate: subagent %q is not authorized to cancel %q (not a descendant)", callerAgentID, targetID)
			return nil
		}
		ids = collectSubtreeIDs(state.Agents, targetID)
		if _, err := tx.CancelConversationSubtree(targetID, reason, true); err != nil {
			return err
		}
		for _, id := range ids {
			rec := state.Agents[id]
			parents[id] = rec.ParentID
			rec.Cancelled = true
			rec.Running = false
			rec.ActiveTaskID = 0
			rec.ActiveKey = ""
			if rec.ActiveTurn > rec.LastTurn || (rec.ActiveTurn == rec.LastTurn && rec.LastStatus == "") {
				rec.LastTurn = rec.ActiveTurn
				rec.LastStatus = "canceled"
				rec.LastError = reason
				stops = append(stops, canceledStop{
					agentID:  id,
					parentID: rec.ParentID,
					turn:     rec.LastTurn,
					workDir:  rec.WorkDir,
				})
			}
			rec.UpdatedAt = now
			state.Agents[id] = rec
		}
		return writeTreeStateTx(tx, state)
	}); err != nil {
		return nil, err
	}
	if notFound {
		return nil, fmt.Errorf("orchestrate: subagent %q not found", targetID)
	}
	if authErr != nil {
		return nil, authErr
	}

	root.EnsureBackgroundScheduler()
	for _, id := range ids {
		_ = root.CloseChild(id)
		parentLabel := parentLabelFor(parents[id])
		m.recordTrace(trace.Event{
			Kind:          "subagent_cancel",
			TraceID:       m.traceIDForSession(root, ""),
			AgentID:       id,
			ParentAgentID: parentLabel,
			Phase:         "cancel",
			Status:        "canceled",
			Engine:        string(EngineDurable),
		})
	}
	for _, st := range stops {
		m.notifySubagentStopForSession(root, st.agentID, parentLabelFor(st.parentID), st.turn, "canceled", "", reason, st.workDir, m.traceIDForSession(root, ""))
	}
	return ids, nil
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
	if reason == "" {
		reason = "canceled"
	}
	type canceledStop struct {
		agentID  string
		parentID string
		turn     int
		workDir  string
	}
	var (
		canceledIDs []string
		stops       []canceledStop
	)
	now := root.Now()
	if err := root.Transaction(ctx, func(tx *durable.Tx) error {
		if _, err := tx.CancelConversationSubtree(durable.RootConversationID, reason, false); err != nil {
			return err
		}
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		changed := false
		for id, rec := range state.Agents {
			if !rec.Running && rec.ActiveTaskID == 0 {
				continue
			}
			canceledIDs = append(canceledIDs, id)
			rec.Cancelled = true
			rec.Running = false
			rec.ActiveTaskID = 0
			rec.ActiveKey = ""
			if rec.ActiveTurn > rec.LastTurn || (rec.ActiveTurn == rec.LastTurn && rec.LastStatus == "") {
				rec.LastTurn = rec.ActiveTurn
				rec.LastStatus = "canceled"
				rec.LastError = reason
				stops = append(stops, canceledStop{
					agentID:  id,
					parentID: rec.ParentID,
					turn:     rec.LastTurn,
					workDir:  rec.WorkDir,
				})
			}
			rec.UpdatedAt = now
			state.Agents[id] = rec
			changed = true
		}
		if !changed {
			return nil
		}
		return writeTreeStateTx(tx, state)
	}); err != nil {
		return err
	}
	if len(canceledIDs) > 0 {
		root.EnsureBackgroundScheduler()
		for _, id := range canceledIDs {
			_ = root.CloseChild(id)
		}
		for _, st := range stops {
			m.notifySubagentStopForSession(root, st.agentID, parentLabelFor(st.parentID), st.turn, "canceled", "", reason, st.workDir, m.traceIDForSession(root, ""))
		}
	}
	return nil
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

func (m *TreeManager) recordTrace(ev trace.Event) {
	cfg := m.config()
	if cfg.Trace != nil {
		_ = cfg.Trace.Record(ev)
	}
}

type childPreToolPolicyHooks struct {
	parent durablesession.HookMiddleware
}

func (w childPreToolPolicyHooks) PreToolFailPolicy() durablesession.FailPolicy {
	if p, ok := w.parent.(durablesession.PreToolFailPolicyProvider); ok {
		return p.PreToolFailPolicy()
	}
	return ""
}

func (w childPreToolPolicyHooks) SessionStart(context.Context, durablesession.SessionStartEvent) (durablesession.SessionStartResult, error) {
	return durablesession.SessionStartResult{}, nil
}

func (w childPreToolPolicyHooks) BeforePrompt(context.Context, durablesession.BeforePromptEvent) (durablesession.BeforePromptResult, error) {
	return durablesession.BeforePromptResult{}, nil
}

func (w childPreToolPolicyHooks) PreToolUse(ctx context.Context, ev durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
	return w.parent.PreToolUse(ctx, ev)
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

func parentPolicyHooks(root *durablesession.Session, cfg TreeConfig) durablesession.HookMiddleware {
	parent := cfg.Hooks
	if parent == nil && root != nil {
		parent = root.Hooks()
	}
	if parent == nil {
		return nil
	}
	return childPreToolPolicyHooks{parent: parent}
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
				m.recordTrace(trace.Event{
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
			m.recordTrace(trace.Event{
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
