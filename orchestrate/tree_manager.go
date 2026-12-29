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

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/internal/procmanager"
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
//
// mu guards cfg, rootSession, the detacher maps and sharedJournal.
// notifiedMu guards notifiedStops and settledMeta. lifecycleMu protects
// subagentEvents and orders paired events. emitSubagentStart and
// emitSubagentEnd hold lifecycleMu across root.EmitEvent, which takes
// Session.emitMu while delivering to subscribers.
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
// An empty model clears the configured child model so a deferred-model
// session never inherits a stale selection from a previous session.
func (m *TreeManager) UpdateConfig(provider agent.Provider, model, workDir string, mcpTools []agent.Tool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if provider != nil {
		m.cfg.Provider = provider
	}
	m.cfg.Model = model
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
