package orchestrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/sdk/durabletool"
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
	StateDir                 string // fallback storage dir when root session is in-memory
	SandboxRunnerFactory     func(policy codingtools.NormalizedSandboxPolicy) (codingtools.CommandRunner, error)
	EnableSandboxedSubagents bool
	EnableV3Roles            bool // enables SchemaVersion 3 ("explorer" / "worker")
	SchemaVersion            int  // 0/1 preserves v1 golden schema; 2 exposes "sandbox"; 3 exposes "explorer"/"worker"
	// ChildPreOpenGuard, when set, runs under the child's acquired durable.OwnerHandle
	// BEFORE buildChildToolsWithCloser (so journal dirs are never created for unsafe/missing
	// child DBs). It shares the same CheckRecoverySafety contract as the root supervisor.
	ChildPreOpenGuard func(ctx context.Context, rec SubagentRecord, raw durable.RawInspection) error
	// TestHook is an optional observability/synchronization hook for tests.
	// Events: "driver_before_child_open", "driver_after_child_turn", "driver_before_park_wait".
	TestHook func(event string, agentID string, turn int)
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

type activeRunner struct {
	cancel  context.CancelFunc
	abort   func()
	done    chan struct{}
	closing atomic.Bool
}

type runnerKey struct {
	host    *durablesession.SubagentHost
	agentID string
}

// TreeManager coordinates a persistent tree of isolated durable subagent sessions
// backed by the root session's SQLite database.
type TreeManager struct {
	mu            sync.RWMutex
	cfg           TreeConfig
	sessionHost   *durablesession.SubagentHost
	hostDetachers map[*durablesession.SubagentHost]func()
	tempStateDirs map[*durablesession.SubagentHost]string

	runnerMu sync.Mutex
	runners  map[runnerKey]*activeRunner

	leaseMu      sync.Mutex
	hostLeaseMus map[*durablesession.SubagentHost]*sync.Mutex
	memoryLeases map[*durablesession.SubagentHost]map[string]WriteLease

	notifiedMu    sync.Mutex
	notifiedStops map[string]bool

	testAfterLeaseTxCallback func()
}

// NewTreeManager creates a TreeManager. Pass mgr.SessionOptions() to
// durablesession.OpenWithOptions or workspace.OpenWithOptions so dura.subagent.run
// is registered and attached before the background scheduler starts.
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
		cfg:           cfg,
		hostDetachers: make(map[*durablesession.SubagentHost]func()),
		tempStateDirs: make(map[*durablesession.SubagentHost]string),
		runners:       make(map[runnerKey]*activeRunner),
		hostLeaseMus:  make(map[*durablesession.SubagentHost]*sync.Mutex),
		memoryLeases:  make(map[*durablesession.SubagentHost]map[string]WriteLease),
		notifiedStops: make(map[string]bool),
	}
}

// SessionOptions returns durablesession.Options that register dura.subagent.run
// and bind this manager to the opened root session before background recovery starts.
func (m *TreeManager) SessionOptions() durablesession.Options {
	return durablesession.Options{
		Tasks:  []durable.TaskDefinition{m.DriverTaskDefinition()},
		OnOpen: m.AttachSession,
	}
}

// AttachSession binds the manager to an opened root durablesession.Session.
// Existing sessions keep their own isolated OnAbort/OnClose hooks until they close
// so session switches never leak runners or route callbacks to the wrong root DB.
func (m *TreeManager) AttachSession(s *durablesession.Session) error {
	if s == nil {
		return errors.New("orchestrate: nil root session")
	}
	host := s.SubagentHost()
	m.mu.Lock()
	if m.hostDetachers == nil {
		m.hostDetachers = make(map[*durablesession.SubagentHost]func())
	}
	if m.tempStateDirs == nil {
		m.tempStateDirs = make(map[*durablesession.SubagentHost]string)
	}
	if prevDetach, exists := m.hostDetachers[host]; exists && prevDetach != nil {
		prevDetach()
	}
	m.sessionHost = host
	detach := host.RegisterHooks(durablesession.SubagentHooks{
		OnAbort: func(ctx context.Context) {
			_ = m.cancelAllActiveForHost(ctx, host, "parent session aborted")
		},
		OnClose: func() {
			m.drainRunnersForHost(host)
			m.clearMemoryLeasesForHost(host)
			m.cleanupTempStateDir(host)
			m.mu.Lock()
			if fn := m.hostDetachers[host]; fn != nil {
				delete(m.hostDetachers, host)
				defer fn()
			}
			if m.sessionHost == host {
				m.sessionHost = nil
			}
			m.mu.Unlock()
		},
	})
	m.hostDetachers[host] = detach
	m.mu.Unlock()
	// Reconcile root leases: drop transient ephemeral leases and orphaned intent
	// leases while preserving persistent leases for unsettled ReplayContained intents.
	return m.reconcileRootLeases(context.Background(), host)
}

// UpdateConfig dynamically updates provider, model, parent mode, workDir, and MCP tools
// (used when CLI switches model, mode, or project workspace).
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

// SetHooks updates the hook middleware inherited by host subagents (PreToolUse policy)
// and used for SubagentStop notifications.
func (m *TreeManager) SetHooks(hooks durablesession.HookMiddleware) {
	m.mu.Lock()
	m.cfg.Hooks = hooks
	m.mu.Unlock()
}

// SetChildPreOpenGuard installs or replaces the pre-open safety guard invoked
// under each child's acquired durable.OwnerHandle before building child tools.
func (m *TreeManager) SetChildPreOpenGuard(guard func(ctx context.Context, rec SubagentRecord, raw durable.RawInspection) error) {
	m.mu.Lock()
	m.cfg.ChildPreOpenGuard = guard
	m.mu.Unlock()
}

// HasStaleJournalOrFrozenArtifacts reports whether journalDir contains a frozen
// marker, non-empty file-journal snapshot entries, or unexpected files indicating
// prior side-effect state.
func HasStaleJournalOrFrozenArtifacts(journalDir string) bool {
	journalDir = strings.TrimSpace(journalDir)
	if journalDir == "" {
		return false
	}
	if _, err := os.Stat(filepath.Join(journalDir, "frozen")); err == nil {
		return true
	}
	if entries, err := os.ReadDir(filepath.Join(journalDir, "file-journal")); err == nil && len(entries) > 0 {
		return true
	}
	if entries, err := os.ReadDir(journalDir); err == nil {
		for _, e := range entries {
			if e.Name() != "file-journal" {
				return true
			}
		}
	}
	return false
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

func (m *TreeManager) host() *durablesession.SubagentHost {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessionHost
}

func (m *TreeManager) hostForContext(ctx context.Context) *durablesession.SubagentHost {
	if h := durablesession.SubagentHostFromContext(ctx); h != nil {
		return h
	}
	return m.host()
}

func (m *TreeManager) hostForScope(ctx context.Context, scope callerScope) *durablesession.SubagentHost {
	if scope.rootHost != nil {
		return scope.rootHost
	}
	return m.hostForContext(ctx)
}

func (m *TreeManager) ensureStoragePaths(host *durablesession.SubagentHost, agentID string) (string, string, error) {
	var rootPath string
	if host != nil {
		rootPath = host.Path()
	}
	m.mu.Lock()
	stateDir := m.cfg.StateDir
	if rootPath == "" && stateDir == "" {
		if m.tempStateDirs == nil {
			m.tempStateDirs = make(map[*durablesession.SubagentHost]string)
		}
		dir := m.tempStateDirs[host]
		if dir == "" {
			var err error
			dir, err = os.MkdirTemp("", "dura-subagents-*")
			if err != nil {
				m.mu.Unlock()
				return "", "", err
			}
			m.tempStateDirs[host] = dir
		}
		stateDir = dir
	}
	m.mu.Unlock()
	return subagentStoragePaths(rootPath, stateDir, agentID)
}

func (m *TreeManager) cleanupTempStateDir(host *durablesession.SubagentHost) {
	m.mu.Lock()
	dir := m.tempStateDirs[host]
	delete(m.tempStateDirs, host)
	m.mu.Unlock()
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
}

// Tools returns the 5 durable tree subagent tools bound to the root session (depth 0).
func (m *TreeManager) Tools() []agent.Tool {
	return m.toolsForCaller(callerScope{agentID: "", depth: 0})
}

type callerScope struct {
	agentID  string // "" for root
	depth    int
	mode     string // empty means read from current TreeConfig.ParentMode
	workDir  string // empty means read from current TreeConfig.WorkDir
	rootHost *durablesession.SubagentHost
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

type driverTaskInput struct {
	AgentID string `json:"agentId"`
	Turn    int    `json:"turn"`
	TurnKey string `json:"turnKey"`
	Prompt  string `json:"prompt"`
	TraceID string `json:"traceId,omitempty"`
}

type driverTaskResult struct {
	AgentID string `json:"agentId"`
	Turn    int    `json:"turn"`
	Status  string `json:"status"` // "completed" | "failed" | "canceled"
	Summary string `json:"summary,omitempty"`
	Error   string `json:"error,omitempty"`
}

type driverWaitCheckpoint struct {
	Waiting bool     `json:"waiting,omitempty"`
	Waiters []string `json:"waiters,omitempty"`
}

// DriverTaskDefinition returns the durable.TaskDefinition for dura.subagent.run.
func (m *TreeManager) DriverTaskDefinition() durable.TaskDefinition {
	return durable.TaskDefinition{
		Kind:         durablesession.SubagentDriverTaskKind,
		Version:      1,
		InitialPhase: "run",
		Concurrent:   true,
		Phases: map[string]durable.PhaseFunc{
			"run": m.runDriver,
		},
		Abort: m.abortDriver,
	}
}

func (m *TreeManager) registerRunner(host *durablesession.SubagentHost, agentID string, r *activeRunner) {
	m.runnerMu.Lock()
	m.runners[runnerKey{host: host, agentID: agentID}] = r
	m.runnerMu.Unlock()
}

func (m *TreeManager) unregisterRunner(host *durablesession.SubagentHost, agentID string, r *activeRunner) {
	m.runnerMu.Lock()
	key := runnerKey{host: host, agentID: agentID}
	if m.runners[key] == r {
		delete(m.runners, key)
	}
	m.runnerMu.Unlock()
}

// stopRunner interrupts a running subagent session outside any SQLite transaction
// or Session mutex and waits for it to close and release its .dura-owner.lock.
func (m *TreeManager) stopRunner(host *durablesession.SubagentHost, agentID string) {
	m.runnerMu.Lock()
	r := m.runners[runnerKey{host: host, agentID: agentID}]
	m.runnerMu.Unlock()
	if r == nil {
		return
	}
	r.closing.Store(true)
	if r.cancel != nil {
		r.cancel()
	}
	if r.abort != nil {
		r.abort()
	}
	<-r.done
}

func (m *TreeManager) drainRunnersForHost(host *durablesession.SubagentHost) {
	m.runnerMu.Lock()
	var list []*activeRunner
	for key, r := range m.runners {
		if key.host == host {
			list = append(list, r)
		}
	}
	m.runnerMu.Unlock()
	for _, r := range list {
		r.closing.Store(true)
		if r.cancel != nil {
			r.cancel()
		}
	}
	for _, r := range list {
		<-r.done
	}
}

func (m *TreeManager) fireHook(event, agentID string, turn int) {
	if hook := m.config().TestHook; hook != nil {
		hook(event, agentID, turn)
	}
}

func parentLabelFor(parentID string) string {
	if parentID == "" {
		return "root"
	}
	return parentID
}

func (m *TreeManager) admitDriverTurn(ctx context.Context, host *durablesession.SubagentHost, input driverTaskInput) (rec SubagentRecord, found bool, settled *driverTaskResult, err error) {
	err = host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		rec, found = state.Agents[input.AgentID]
		if !found {
			return nil
		}
		if rec.LastTurn >= input.Turn && !rec.Running {
			settled = &driverTaskResult{
				AgentID: input.AgentID,
				Turn:    input.Turn,
				Status:  rec.LastStatus,
				Summary: rec.LastSummary,
				Error:   rec.LastError,
			}
		}
		return nil
	})
	return rec, found, settled, err
}

func (m *TreeManager) runDriver(ctx context.Context, task *durable.TaskContext) error {
	started := time.Now()
	var input driverTaskInput
	if err := json.Unmarshal(task.Task().Input, &input); err != nil {
		return fmt.Errorf("orchestrate: decode driver task input: %w", err)
	}
	host := m.hostForContext(ctx)
	if host == nil {
		return errors.New("orchestrate: tree manager is not attached to a root session")
	}

	rec, found, alreadySettled, err := m.admitDriverTurn(ctx, host, input)
	if err != nil {
		return err
	}
	if !found {
		return task.Commit(ctx, func(tx *durable.Tx) error {
			return tx.Fail(fmt.Sprintf("subagent %q not found", input.AgentID), driverTaskResult{
				AgentID: input.AgentID, Turn: input.Turn, Status: "failed", Error: "subagent not found",
			})
		})
	}
	if alreadySettled != nil {
		return task.Commit(ctx, func(tx *durable.Tx) error {
			return tx.Complete(*alreadySettled)
		})
	}
	if rec.Cancelled {
		return m.settleCanceledDriver(ctx, host, task, input, "subagent canceled")
	}

	m.fireHook("driver_before_child_open", input.AgentID, input.Turn)
	if err := ctx.Err(); err != nil {
		return err
	}

	// Acquire bounded concurrency pool slot ONLY while this subagent is actively running.
	// releaseSlot captures the exact *Pool instance it acquired from.
	releaseSlot, err := m.acquirePoolSlot(ctx)
	if err != nil {
		return err
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var (
		childSessionMu sync.Mutex
		childSession   *durablesession.Session
		childCloser    func() error
	)
	runner := &activeRunner{
		cancel: cancelRun,
		abort: func() {
			childSessionMu.Lock()
			cs := childSession
			childSessionMu.Unlock()
			if cs != nil {
				cs.Abort()
			}
		},
		done: make(chan struct{}),
	}
	m.registerRunner(host, input.AgentID, runner)

	// Idempotent release of child DB lock, sandbox runner, runner registration, and pool slot.
	// MUST be called explicitly before parking or committing root updates so
	// single-slot nested waits never deadlock; defer acts only as an early-exit safety net.
	var releaseOnce sync.Once
	releaseResources := func() {
		releaseOnce.Do(func() {
			childSessionMu.Lock()
			csRef := childSession
			childSession = nil
			closerRef := childCloser
			childCloser = nil
			childSessionMu.Unlock()
			if csRef != nil {
				_ = csRef.Close()
			}
			if closerRef != nil {
				_ = closerRef()
			}
			m.unregisterRunner(host, input.AgentID, runner)
			close(runner.done)
			releaseSlot()
		})
	}
	defer releaseResources()

	settleUnrecoverable := func(errMsg string) error {
		releaseResources()
		return m.failDriverOutcome(ctx, host, task, input, rec, errMsg, started)
	}

	cfg := m.config()
	callerCheckMode := cfg.ParentMode
	if cfg.ParentSandboxMode != "" {
		callerCheckMode = cfg.ParentSandboxMode
	}
	if err := checkSubagentModeAllowedWithConfig(callerCheckMode, cfg, rec.Mode, true, true); err != nil {
		return settleUnrecoverable(err.Error())
	}
	if cfg.Provider == nil || strings.TrimSpace(cfg.Model) == "" {
		return settleUnrecoverable(fmt.Sprintf("orchestrate: subagent %q requires provider and model", input.AgentID))
	}
	if err := os.MkdirAll(filepath.Dir(rec.DBPath), 0o700); err != nil {
		return settleUnrecoverable(err.Error())
	}

	// Step 1: Acquire child DB ownership FIRST, before touching journal dirs or tools.
	childOwner, err := durable.AcquireOwnership(rec.DBPath)
	if err != nil {
		return settleUnrecoverable(err.Error())
	}
	closeUnconsumedOwner := func() {
		if childOwner != nil {
			_ = childOwner.Close()
			childOwner = nil
		}
	}
	defer closeUnconsumedOwner()

	// Step 2: Check Window-1 first dispatch vs InspectRaw + ChildPreOpenGuard
	// BEFORE buildChildToolsWithCloser (which calls filejournal.Open -> MkdirAll).
	_, dbStatErr := os.Stat(rec.DBPath)
	dbMissing := errors.Is(dbStatErr, os.ErrNotExist)
	if dbStatErr != nil && !dbMissing {
		closeUnconsumedOwner()
		return settleUnrecoverable(dbStatErr.Error())
	}
	isWindow1FirstDispatch := dbMissing &&
		rec.LastTurn == 0 &&
		rec.ActiveTurn <= 1 &&
		!HasStaleJournalOrFrozenArtifacts(rec.JournalDir)
	if !isWindow1FirstDispatch {
		raw, inspErr := childOwner.InspectRaw(runCtx)
		if inspErr != nil {
			closeUnconsumedOwner()
			if runCtx.Err() != nil {
				return runCtx.Err()
			}
			return settleUnrecoverable(inspErr.Error())
		}
		if cfg.ChildPreOpenGuard != nil {
			if guardErr := cfg.ChildPreOpenGuard(runCtx, rec, raw); guardErr != nil {
				closeUnconsumedOwner()
				return settleUnrecoverable(guardErr.Error())
			}
		}
	}

	// Step 3: ONLY AFTER passing the guard, build child tools (and journal dir).
	childTools, closer, err := m.buildChildToolsWithCloser(runCtx, host, rec, cfg)
	if err != nil {
		closeUnconsumedOwner()
		if runCtx.Err() != nil {
			return runCtx.Err()
		}
		return settleUnrecoverable(err.Error())
	}
	childSessionMu.Lock()
	childCloser = closer
	childSessionMu.Unlock()

	childSystem := cfg.System
	if deferredBlock := mcpclient.FormatDeferredCatalogBlock(childTools); deferredBlock != "" && !strings.Contains(childSystem, "<deferred_mcp_tools>") {
		if childSystem != "" {
			childSystem += "\n\n"
		}
		childSystem += deferredBlock + "\nUse mcp_tool_search to inspect input schemas and mcp_tool_call to execute tools listed in <deferred_mcp_tools>."
	}

	childCfg := sdk.Config{
		Provider: cfg.Provider,
		Model:    cfg.Model,
		System:   childSystem,
		Tools:    childTools,
		CWD:      rec.WorkDir,
	}
	childOpts := durablesession.Options{
		Trace: cfg.Trace,
	}
	if isWritableSubagentMode(rec.Mode) {
		if policyHooks := parentPolicyHooks(host, cfg); policyHooks != nil {
			childOpts.Hooks = policyHooks
		}
	}

	// Step 4: Hand the exact same OwnerHandle to durablesession.OpenWithOwner.
	cs, err := durablesession.OpenWithOwner(runCtx, childOwner, childCfg, childOpts)
	if err != nil {
		closeUnconsumedOwner()
		if runCtx.Err() != nil {
			return runCtx.Err()
		}
		return settleUnrecoverable(err.Error())
	}
	childOwner = nil // consumed by cs
	childSessionMu.Lock()
	childSession = cs
	childSessionMu.Unlock()

	// Deliver any ready nested-wait signals to this child session before driving it.
	if err := m.deliverReadyWaitersFor(runCtx, host, input.AgentID, cs); err != nil {
		if runCtx.Err() != nil {
			return runCtx.Err()
		}
		return settleUnrecoverable(err.Error())
	}

	_, turnLimitHit, unsub := watchTurnLimit(cs.Subscribe, cfg.MaxTurns, cs.Abort)
	childCtx := agent.WithIdentity(runCtx, agent.RequestIdentity{
		TraceID:       m.traceIDForHost(host, input.TraceID),
		AgentID:       rec.ID,
		ParentAgentID: parentLabelFor(rec.ParentID),
	})

	outcome, runErr := cs.PromptWithKey(childCtx, input.TurnKey, input.Prompt)
	unsub()

	// Explicitly release child DB, runner, and pool slot BEFORE parking or committing root updates.
	releaseResources()

	// Case 1: Nested subagent parked on wait_subagents / spawn(wait:true).
	if errors.Is(runErr, durabletool.ErrSessionParked) {
		m.fireHook("driver_before_park_wait", input.AgentID, input.Turn)
		return m.parkDriverForNestedWaiters(ctx, host, task, input, rec, started)
	}

	// Case 2: Interrupted by root Close() or Cancel (no terminal outcome yet).
	if ctx.Err() != nil || (runErr != nil && !isTerminalOutcomeStatus(outcome.Status)) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Check whether runner was explicitly canceled by cancel_subagent.
		if runner.closing.Load() {
			return durable.ErrTaskCanceled
		}
		return m.failDriverOutcome(ctx, host, task, input, rec, runErr.Error(), started)
	}

	status := outcome.Status
	errMsg := outcome.Error
	if turnLimitHit.Load() {
		status = "failed"
		errMsg = fmt.Sprintf("orchestrate: subagent %s exceeded maxTurns (%d)", input.AgentID, cfg.MaxTurns)
	}
	summary := truncateSummary(outcome.Summary, cfg.MaxOutputBytes)

	m.fireHook("driver_after_child_turn", input.AgentID, input.Turn)
	if err := ctx.Err(); err != nil {
		return err
	}

	return m.commitDriverOutcome(ctx, host, task, input, rec, status, summary, errMsg, started)
}

func isTerminalOutcomeStatus(status string) bool {
	return status == "completed" || status == "failed" || status == "canceled"
}

func (m *TreeManager) parkDriverForNestedWaiters(
	ctx context.Context,
	host *durablesession.SubagentHost,
	task *durable.TaskContext,
	input driverTaskInput,
	rec SubagentRecord,
	started time.Time,
) error {
	var noWaiters bool
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := readTreeState(tx.Document)
		if err != nil {
			return err
		}
		var (
			waiterKeys []string
			depIDs     []durable.TaskID
			seenDep    = make(map[durable.TaskID]bool)
			anyReady   bool
			useAny     bool
		)
		for key, w := range state.PendingWaiters {
			if w.ParentAgentID != input.AgentID || w.Delivered {
				continue
			}
			waiterKeys = append(waiterKeys, key)
			if w.Policy == "any" {
				useAny = true
			}
			settled, liveDeps, err := evalWaiterStatus(tx, state, w)
			if err != nil {
				return err
			}
			if isWaitSatisfied(w.Policy, settled, len(w.Targets)) {
				anyReady = true
			}
			for _, depID := range liveDeps {
				if !seenDep[depID] {
					seenDep[depID] = true
					depIDs = append(depIDs, depID)
				}
			}
		}
		if len(waiterKeys) == 0 {
			noWaiters = true
			const errMsg = "subagent parked without registered nested waiters"
			now := host.Now()
			if cur, ok := state.Agents[input.AgentID]; ok {
				if input.Turn >= cur.LastTurn {
					cur.Running = false
					cur.LastTurn = input.Turn
					cur.LastStatus = "failed"
					cur.LastSummary = ""
					cur.LastError = errMsg
					if cur.ActiveTaskID == task.Task().ID {
						cur.ActiveTaskID = 0
						cur.ActiveKey = ""
					}
					cur.UpdatedAt = now
					state.Agents[input.AgentID] = cur
				}
			}
			delete(state.WriteLeases, input.AgentID)
			if err := tx.PutDocument(SubagentsDocument, state); err != nil {
				return err
			}
			return tx.Fail(errMsg, driverTaskResult{
				AgentID: input.AgentID, Turn: input.Turn, Status: "failed",
				Error: errMsg,
			})
		}
		slices.Sort(waiterKeys)
		cp := driverWaitCheckpoint{Waiting: true, Waiters: waiterKeys}
		if anyReady || len(depIDs) == 0 {
			// A grandchild settled while the child was parking; resume immediately to deliver signal.
			return tx.Checkpoint("run", cp)
		}
		policy := durableWaitPolicy("all_settled")
		if useAny {
			policy = durableWaitPolicy("any")
		}
		return tx.WaitTasks("run", cp, policy, depIDs...)
	})
	if err == nil && noWaiters {
		parentLabel := parentLabelFor(rec.ParentID)
		traceID := m.traceIDForHost(host, input.TraceID)
		m.recordTrace(trace.Event{
			Kind:          "subagent_complete",
			TraceID:       traceID,
			AgentID:       input.AgentID,
			ParentAgentID: parentLabel,
			Phase:         fmt.Sprintf("turn:%d", input.Turn),
			Status:        "failed",
			DurationMS:    time.Since(started).Milliseconds(),
			Engine:        string(EngineDurable),
		})
		m.notifySubagentStopForHost(host, input.AgentID, parentLabel, input.Turn, "failed", "", "subagent parked without registered nested waiters", rec.WorkDir, traceID)
	}
	return err
}

func evalWaiterStatus(tx *durable.Tx, state SubagentTreeState, w PendingWaiter) (settled int, liveDeps []durable.TaskID, err error) {
	for _, target := range w.Targets {
		if target.AlreadySettled || target.DriverTaskID == 0 {
			settled++
			continue
		}
		t, err := tx.GetTask(target.DriverTaskID)
		if err != nil {
			return 0, nil, err
		}
		if t.Status.Terminal() {
			settled++
		} else {
			liveDeps = append(liveDeps, target.DriverTaskID)
		}
	}
	return settled, liveDeps, nil
}

func (m *TreeManager) deliverReadyWaitersFor(ctx context.Context, host *durablesession.SubagentHost, agentID string, cs *durablesession.Session) error {
	if host == nil {
		return nil
	}
	type readyDelivery struct {
		key       string
		toolTask  durable.TaskID
		signalKey string
		payload   json.RawMessage
	}
	var ready []readyDelivery

	if err := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		for key, w := range state.PendingWaiters {
			if w.ParentAgentID != agentID || w.Delivered {
				continue
			}
			settled, results, err := collectWaitTargetsTx(tx, state, w.Targets, w.Policy)
			if err != nil {
				return err
			}
			if isWaitSatisfied(w.Policy, settled, len(w.Targets)) {
				payload, err := json.Marshal(results)
				if err != nil {
					return err
				}
				ready = append(ready, readyDelivery{
					key:       key,
					toolTask:  w.ParentToolTaskID,
					signalKey: w.SignalKey,
					payload:   payload,
				})
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(ready) == 0 {
		return nil
	}

	// Step 1: Deliver signals idempotently into the child's own SQLite DB.
	deliveredKeys := make([]string, 0, len(ready))
	for _, item := range ready {
		if _, err := cs.SignalTool(ctx, item.toolTask, item.signalKey, item.payload); err != nil {
			return err
		}
		deliveredKeys = append(deliveredKeys, item.key)
	}

	// Step 2: Mark those PendingWaiters as Delivered in the root DB.
	return host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		changed := false
		for _, key := range deliveredKeys {
			if w, ok := state.PendingWaiters[key]; ok && !w.Delivered {
				w.Delivered = true
				state.PendingWaiters[key] = w
				changed = true
			}
		}
		if !changed {
			return nil
		}
		return writeTreeStateTx(tx, state)
	})
}

func (m *TreeManager) commitDriverOutcome(
	ctx context.Context,
	host *durablesession.SubagentHost,
	task *durable.TaskContext,
	input driverTaskInput,
	rec SubagentRecord,
	status, summary, errMsg string,
	started time.Time,
) error {
	return m.settleDriverOutcome(ctx, host, task, input, rec, status, summary, errMsg, started, false)
}

func (m *TreeManager) failDriverOutcome(
	ctx context.Context,
	host *durablesession.SubagentHost,
	task *durable.TaskContext,
	input driverTaskInput,
	rec SubagentRecord,
	errMsg string,
	started time.Time,
) error {
	return m.settleDriverOutcome(ctx, host, task, input, rec, "failed", "", errMsg, started, true)
}

func (m *TreeManager) settleDriverOutcome(
	ctx context.Context,
	host *durablesession.SubagentHost,
	task *durable.TaskContext,
	input driverTaskInput,
	rec SubagentRecord,
	status, summary, errMsg string,
	started time.Time,
	failTask bool,
) error {
	now := host.Now()
	result := driverTaskResult{
		AgentID: input.AgentID,
		Turn:    input.Turn,
		Status:  status,
		Summary: summary,
		Error:   errMsg,
	}
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := readTreeState(tx.Document)
		if err != nil {
			return err
		}
		if cur, ok := state.Agents[input.AgentID]; ok {
			if input.Turn >= cur.LastTurn {
				cur.Running = false
				cur.LastTurn = input.Turn
				cur.LastStatus = status
				cur.LastSummary = summary
				cur.LastError = errMsg
				if cur.ActiveTaskID == task.Task().ID {
					cur.ActiveTaskID = 0
					cur.ActiveKey = ""
				}
				cur.UpdatedAt = now
				state.Agents[input.AgentID] = cur
			}
		}
		// Release this subagent's write directory lease once its session is cleanly closed.
		delete(state.WriteLeases, input.AgentID)
		if err := tx.PutDocument(SubagentsDocument, state); err != nil {
			return err
		}
		if failTask {
			return tx.Fail(errMsg, result)
		}
		return tx.Complete(result)
	})
	if err == nil {
		parentLabel := rec.ParentID
		if parentLabel == "" {
			parentLabel = "root"
		}
		traceID := m.traceIDForHost(host, input.TraceID)
		m.recordTrace(trace.Event{
			Kind:          "subagent_complete",
			TraceID:       traceID,
			AgentID:       input.AgentID,
			ParentAgentID: parentLabel,
			Phase:         fmt.Sprintf("turn:%d", input.Turn),
			Status:        status,
			DurationMS:    time.Since(started).Milliseconds(),
			Engine:        string(EngineDurable),
		})
		m.notifySubagentStopForHost(host, input.AgentID, parentLabel, input.Turn, status, summary, errMsg, rec.WorkDir, traceID)
	}
	return err
}

func (m *TreeManager) settleCanceledDriver(ctx context.Context, host *durablesession.SubagentHost, task *durable.TaskContext, input driverTaskInput, reason string) error {
	now := host.Now()
	result := driverTaskResult{
		AgentID: input.AgentID,
		Turn:    input.Turn,
		Status:  "canceled",
		Error:   reason,
	}
	var parentLabel, workDir string
	err := task.Commit(ctx, func(tx *durable.Tx) error {
		state, err := readTreeState(tx.Document)
		if err != nil {
			return err
		}
		if cur, ok := state.Agents[input.AgentID]; ok {
			parentLabel = cur.ParentID
			workDir = cur.WorkDir
			cur.Running = false
			cur.Cancelled = true
			if cur.ActiveTaskID == task.Task().ID {
				cur.ActiveTaskID = 0
				cur.ActiveKey = ""
			}
			if input.Turn > cur.LastTurn || (input.Turn == cur.LastTurn && cur.LastStatus == "") {
				cur.LastTurn = input.Turn
				cur.LastStatus = "canceled"
				cur.LastError = reason
			}
			cur.UpdatedAt = now
			state.Agents[input.AgentID] = cur
		}
		delete(state.WriteLeases, input.AgentID)
		if err := tx.PutDocument(SubagentsDocument, state); err != nil {
			return err
		}
		if task.Task().CancelRequested {
			return tx.Abort(result)
		}
		return tx.Complete(result)
	})
	if err == nil {
		if parentLabel == "" {
			parentLabel = "root"
		}
		m.notifySubagentStopForHost(host, input.AgentID, parentLabel, input.Turn, "canceled", "", reason, workDir, m.traceIDForHost(host, input.TraceID))
	}
	return err
}

func (m *TreeManager) abortDriver(ctx context.Context, task *durable.TaskContext) error {
	var input driverTaskInput
	if err := json.Unmarshal(task.Task().Input, &input); err != nil {
		return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Abort(nil) })
	}
	host := m.hostForContext(ctx)
	// Ensure any active runner has exited and released .dura-owner.lock outside the transaction.
	m.stopRunner(host, input.AgentID)
	reason := task.Task().CancelReason
	if reason == "" {
		reason = "subagent canceled"
	}
	return m.settleCanceledDriver(ctx, host, task, input, reason)
}

func watchTurnLimit(subscribe func(func(agent.Event)) func(), maxTurns int, onExceeded func()) (*atomic.Int32, *atomic.Bool, func()) {
	var turns atomic.Int32
	var limitHit atomic.Bool
	unsub := subscribe(func(ev agent.Event) {
		if ev.Type == agent.EventTurnStart && int(turns.Add(1)) > maxTurns {
			limitHit.Store(true)
			if onExceeded != nil {
				onExceeded()
			}
		}
	})
	return &turns, &limitHit, unsub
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

func (m *TreeManager) buildChildTools(ctx context.Context, host *durablesession.SubagentHost, rec SubagentRecord, cfg TreeConfig) ([]agent.Tool, error) {
	tools, _, err := m.buildChildToolsWithCloser(ctx, host, rec, cfg)
	return tools, err
}

func appendSubagentProtectedPaths(policy *codingtools.SandboxPolicy, host *durablesession.SubagentHost, rec SubagentRecord) {
	addProtected := func(base string) {
		if strings.TrimSpace(base) == "" {
			return
		}
		policy.ProtectedPaths = append(policy.ProtectedPaths,
			base,
			base+"-wal",
			base+"-shm",
			base+".dura-owner.lock",
			base+".name",
			base+".subagents",
		)
	}
	if host != nil && host.Path() != "" {
		addProtected(host.Path())
	}
	if rec.DBPath != "" {
		addProtected(rec.DBPath)
	}
	if rec.JournalDir != "" {
		policy.ProtectedPaths = append(policy.ProtectedPaths, rec.JournalDir)
	}
}

func buildSubagentSandboxPolicy(host *durablesession.SubagentHost, rec SubagentRecord) codingtools.SandboxPolicy {
	policy := codingtools.DefaultSandboxPolicy(rec.WorkDir)
	appendSubagentProtectedPaths(&policy, host, rec)
	return policy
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

func (m *TreeManager) buildChildToolsWithCloser(ctx context.Context, host *durablesession.SubagentHost, rec SubagentRecord, cfg TreeConfig) ([]agent.Tool, func() error, error) {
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
		// Legacy host subagents receive ONLY confined read/write/edit with an independent
		// FileJournal outside the writable workspace; unbounded bash is never attached.
		names := filterChildBuiltinNames([]string{"read", "write", "edit"}, cfg)
		if len(names) > 0 {
			built, err := codingtools.NewWithBackend(backend, names)
			if err != nil {
				return nil, nil, err
			}
			if rec.JournalDir == "" {
				return nil, nil, fmt.Errorf("orchestrate: host subagent %q lacks journal directory", rec.ID)
			}
			j, err := filejournal.Open(rec.WorkDir, rec.JournalDir)
			if err != nil {
				return nil, nil, fmt.Errorf("orchestrate: open subagent file journal: %w", err)
			}
			tools = append(tools, wrapSubagentJournalTools(built, backend, j)...)
		}
	case "sandbox":
		if err := checkSubagentModeAllowedWithConfig(callerCheckMode, cfg, rec.Mode, true, true); err != nil {
			return nil, nil, err
		}
		if rec.JournalDir == "" {
			return nil, nil, fmt.Errorf("orchestrate: sandbox subagent %q lacks journal directory", rec.ID)
		}
		policy := buildSubagentSandboxPolicy(host, rec)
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
			_ = runner.Close()
			return nil, nil, err
		}
		names, err := codingtools.ToolNames(codingtools.ModeExecute)
		if err != nil {
			_ = backend.Close()
			return nil, nil, err
		}
		names = filterChildBuiltinNames(names, cfg)
		if len(names) > 0 {
			built, err := codingtools.NewWithBackend(backend, names)
			if err != nil {
				_ = backend.Close()
				return nil, nil, err
			}
			j, err := filejournal.Open(rec.WorkDir, rec.JournalDir)
			if err != nil {
				_ = backend.Close()
				return nil, nil, fmt.Errorf("orchestrate: open subagent file journal: %w", err)
			}
			tools = append(tools, wrapSubagentJournalTools(built, backend, j)...)
		}
		closer = backend.Close
	case "worker":
		if err := checkSubagentModeAllowedWithConfig(callerCheckMode, cfg, rec.Mode, true, true); err != nil {
			return nil, nil, err
		}
		if rec.JournalDir == "" {
			return nil, nil, fmt.Errorf("orchestrate: worker subagent %q lacks journal directory", rec.ID)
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
			appendSubagentProtectedPaths(&policy, host, rec)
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
				_ = runner.Close()
				return nil, nil, err
			}
			if len(names) > 0 {
				built, err := codingtools.NewWithBackend(backend, names)
				if err != nil {
					_ = backend.Close()
					return nil, nil, err
				}
				j, err := filejournal.Open(rec.WorkDir, rec.JournalDir)
				if err != nil {
					_ = backend.Close()
					return nil, nil, fmt.Errorf("orchestrate: open subagent file journal: %w", err)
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
				j, err := filejournal.Open(rec.WorkDir, rec.JournalDir)
				if err != nil {
					return nil, nil, fmt.Errorf("orchestrate: open subagent file journal: %w", err)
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

	// Attach nested subagent tools when this node is allowed to spawn deeper children.
	if rec.Depth < cfg.MaxDepth {
		tools = append(tools, m.toolsForCaller(callerScope{
			agentID:  rec.ID,
			depth:    rec.Depth,
			mode:     rec.Mode,
			workDir:  rec.WorkDir,
			rootHost: host,
		})...)
	}
	return tools, closer, nil
}

// CancelSubtree durably cancels targetID and all of its descendants from the root scope.
func (m *TreeManager) CancelSubtree(ctx context.Context, targetID, reason string) ([]string, error) {
	return m.CancelSubtreeForCaller(ctx, "", targetID, reason)
}

// CancelSubtreeForCaller durably cancels targetID and all of its descendants on
// behalf of callerAgentID ("" for the root session). Non-root callers may only
// cancel their strict descendants, preventing self-wait deadlocks and cross-branch
// privilege escalation.
func (m *TreeManager) CancelSubtreeForCaller(ctx context.Context, callerAgentID, targetID, reason string) ([]string, error) {
	return m.cancelSubtreeOnHost(ctx, m.hostForContext(ctx), callerAgentID, targetID, reason)
}

func (m *TreeManager) cancelSubtreeOnHost(ctx context.Context, host *durablesession.SubagentHost, callerAgentID, targetID, reason string) ([]string, error) {
	if host == nil {
		return nil, errors.New("orchestrate: tree manager not attached")
	}
	if callerAgentID != "" && callerAgentID == targetID {
		return nil, fmt.Errorf("orchestrate: subagent %q cannot cancel itself", callerAgentID)
	}
	if reason == "" {
		reason = "canceled"
	}
	var (
		ids      []string
		parents  = make(map[string]string)
		taskIDs  []durable.TaskID
		notFound bool
		authErr  error
	)
	now := host.Now()
	if err := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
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
		for _, id := range ids {
			rec := state.Agents[id]
			parents[id] = rec.ParentID
			rec.Cancelled = true
			rec.UpdatedAt = now
			if rec.ActiveTaskID != 0 {
				if err := tx.CancelDriver(rec.ActiveTaskID, reason); err != nil {
					return err
				}
				taskIDs = append(taskIDs, rec.ActiveTaskID)
			}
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

	// Stage 2: Outside any transaction or Session mutex, stop active child runners
	// and wait for their SQLite handles (.dura-owner.lock) to close cleanly.
	for _, id := range ids {
		m.stopRunner(host, id)
	}

	// Stage 3: Release write leases and ensure canceled state is finalized even
	// before background abort handlers finish running.
	type canceledStop struct {
		agentID  string
		parentID string
		turn     int
		workDir  string
	}
	var stops []canceledStop
	if err := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		now := host.Now()
		for _, id := range ids {
			rec, ok := state.Agents[id]
			if !ok {
				continue
			}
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
			delete(state.WriteLeases, id)
		}
		return writeTreeStateTx(tx, state)
	}); err != nil {
		return nil, err
	}

	for _, id := range ids {
		parentLabel := parents[id]
		if parentLabel == "" {
			parentLabel = "root"
		}
		m.recordTrace(trace.Event{
			Kind:          "subagent_cancel",
			TraceID:       m.traceIDForHost(host, ""),
			AgentID:       id,
			ParentAgentID: parentLabel,
			Phase:         "cancel",
			Status:        "canceled",
			Engine:        string(EngineDurable),
		})
	}
	for _, st := range stops {
		parentLabel := st.parentID
		if parentLabel == "" {
			parentLabel = "root"
		}
		m.notifySubagentStopForHost(host, st.agentID, parentLabel, st.turn, "canceled", "", reason, st.workDir, m.traceIDForHost(host, ""))
	}
	_ = taskIDs
	return ids, nil
}

// CancelAllActive cancels every currently active subagent subtree (called on parent Abort/AbortPending).
func (m *TreeManager) CancelAllActive(ctx context.Context, reason string) error {
	return m.cancelAllActiveForHost(ctx, m.hostForContext(ctx), reason)
}

func (m *TreeManager) cancelAllActiveForHost(ctx context.Context, host *durablesession.SubagentHost, reason string) error {
	if host == nil {
		return nil
	}
	var activeRoots []string
	err := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		for id, rec := range state.Agents {
			if rec.Running || rec.ActiveTaskID != 0 {
				if rec.ParentID == "" {
					activeRoots = append(activeRoots, id)
				}
			}
		}
		// If a nested child is running whose parent is already idle, include it too.
		for id, rec := range state.Agents {
			if (rec.Running || rec.ActiveTaskID != 0) && rec.ParentID != "" {
				if parent, ok := state.Agents[rec.ParentID]; !ok || (!parent.Running && parent.ActiveTaskID == 0) {
					activeRoots = append(activeRoots, id)
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	slices.Sort(activeRoots)
	activeRoots = slices.Compact(activeRoots)
	var errs []error
	for _, id := range activeRoots {
		if _, err := m.cancelSubtreeOnHost(ctx, host, "", id, reason); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (m *TreeManager) traceIDForHost(host *durablesession.SubagentHost, explicit string) string {
	if explicit != "" {
		return explicit
	}
	if host != nil {
		return host.TraceID()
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

func parentPolicyHooks(host *durablesession.SubagentHost, cfg TreeConfig) durablesession.HookMiddleware {
	parent := cfg.Hooks
	if parent == nil && host != nil {
		parent = host.Hooks()
	}
	if parent == nil {
		return nil
	}
	return childPreToolPolicyHooks{parent: parent}
}

func (m *TreeManager) notifySubagentStopForHost(host *durablesession.SubagentHost, subagentID, parentID string, turn int, status, summary, errMsg, workDir, traceID string) {
	eventID := fmt.Sprintf("%s:turn:%d:%s", subagentID, turn, status)
	dedupKey := fmt.Sprintf("%p:%s", host, eventID)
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
	if host != nil {
		sessionID = host.SessionID()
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
	if host != nil {
		if cfg.Hooks != nil {
			host.NotifySubagentStopWithHooks(context.Background(), cfg.Hooks, ev)
			return
		}
		host.NotifySubagentStop(context.Background(), ev)
		return
	}
	if cfg.Hooks != nil {
		// Detached fallback: still non-blocking so a slow hook cannot stall callers.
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
