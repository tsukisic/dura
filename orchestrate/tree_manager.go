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

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/filejournal"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/sdk/durabletool"
	"github.com/tsukisic/gopi/trace"
)

// TreeConfig configures a durable tree subagent manager attached to one root session.
type TreeConfig struct {
	Pool            *Pool
	Provider        agent.Provider
	Model           string
	System          string
	WorkDir         string
	ParentMode      string // "readonly" | "host" (default "host")
	MaxDepth        int    // default 1
	MaxTurns        int    // default 16 per subagent turn
	MaxOutputBytes  int    // default 16 KiB
	MCPTools        []agent.Tool
	ExtraChildTools []agent.Tool
	Trace           *trace.Recorder
	Hooks           durablesession.HookMiddleware
	StateDir        string // fallback storage dir when root session is in-memory
	// TestHook is an optional observability/synchronization hook for tests.
	// Events: "driver_before_child_open", "driver_after_child_turn", "driver_before_park_wait".
	TestHook func(event string, agentID string, turn int)
}

type activeRunner struct {
	cancel  context.CancelFunc
	abort   func()
	done    chan struct{}
	closing atomic.Bool
}

// TreeManager coordinates a persistent tree of isolated durable subagent sessions
// backed by the root session's SQLite database.
type TreeManager struct {
	mu           sync.RWMutex
	cfg          TreeConfig
	sessionHost  *durablesession.SubagentHost
	detachHooks  func()
	tempStateDir string

	runnerMu sync.Mutex
	runners  map[string]*activeRunner

	notifiedMu    sync.Mutex
	notifiedStops map[string]bool
}

// NewTreeManager creates a TreeManager. Pass mgr.SessionOptions() to
// durablesession.OpenWithOptions or workspace.OpenWithOptions so gopi.subagent.run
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
		if cfg.ParentMode == "host" {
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
		runners:       make(map[string]*activeRunner),
		notifiedStops: make(map[string]bool),
	}
}

// SessionOptions returns durablesession.Options that register gopi.subagent.run
// and bind this manager to the opened root session before background recovery starts.
func (m *TreeManager) SessionOptions() durablesession.Options {
	return durablesession.Options{
		Tasks:  []durable.TaskDefinition{m.DriverTaskDefinition()},
		OnOpen: m.AttachSession,
	}
}

// AttachSession binds the manager to an opened root durablesession.Session.
func (m *TreeManager) AttachSession(s *durablesession.Session) error {
	if s == nil {
		return errors.New("orchestrate: nil root session")
	}
	host := s.SubagentHost()
	m.mu.Lock()
	if m.detachHooks != nil {
		m.detachHooks()
		m.detachHooks = nil
	}
	m.sessionHost = host
	m.detachHooks = host.RegisterHooks(durablesession.SubagentHooks{
		OnAbort: func(ctx context.Context) {
			_ = m.CancelAllActive(ctx, "parent session aborted")
		},
		OnClose: func() {
			m.drainAllRunners()
			m.cleanupTempStateDir()
		},
	})
	m.mu.Unlock()
	// Clear any transient parent tool leases left over from a crashed prior process.
	return m.clearEphemeralRootLeases(context.Background())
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

// SetTrace updates the execution trace recorder used for subagent lifecycle events.
func (m *TreeManager) SetTrace(rec *trace.Recorder) {
	m.mu.Lock()
	m.cfg.Trace = rec
	m.mu.Unlock()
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
	return cfg
}

func (m *TreeManager) host() *durablesession.SubagentHost {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessionHost
}

func (m *TreeManager) ensureStoragePaths(agentID string) (string, string, error) {
	host := m.host()
	var rootPath string
	if host != nil {
		rootPath = host.Path()
	}
	m.mu.Lock()
	stateDir := m.cfg.StateDir
	if rootPath == "" && stateDir == "" {
		if m.tempStateDir == "" {
			dir, err := os.MkdirTemp("", "gopi-subagents-*")
			if err != nil {
				m.mu.Unlock()
				return "", "", err
			}
			m.tempStateDir = dir
		}
		stateDir = m.tempStateDir
	}
	m.mu.Unlock()
	return subagentStoragePaths(rootPath, stateDir, agentID)
}

func (m *TreeManager) cleanupTempStateDir() {
	m.mu.Lock()
	dir := m.tempStateDir
	m.tempStateDir = ""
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
	agentID string // "" for root
	depth   int
	mode    string // empty means read from current TreeConfig.ParentMode
	workDir string // empty means read from current TreeConfig.WorkDir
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

func (m *TreeManager) acquirePoolSlot(ctx context.Context) error {
	pool := m.config().Pool
	select {
	case <-ctx.Done():
		return ctx.Err()
	case pool.sem <- struct{}{}:
		return nil
	}
}

func (m *TreeManager) releasePoolSlot() {
	pool := m.config().Pool
	<-pool.sem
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

// DriverTaskDefinition returns the durable.TaskDefinition for gopi.subagent.run.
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

func (m *TreeManager) registerRunner(agentID string, r *activeRunner) {
	m.runnerMu.Lock()
	m.runners[agentID] = r
	m.runnerMu.Unlock()
}

func (m *TreeManager) unregisterRunner(agentID string, r *activeRunner) {
	m.runnerMu.Lock()
	if m.runners[agentID] == r {
		delete(m.runners, agentID)
	}
	m.runnerMu.Unlock()
}

// stopRunner interrupts a running subagent session outside any SQLite transaction
// or Session mutex and waits for it to close and release its .gopi-owner.lock.
func (m *TreeManager) stopRunner(agentID string) {
	m.runnerMu.Lock()
	r := m.runners[agentID]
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

func (m *TreeManager) drainAllRunners() {
	m.runnerMu.Lock()
	list := make([]*activeRunner, 0, len(m.runners))
	for _, r := range m.runners {
		list = append(list, r)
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

func (m *TreeManager) runDriver(ctx context.Context, task *durable.TaskContext) error {
	started := time.Now()
	var input driverTaskInput
	if err := json.Unmarshal(task.Task().Input, &input); err != nil {
		return fmt.Errorf("orchestrate: decode driver task input: %w", err)
	}
	host := m.host()
	if host == nil {
		return errors.New("orchestrate: tree manager is not attached to a root session")
	}

	// Read current node record from root DB.
	var rec SubagentRecord
	var found bool
	var alreadySettled *driverTaskResult
	if err := host.Transaction(ctx, func(tx durablesession.SubagentTx) error {
		state, err := readTreeStateTx(tx)
		if err != nil {
			return err
		}
		rec, found = state.Agents[input.AgentID]
		if !found {
			return nil
		}
		if rec.LastTurn >= input.Turn && !rec.Running {
			alreadySettled = &driverTaskResult{
				AgentID: input.AgentID,
				Turn:    input.Turn,
				Status:  rec.LastStatus,
				Summary: rec.LastSummary,
				Error:   rec.LastError,
			}
		}
		return nil
	}); err != nil {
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
		return m.settleCanceledDriver(ctx, task, input, "subagent canceled")
	}

	m.fireHook("driver_before_child_open", input.AgentID, input.Turn)
	if err := ctx.Err(); err != nil {
		return err
	}

	// Acquire bounded concurrency pool slot ONLY while this subagent is actively running.
	if err := m.acquirePoolSlot(ctx); err != nil {
		return err
	}
	slotHeld := true
	releaseSlot := func() {
		if slotHeld {
			slotHeld = false
			m.releasePoolSlot()
		}
	}
	defer releaseSlot()

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var (
		childSessionMu sync.Mutex
		childSession   *durablesession.Session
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
	m.registerRunner(input.AgentID, runner)
	runnerClosed := false
	finishRunner := func() {
		if !runnerClosed {
			runnerClosed = true
			m.unregisterRunner(input.AgentID, runner)
			close(runner.done)
		}
	}
	defer finishRunner()

	cfg := m.config()
	if cfg.Provider == nil || strings.TrimSpace(cfg.Model) == "" {
		return fmt.Errorf("orchestrate: subagent %q requires provider and model", input.AgentID)
	}
	if err := os.MkdirAll(filepath.Dir(rec.DBPath), 0o700); err != nil {
		return err
	}

	childTools, err := m.buildChildTools(rec, cfg)
	if err != nil {
		return m.commitDriverOutcome(ctx, task, input, rec, "failed", "", err.Error(), started)
	}

	childCfg := sdk.Config{
		Provider: cfg.Provider,
		Model:    cfg.Model,
		System:   cfg.System,
		Tools:    childTools,
		CWD:      rec.WorkDir,
	}

	cs, err := durablesession.Open(runCtx, rec.DBPath, childCfg)
	if err != nil {
		if runCtx.Err() != nil {
			return runCtx.Err()
		}
		return err
	}
	childSessionMu.Lock()
	childSession = cs
	childSessionMu.Unlock()

	closeChild := func() {
		childSessionMu.Lock()
		csRef := childSession
		childSession = nil
		childSessionMu.Unlock()
		if csRef != nil {
			_ = csRef.Close()
		}
	}
	defer closeChild()

	// Deliver any ready nested-wait signals to this child session before driving it.
	if err := m.deliverReadyWaitersFor(runCtx, input.AgentID, cs); err != nil {
		if runCtx.Err() != nil {
			return runCtx.Err()
		}
		return err
	}

	var turns atomic.Int32
	var turnLimitHit atomic.Bool
	unsub := cs.Subscribe(func(ev agent.Event) {
		if ev.Type == agent.EventTurnStart {
			if int(turns.Add(1)) > cfg.MaxTurns {
				turnLimitHit.Store(true)
				cs.Abort()
			}
		}
	})

	parentLabel := rec.ParentID
	if parentLabel == "" {
		parentLabel = "root"
	}
	traceID := input.TraceID
	if traceID == "" {
		traceID = host.TraceID()
	}
	childCtx := agent.WithIdentity(runCtx, agent.RequestIdentity{
		TraceID:       traceID,
		AgentID:       rec.ID,
		ParentAgentID: parentLabel,
	})

	outcome, runErr := cs.PromptWithKey(childCtx, input.TurnKey, input.Prompt)
	unsub()

	// Always close child SQLite (releasing .gopi-owner.lock), unregister runner,
	// and release the Pool concurrency slot BEFORE parking or committing root updates.
	closeChild()
	finishRunner()
	releaseSlot()

	// Case 1: Nested subagent parked on wait_subagents / spawn(wait:true).
	if errors.Is(runErr, durabletool.ErrSessionParked) {
		m.fireHook("driver_before_park_wait", input.AgentID, input.Turn)
		return m.parkDriverForNestedWaiters(ctx, task, input)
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
		return m.commitDriverOutcome(ctx, task, input, rec, "failed", "", runErr.Error(), started)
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

	return m.commitDriverOutcome(ctx, task, input, rec, status, summary, errMsg, started)
}

func isTerminalOutcomeStatus(status string) bool {
	return status == "completed" || status == "failed" || status == "canceled"
}

func (m *TreeManager) parkDriverForNestedWaiters(ctx context.Context, task *durable.TaskContext, input driverTaskInput) error {
	return task.Commit(ctx, func(tx *durable.Tx) error {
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
			if (w.Policy == "any" && settled > 0) || (w.Policy != "any" && settled == len(w.Targets)) {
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
			return tx.Fail("subagent parked without registered nested waiters", driverTaskResult{
				AgentID: input.AgentID, Turn: input.Turn, Status: "failed",
				Error: "subagent parked without registered nested waiters",
			})
		}
		slices.Sort(waiterKeys)
		cp := driverWaitCheckpoint{Waiting: true, Waiters: waiterKeys}
		if anyReady || len(depIDs) == 0 {
			// A grandchild settled while the child was parking; resume immediately to deliver signal.
			return tx.Checkpoint("run", cp)
		}
		policy := durable.WaitAllSettled
		if useAny {
			policy = durable.WaitAny
		}
		return tx.WaitTasks("run", cp, policy, depIDs...)
	})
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

func (m *TreeManager) deliverReadyWaitersFor(ctx context.Context, agentID string, cs *durablesession.Session) error {
	host := m.host()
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
			if (w.Policy == "any" && settled > 0) || (w.Policy != "any" && settled == len(w.Targets)) {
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
	task *durable.TaskContext,
	input driverTaskInput,
	rec SubagentRecord,
	status, summary, errMsg string,
	started time.Time,
) error {
	now := m.host().Now()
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
		return tx.Complete(result)
	})
	if err == nil {
		parentLabel := rec.ParentID
		if parentLabel == "" {
			parentLabel = "root"
		}
		traceID := m.traceID(input.TraceID)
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
		m.notifySubagentStop(input.AgentID, parentLabel, input.Turn, status, summary, errMsg, rec.WorkDir, traceID)
	}
	return err
}

func (m *TreeManager) settleCanceledDriver(ctx context.Context, task *durable.TaskContext, input driverTaskInput, reason string) error {
	now := m.host().Now()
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
		m.notifySubagentStop(input.AgentID, parentLabel, input.Turn, "canceled", "", reason, workDir, m.traceID(input.TraceID))
	}
	return err
}

func (m *TreeManager) abortDriver(ctx context.Context, task *durable.TaskContext) error {
	var input driverTaskInput
	if err := json.Unmarshal(task.Task().Input, &input); err != nil {
		return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Abort(nil) })
	}
	// Ensure any active runner has exited and released .gopi-owner.lock outside the transaction.
	m.stopRunner(input.AgentID)
	reason := task.Task().CancelReason
	if reason == "" {
		reason = "subagent canceled"
	}
	return m.settleCanceledDriver(ctx, task, input, reason)
}

func (m *TreeManager) buildChildTools(rec SubagentRecord, cfg TreeConfig) ([]agent.Tool, error) {
	var tools []agent.Tool
	switch rec.Mode {
	case "readonly":
		backend, err := newConfinedSubagentBackend(rec.WorkDir, true)
		if err != nil {
			return nil, err
		}
		names, err := codingtools.ToolNames(codingtools.ModeReadOnly)
		if err != nil {
			return nil, err
		}
		built, err := codingtools.NewWithBackend(backend, names)
		if err != nil {
			return nil, err
		}
		tools = append(tools, built...)
		tools = append(tools, filterTrustedReadOnlyMCPTools(cfg.MCPTools)...)
	case "host":
		backend, err := newConfinedSubagentBackend(rec.WorkDir, false)
		if err != nil {
			return nil, err
		}
		// Host subagents receive ONLY confined read/write/edit with an independent
		// FileJournal outside the writable workspace; unbounded bash is never attached.
		built, err := codingtools.NewWithBackend(backend, []string{"read", "write", "edit"})
		if err != nil {
			return nil, err
		}
		if rec.JournalDir == "" {
			return nil, fmt.Errorf("orchestrate: host subagent %q lacks journal directory", rec.ID)
		}
		j, err := filejournal.Open(rec.WorkDir, rec.JournalDir)
		if err != nil {
			return nil, fmt.Errorf("orchestrate: open subagent file journal: %w", err)
		}
		tools = append(tools, wrapSubagentJournalTools(built, backend, j)...)
	default:
		return nil, fmt.Errorf("orchestrate: unsupported subagent mode %q", rec.Mode)
	}

	tools = append(tools, cfg.ExtraChildTools...)

	// Attach nested subagent tools when this node is allowed to spawn deeper children.
	if rec.Depth < cfg.MaxDepth {
		tools = append(tools, m.toolsForCaller(callerScope{
			agentID: rec.ID,
			depth:   rec.Depth,
			mode:    rec.Mode,
			workDir: rec.WorkDir,
		})...)
	}
	return tools, nil
}

// CancelSubtree durably cancels targetID and all of its descendants:
// 1. Single root transaction marks subtree Cancelled=true and calls tx.Cancel on driver tasks.
// 2. Outside transactions/locks, interrupts running child sessions and waits for them to close
//    (releasing all .gopi-owner.lock files).
// 3. Releases write leases and finalizes canceled records in the root DB.
func (m *TreeManager) CancelSubtree(ctx context.Context, targetID, reason string) ([]string, error) {
	host := m.host()
	if host == nil {
		return nil, errors.New("orchestrate: tree manager not attached")
	}
	if reason == "" {
		reason = "canceled"
	}
	var (
		ids      []string
		parents  = make(map[string]string)
		taskIDs  []durable.TaskID
		notFound bool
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

	// Stage 2: Outside any transaction or Session mutex, stop active child runners
	// and wait for their SQLite handles (.gopi-owner.lock) to close cleanly.
	for _, id := range ids {
		m.stopRunner(id)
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
			TraceID:       m.traceID(""),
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
		m.notifySubagentStop(st.agentID, parentLabel, st.turn, "canceled", "", reason, st.workDir, m.traceID(""))
	}
	_ = taskIDs
	return ids, nil
}

// CancelAllActive cancels every currently active subagent subtree (called on parent Abort/AbortPending).
func (m *TreeManager) CancelAllActive(ctx context.Context, reason string) error {
	host := m.host()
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
		if _, err := m.CancelSubtree(ctx, id, reason); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (m *TreeManager) traceID(explicit string) string {
	if explicit != "" {
		return explicit
	}
	if host := m.host(); host != nil {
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

func (m *TreeManager) notifySubagentStop(subagentID, parentID string, turn int, status, summary, errMsg, workDir, traceID string) {
	eventID := fmt.Sprintf("%s:turn:%d:%s", subagentID, turn, status)
	m.notifiedMu.Lock()
	if m.notifiedStops == nil {
		m.notifiedStops = make(map[string]bool)
	}
	if m.notifiedStops[eventID] {
		m.notifiedMu.Unlock()
		return
	}
	m.notifiedStops[eventID] = true
	m.notifiedMu.Unlock()

	host := m.host()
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
	if cfg.Hooks != nil {
		notifyCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		started := time.Now()
		err := cfg.Hooks.SubagentStop(notifyCtx, ev)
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
		return
	}
	if host != nil {
		host.NotifySubagentStop(context.Background(), ev)
	}
}
