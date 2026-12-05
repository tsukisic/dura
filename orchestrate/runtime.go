// Package orchestrate provides a thin outermost multi-agent runtime layer over
// autonomous session/durablesession instances, bounded concurrency, and cascading cancellation.
// Topologies such as Fork-Join (included), Workflow, and Swarm build on top of Pool.
package orchestrate

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/trace"
)

// Engine selects the backing conversation runtime for an autonomous agent instance.
type Engine string

const (
	EngineDurable Engine = "durable"
)

// AgentSpec defines one autonomous agent instance.
type AgentSpec struct {
	AgentID     string
	Engine      Engine
	SessionPath string // optional SQLite durable path; empty uses in-memory
	Provider    agent.Provider
	Model       string
	System      string
	Mode        codingtools.Mode
	WorkDir     string              // optional host root confined via RestrictedHostBackend
	Backend     codingtools.Backend // optional explicit execution backend
	ExtraTools  []agent.Tool
	MaxTurns    int
}

// Result is the bounded structured summary returned by an agent run.
type Result struct {
	AgentID       string `json:"agent_id"`
	ParentAgentID string `json:"parent_agent_id,omitempty"`
	Engine        Engine `json:"engine"`
	Output        string `json:"output,omitempty"`
	Truncated     bool   `json:"truncated,omitempty"`
	Turns         int    `json:"turns"`
	ElapsedMS     int64  `json:"elapsed_ms"`
	Error         string `json:"error,omitempty"`
}

// Pool bounds concurrent agent executions and enforces host-level capability ceilings.
type Pool struct {
	sem            chan struct{}
	allowedMode    codingtools.Mode
	maxOutputBytes int
	trace          atomic.Pointer[trace.Recorder]
}

// PoolConfig configures a shared host orchestration Pool.
type PoolConfig struct {
	MaxConcurrency int
	AllowedMode    codingtools.Mode
	MaxOutputBytes int
	Trace          *trace.Recorder
}

// NewPool creates a Pool with bounded concurrency and a host capability ceiling.
func NewPool(cfg PoolConfig) *Pool {
	if cfg.MaxConcurrency <= 0 {
		cfg.MaxConcurrency = 4
	}
	if cfg.AllowedMode == "" {
		cfg.AllowedMode = codingtools.ModeReadOnly
	}
	if cfg.MaxOutputBytes <= 0 {
		cfg.MaxOutputBytes = 16 * 1024
	}
	p := &Pool{
		sem:            make(chan struct{}, cfg.MaxConcurrency),
		allowedMode:    cfg.AllowedMode,
		maxOutputBytes: cfg.MaxOutputBytes,
	}
	p.trace.Store(cfg.Trace)
	return p
}

// SetTrace updates the trace recorder used by pool-level agent lifecycle events.
func (p *Pool) SetTrace(rec *trace.Recorder) {
	if p == nil {
		return
	}
	p.trace.Store(rec)
}

// Trace returns the current trace recorder attached to the pool.
func (p *Pool) Trace() *trace.Recorder {
	if p == nil {
		return nil
	}
	return p.trace.Load()
}

// OpenAgent constructs an autonomous sdk.Conversation from spec after enforcing host policy.
func (p *Pool) OpenAgent(ctx context.Context, spec AgentSpec) (sdk.Conversation, func() error, error) {
	if spec.Provider == nil || strings.TrimSpace(spec.Model) == "" {
		return nil, nil, errors.New("orchestrate: provider and model are required")
	}
	mode := spec.Mode
	if mode == "" {
		mode = codingtools.ModeReadOnly
	}
	if p.allowedMode == codingtools.ModeReadOnly && mode != codingtools.ModeReadOnly {
		return nil, nil, fmt.Errorf("orchestrate: mode %q exceeds host policy ceiling %q", mode, p.allowedMode)
	}
	if spec.Backend != nil && spec.Backend.ReadOnly() && mode != codingtools.ModeReadOnly {
		return nil, nil, errors.New("orchestrate: execute mode requires a writable backend")
	}

	var tools []agent.Tool
	if spec.Backend != nil || strings.TrimSpace(spec.WorkDir) != "" {
		backend := spec.Backend
		if backend == nil {
			var err error
			backend, err = codingtools.NewRestrictedHostBackend(spec.WorkDir, mode == codingtools.ModeReadOnly)
			if err != nil {
				return nil, nil, err
			}
		}
		names, err := codingtools.ToolNames(mode)
		if err != nil {
			return nil, nil, err
		}
		built, err := codingtools.NewWithBackend(backend, names)
		if err != nil {
			return nil, nil, err
		}
		tools = append(tools, built...)
	}
	tools = append(tools, spec.ExtraTools...)

	cfg := sdk.Config{
		Provider: spec.Provider,
		Model:    spec.Model,
		System:   spec.System,
		Tools:    tools,
	}
	engine := spec.Engine
	if engine == "" {
		engine = EngineDurable
	}
	if engine != EngineDurable {
		return nil, nil, fmt.Errorf("orchestrate: unsupported engine %q (only durable is supported)", engine)
	}
	var (
		s   *durablesession.Session
		err error
	)
	if spec.SessionPath == "" {
		s, err = durablesession.OpenMemory(ctx, cfg)
	} else {
		s, err = durablesession.Open(ctx, spec.SessionPath, cfg)
	}
	if err != nil {
		return nil, nil, err
	}
	return s, s.Close, nil
}

// RunAgent executes one prompt on an autonomous agent within the bounded concurrency pool,
// enforcing child identity isolation, MaxTurns, and cascading cancellation.
func (p *Pool) RunAgent(ctx context.Context, spec AgentSpec, prompt string) (Result, error) {
	started := time.Now()
	if spec.Engine == "" {
		spec.Engine = EngineDurable
	}
	if spec.AgentID == "" {
		spec.AgentID = "agent-" + rand.Text()[:8]
	}
	if spec.MaxTurns <= 0 {
		spec.MaxTurns = 8
	}

	childCtx := agent.WithChildAgentIdentity(ctx, spec.AgentID)
	id := agent.IdentityFromContext(childCtx)
	res := Result{
		AgentID:       id.AgentID,
		ParentAgentID: id.ParentAgentID,
		Engine:        spec.Engine,
	}

	// State 1: bounded concurrency queue respects cancellation immediately.
	select {
	case <-childCtx.Done():
		res.ElapsedMS = time.Since(started).Milliseconds()
		res.Error = childCtx.Err().Error()
		p.recordEnd(id, spec.Engine, "canceled", res.ElapsedMS, "queued_canceled")
		return res, childCtx.Err()
	case p.sem <- struct{}{}:
		defer func() { <-p.sem }()
	}

	_ = p.Trace().Record(trace.Event{
		Kind:          "agent_spawn",
		TraceID:       id.TraceID,
		AgentID:       id.AgentID,
		ParentAgentID: id.ParentAgentID,
		Engine:        string(spec.Engine),
		Status:        "running",
	})

	conv, closeFn, err := p.OpenAgent(childCtx, spec)
	if err != nil {
		res.ElapsedMS = time.Since(started).Milliseconds()
		res.Error = err.Error()
		p.recordEnd(id, spec.Engine, "failed", res.ElapsedMS, "open_failed")
		return res, err
	}
	defer func() {
		if closeFn != nil {
			_ = closeFn()
		}
	}()

	runCtx, cancelRun := context.WithCancel(childCtx)
	defer cancelRun()

	turns, turnLimitHit, unsub := watchTurnLimit(conv.Subscribe, spec.MaxTurns, func() {
		cancelRun()
		conv.Abort()
	})
	defer unsub()

	stopAbort := context.AfterFunc(runCtx, conv.Abort)
	defer stopAbort()

	msg := agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: prompt}}}
	runErr := conv.PromptMessage(runCtx, msg)
	res.Turns = int(turns.Load())
	res.ElapsedMS = time.Since(started).Milliseconds()
	res.Output, res.Truncated = lastAssistantText(conv.Messages(), p.maxOutputBytes)

	if turnLimitHit.Load() {
		runErr = fmt.Errorf("orchestrate: agent %s exceeded maxTurns (%d)", spec.AgentID, spec.MaxTurns)
	}
	if runErr != nil {
		res.Error = runErr.Error()
		status := "failed"
		errKind := "run_error"
		if errors.Is(runErr, context.Canceled) || errors.Is(runErr, context.DeadlineExceeded) {
			status = "canceled"
			errKind = "canceled"
		}
		p.recordEnd(id, spec.Engine, status, res.ElapsedMS, errKind)
		return res, runErr
	}
	p.recordEnd(id, spec.Engine, "completed", res.ElapsedMS, "")
	return res, nil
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

func (p *Pool) recordEnd(id agent.RequestIdentity, engine Engine, status string, ms int64, errKind string) {
	_ = p.Trace().Record(trace.Event{
		Kind:          "agent_end",
		TraceID:       id.TraceID,
		AgentID:       id.AgentID,
		ParentAgentID: id.ParentAgentID,
		Engine:        string(engine),
		Status:        status,
		DurationMS:    ms,
		ErrorKind:     errKind,
	})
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

var _ io.Closer = (*trace.Recorder)(nil)
