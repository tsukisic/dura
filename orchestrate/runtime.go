// Package orchestrate provides durable tree subagent orchestration, bounded
// concurrency pooling, capability ceilings, and write leases over durablesession.
package orchestrate

import (
	"io"
	"sync/atomic"

	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/trace"
)

// Engine selects the backing conversation runtime for an autonomous agent instance.
type Engine string

const (
	EngineDurable Engine = "durable"
)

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

var _ io.Closer = (*trace.Recorder)(nil)
