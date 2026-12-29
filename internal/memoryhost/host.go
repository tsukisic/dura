// Package memoryhost adapts the memory engine to the daemon host interface.
package memoryhost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
	"github.com/tsukisic/dura/memory"
)

type Options struct {
	MemoryDir string
	Config    *memory.Config
}

type Host struct {
	engine    *memory.Engine
	lock      *memory.WriterLock
	lockHeld  atomic.Bool
	closeOnce sync.Once
	closeErr  error
}

var _ daemon.MemoryHost = (*Host)(nil)

func Open(ctx context.Context, dataDir string, opts Options) (*Host, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lock, err := memory.AcquireWriterLock(dataDir)
	if err != nil {
		return nil, fmt.Errorf("daemon: acquire memory-writer.lock: %w", err)
	}
	engine, err := openEngine(dataDir, opts)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("daemon: open memory engine: %w", err), lock.Release())
	}
	host := &Host{engine: engine, lock: lock}
	host.lockHeld.Store(true)
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, host.Close())
	}
	return host, nil
}

func openEngine(dataDir string, opts Options) (*memory.Engine, error) {
	var cfg memory.Config
	if opts.Config != nil {
		cfg = *opts.Config
	} else {
		loaded, err := memory.LoadConfig(dataDir)
		if err != nil {
			return nil, err
		}
		cfg = loaded
	}
	cfg.DataDir = dataDir
	if strings.TrimSpace(opts.MemoryDir) != "" {
		cfg.MemoryDir = opts.MemoryDir
	}
	if strings.TrimSpace(cfg.SocketPath) == "" {
		cfg.SocketPath = memory.DefaultMemorySocketPath(dataDir)
	}
	return memory.Open(cfg)
}

func Opener(opts Options) func(context.Context, string) (daemon.MemoryHost, error) {
	return func(ctx context.Context, dataDir string) (daemon.MemoryHost, error) {
		host, err := Open(ctx, dataDir, opts)
		if err != nil {
			return nil, err
		}
		return host, nil
	}
}

func (h *Host) Engine() *memory.Engine { return h.engine }

func (h *Host) WriterLockHeld() bool { return h.lockHeld.Load() }

func (h *Host) SetEventSink(sink func(daemon.MemoryEvent)) {
	cfg := h.engine.Config()
	previous := cfg.OnEvent
	cfg.OnEvent = func(rec memory.EventRecord) {
		if previous != nil {
			previous(rec)
		}
		sink(daemon.MemoryEvent{Component: rec.Component, Kind: rec.Kind, Message: rec.Message, Err: rec.Err})
	}
	h.engine.UpdateConfig(cfg)
}

func (h *Host) RegisterHTTPHandlers(mux *http.ServeMux) { h.engine.RegisterHTTPHandlers(mux) }

func (h *Host) RunBackgroundLoop(ctx context.Context) { h.engine.RunConsolidatorLoop(ctx) }

func (h *Host) StatusSnapshot(ctx context.Context) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	status, err := h.engine.StatusSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return json.Marshal(status)
}

func (h *Host) ReadOnlyTools(defaultCWD string) []agent.Tool {
	return buildReadOnlyMemoryTools(h.engine, defaultCWD)
}

func (h *Host) Close() error {
	h.closeOnce.Do(func() {
		h.closeErr = errors.Join(h.engine.Close(), h.lock.Release())
		h.lockHeld.Store(false)
	})
	return h.closeErr
}
