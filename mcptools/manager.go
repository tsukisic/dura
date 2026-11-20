package mcptools

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var (
	ErrClosed  = errors.New("mcptools: manager closed")
	ErrRetired = errors.New("mcptools: tool snapshot retired")
	ErrUnknown = errors.New("mcptools: unknown or unavailable server or tool")
)

// Manager maintains the active MCP connections and drains retired ones.
type Manager struct {
	cwd        string
	reloadMu   sync.Mutex
	changeMu   sync.Mutex
	mu         sync.Mutex
	current    *generation
	proposed   *generation
	published  chan struct{}
	closed     bool
	retired    sync.WaitGroup
	closeErr   error
	configured *configuredServers
}

type generation struct {
	servers  map[string]*server
	order    []string
	tools    map[string]*remoteTool
	names    []string
	autoCode bool
}

type server struct {
	config      config
	session     *mcp.ClientSession
	resources   bool
	description string
	calls       sync.WaitGroup
}

// Open connects servers declared in the explicitly approved config paths.
func Open(ctx context.Context, cwd string, paths []string) (*Manager, error) {
	cwd, err := filepath.Abs(cwd)
	if err != nil {
		return nil, err
	}
	m := &Manager{cwd: cwd}
	if err := m.Reload(ctx, paths); err != nil {
		return nil, err
	}
	return m, nil
}

// Reload atomically installs a complete replacement. On preparation error the
// current connections stay available. Active requests finish asynchronously.
func (m *Manager) Reload(ctx context.Context, paths []string) error {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()

	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return ErrClosed
	}

	cfg, err := loadConfig(m.cwd, paths)
	if err != nil {
		return err
	}
	g, err := m.prepare(ctx, cfg)
	if err != nil {
		return err
	}
	m.mu.Lock()
	previous := m.current
	m.current = g
	m.configured = nil
	m.mu.Unlock()
	m.retire(previous)
	return nil
}

func (m *Manager) prepare(ctx context.Context, cfg configuration) (*generation, error) {
	g := &generation{servers: make(map[string]*server), autoCode: cfg.autoCode}
	for name, entry := range cfg.servers {
		if entry.enabled() {
			g.order = append(g.order, name)
		}
	}
	slices.Sort(g.order)
	var tools []toolDefinition
	for _, name := range g.order {
		entry := cfg.servers[name]
		connected, err := connect(ctx, m.cwd, entry)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("mcptools: server %q: %w", name, err), g.close())
		}
		g.servers[name] = connected
		discovered, err := discover(ctx, name, connected)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("mcptools: tools for %q: %w", name, err), g.close())
		}
		tools = append(tools, discovered...)
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, g.close())
	}
	if err := g.installTools(m, g, tools); err != nil {
		return nil, errors.Join(err, g.close())
	}
	return g, nil
}

// catalogLocked exposes the proposal while the host builds its tool catalog.
func (m *Manager) catalogLocked() *generation {
	if m.proposed != nil {
		return m.proposed
	}
	return m.current
}

// generationLocked checks that a handle belongs to the current catalog.
func (m *Manager) generationLocked(expected *generation) (*generation, error) {
	if m.closed {
		return nil, ErrClosed
	}
	if expected != nil && m.current != expected {
		return nil, ErrRetired
	}
	return m.current, nil
}

func (m *Manager) retire(g *generation) {
	if g != nil {
		for _, name := range g.order {
			m.retireServer(name, g.servers[name])
		}
	}
}

func (m *Manager) retireServer(name string, s *server) {
	if s == nil {
		return
	}
	m.retired.Go(func() {
		s.calls.Wait()
		if err := s.session.Close(); err != nil {
			m.mu.Lock()
			m.closeErr = errors.Join(m.closeErr, fmt.Errorf("mcptools: close server %q: %w", name, err))
			m.mu.Unlock()
		}
	})
}

func (g *generation) close() error {
	var errs []error
	for _, name := range g.order {
		if s := g.servers[name]; s != nil {
			if err := s.session.Close(); err != nil {
				errs = append(errs, fmt.Errorf("mcptools: close server %q: %w", name, err))
			}
		}
	}
	return errors.Join(errs...)
}

// Close stops admission and closes every generation after its requests finish.
func (m *Manager) Close() error {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()
	m.mu.Lock()
	previous := m.current
	m.current = nil
	m.closed = true
	m.mu.Unlock()

	m.retire(previous)
	m.retired.Wait()
	return m.closeErr
}
