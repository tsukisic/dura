package mcptools

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
)

type configuredServers struct {
	home         string
	paths        []string
	declarations []ServerDeclarations
	localOnly    bool
	status       map[string]ServerStatus
	diagnostics  []string
	ready        map[string]chan struct{}
}

func newConfiguredServers(home string, paths []string, declarations []ServerDeclarations, opts OpenOptions, entries map[string]serverEntry, readErr error) *configuredServers {
	c := &configuredServers{home: home, paths: paths, declarations: declarations, localOnly: opts.LocalOnly, status: make(map[string]ServerStatus), ready: make(map[string]chan struct{})}
	if readErr != nil {
		c.diagnostics = []string{readErr.Error()}
	}
	for name, entry := range entries {
		c.status[name] = c.serverStatus(entry)
	}
	return c
}

func (c *configuredServers) serverStatus(entry serverEntry) ServerStatus {
	status := statusForEntry(entry)
	status.CanLogin = status.CanLogin && !c.localOnly
	if entry.err == nil && status.Enabled {
		switch {
		case c.localOnly && status.Transport == "http":
			status.State = "offline"
		default:
			status.State = "connecting"
		}
	}
	return status
}

func (s *ServerStatus) recordConnection(connected *server, tools []toolDefinition, err error) {
	switch {
	case errors.Is(err, ErrSignIn):
		s.State, s.Error = "needs-auth", err.Error()
	case err != nil:
		if s.State != "invalid" {
			s.State = "error"
		}
		s.Error = err.Error()
	case connected != nil:
		s.State = "connected"
		s.Resources = connected.resources
		for _, tool := range tools {
			s.Tools = append(s.Tools, tool.info.RemoteName)
			if tool.info.Exposure != s.Exposure {
				if s.Overrides == nil {
					s.Overrides = make(map[string]Exposure)
				}
				s.Overrides[tool.info.RemoteName] = tool.info.Exposure
			}
		}
	}
}

// Status reports configured servers and their last connection result. It
// does not probe servers or open any new connections.
func (m *Manager) Status() ServerList {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := ServerList{Servers: []ServerStatus{}}
	if m.closed || m.configured == nil {
		return result
	}
	result.Errors = slices.Clone(m.configured.diagnostics)
	for _, name := range slices.Sorted(maps.Keys(m.configured.status)) {
		status := m.configured.status[name]
		status.Tools = slices.Clone(status.Tools)
		status.Overrides = maps.Clone(status.Overrides)
		result.Servers = append(result.Servers, status)
	}
	return result
}

// Reconnect rereads the approved configuration and applies just the named
// server. update publishes the proposed tool schemas to the host. Existing
// calls drain after the host accepts the proposal.
func (m *Manager) Reconnect(ctx context.Context, name string, update func() error) error {
	m.changeMu.Lock()
	defer m.changeMu.Unlock()
	m.mu.Lock()
	configured := m.configured
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return ErrClosed
	}
	if configured == nil {
		return errors.New("MCP server configuration is unavailable")
	}
	if ready := configured.ready[name]; ready != nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ready:
		}
	}
	entry, err := configured.readEntry(name)
	if err != nil {
		return err
	}
	status := configured.serverStatus(entry)
	var connected *server
	var tools []toolDefinition
	connectErr := entry.err
	if status.State == "connecting" {
		connected, tools, connectErr = openServer(ctx, m.cwd, configured.home, entry)
	}
	if err := m.publishServer(ctx, configured, status, connected, tools, connectErr, update); err != nil {
		return err
	}
	return connectErr
}

func (c *configuredServers) readEntry(name string) (serverEntry, error) {
	entries, _, err := readServerEntries(c.paths, c.declarations...)
	if err != nil {
		return serverEntry{}, err
	}
	entry, ok := entries[name]
	if !ok {
		return serverEntry{}, fmt.Errorf("%w: server %q", ErrUnknown, name)
	}
	return entry, nil
}

// publishServer serializes catalog changes with startup, reload and close.
// A rejected catalog keeps the old handles and drains the rejected connection.
func (m *Manager) publishServer(ctx context.Context, configured *configuredServers, status ServerStatus, connected *server, defs []toolDefinition, connectErr error, update func() error) error {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()
	name := status.Name
	m.mu.Lock()
	g, err := m.generationLocked(nil)
	if err == nil && configured != m.configured {
		err = ErrRetired
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		m.mu.Unlock()
		m.retireServer(name, connected)
		return err
	}

	previous := g.servers[name]
	next := generation{servers: maps.Clone(g.servers), tools: maps.Clone(g.tools), autoCode: g.autoCode}
	delete(next.servers, name)
	for _, tool := range g.names {
		if g.tools[tool].info.Server == name {
			delete(next.tools, tool)
		} else {
			next.names = append(next.names, tool)
		}
	}
	if connected != nil {
		next.servers[name] = connected
	}
	next.order = slices.Sorted(maps.Keys(next.servers))
	err = next.installTools(m, g, defs)
	if err == nil {
		m.proposed = &next
		m.published = make(chan struct{})
	}
	m.mu.Unlock()
	if err == nil && update != nil {
		err = update()
	}

	m.mu.Lock()
	if m.proposed != nil {
		m.proposed = nil
		close(m.published)
		m.published = nil
	}
	if err != nil {
		if previous, ok := configured.status[name]; ok && previous.State == "connected" {
			status = previous
			status.Error = err.Error()
		} else {
			status.recordConnection(nil, nil, err)
		}
	} else {
		*g = next
		status.recordConnection(connected, defs, connectErr)
	}
	configured.status[name] = status
	m.mu.Unlock()

	if err != nil {
		m.retireServer(name, connected)
		return err
	}
	m.retireServer(name, previous)
	if connected != nil {
		m.watchServer(g, name, connected)
	}
	return nil
}

func (m *Manager) watchServer(owner *generation, name string, s *server) {
	go func() {
		err := s.session.Wait()
		if err == nil {
			err = errors.New("MCP server closed the connection")
		}
		m.reloadMu.Lock()
		defer m.reloadMu.Unlock()
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.current == owner && owner.servers[name] == s {
			status := m.configured.status[name]
			status.recordConnection(nil, nil, err)
			m.configured.status[name] = status
		}
	}()
}
