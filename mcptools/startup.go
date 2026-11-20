package mcptools

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
)

// Startup owns the initial background discovery for one manager. Its config
// and readiness channels are available before any connection is opened.
type Startup struct {
	Manager     *Manager
	configured  *configuredServers
	entries     []startupServer
	autoCode    bool
	report      func(error)
	diagnostics []error
}

type startupServer struct {
	entry serverEntry
	ready chan struct{}
}

// PrepareStartup reads the approved config synchronously and stages connections.
func PrepareStartup(cwd, home string, paths []string, declarations []ServerDeclarations, opts OpenOptions) (*Startup, error) {
	cwd, paths, err := configuredPaths(cwd, paths)
	if err != nil {
		return nil, err
	}
	entries, autoCode, readErr := readServerEntries(paths, declarations...)
	configured := newConfiguredServers(home, paths, declarations, opts, entries, readErr)
	m := &Manager{cwd: cwd, configured: configured, current: &generation{servers: make(map[string]*server), autoCode: autoCode}}
	s := &Startup{Manager: m, configured: configured, autoCode: autoCode, report: opts.OnServerError}
	if readErr != nil {
		s.diagnostics = append(s.diagnostics, readErr)
	}
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		entry := entries[name]
		if entry.err != nil {
			s.diagnostics = append(s.diagnostics, entry.err)
		} else if entry.cfg.enabled() && (!opts.LocalOnly || entry.cfg.URL == "") {
			ready := make(chan struct{})
			configured.ready[name] = ready
			s.entries = append(s.entries, startupServer{entry: entry, ready: ready})
		}
	}
	return s, nil
}

func (s *Startup) HasExposure(exposure Exposure) bool {
	s.Manager.mu.Lock()
	defer s.Manager.mu.Unlock()
	for _, pending := range s.entries {
		status := s.configured.status[pending.entry.name]
		if status.State == "connecting" && pending.entry.cfg.hasExposure(exposure) {
			return true
		}
	}
	return false
}

func (s *Startup) AutoCodemode() bool {
	return s.autoCode && s.HasExposure(Codemode)
}

// IndirectServer describes a configured namespace the model can discover.
type IndirectServer struct {
	Namespace   string
	Exposure    Exposure
	Description string
}

func (s *Startup) IndirectServers() []IndirectServer {
	s.Manager.mu.Lock()
	defer s.Manager.mu.Unlock()
	var servers []IndirectServer
	for _, pending := range s.entries {
		entry := pending.entry
		if s.configured.status[entry.name].State != "connecting" {
			continue
		}
		description, _, _ := strings.Cut(strings.TrimSpace(entry.cfg.Description), "\n")
		for _, exposure := range []Exposure{Codemode, Deferred} {
			if entry.cfg.hasExposure(exposure) {
				servers = append(servers, IndirectServer{namespace(entry.name), exposure, description})
			}
		}
	}
	return servers
}

func (c config) hasExposure(exposure Exposure) bool {
	return c.Exposure == exposure || slices.ContainsFunc(c.ToolExposure, func(rule exposureRule) bool {
		return rule.exposure == exposure
	})
}

// Run connects servers independently and publishes each successful discovery.
// Hosts call it once after installing the initial tool catalog. update runs
// before readiness is signaled, so a waiter can use the newly declared tools.
func (s *Startup) Run(ctx context.Context, update func() error) {
	for _, err := range s.diagnostics {
		s.reportError(ctx, err)
	}
	var workers sync.WaitGroup
	for _, pending := range s.entries {
		workers.Go(func() {
			defer close(pending.ready)
			entry := pending.entry
			connected, tools, connectErr := openServer(ctx, s.Manager.cwd, s.configured.home, entry)
			status := s.configured.serverStatus(entry)
			err := s.Manager.publishServer(ctx, s.configured, status, connected, tools, connectErr, update)
			if err := errors.Join(connectErr, err); err != nil {
				s.reportError(ctx, fmt.Errorf("mcptools: server %q: %w", entry.name, err))
			}
		})
	}
	workers.Wait()
}

func (s *Startup) reportError(ctx context.Context, err error) {
	if ctx.Err() == nil && s.report != nil {
		s.report(err)
	}
}

// Wait waits for the servers an operation can reach. An empty server and
// exposure select every server. Named remote tools restrict the startup wait
// to the namespaces they can refer to.
func (s *Startup) Wait(ctx context.Context, exposure Exposure, server string, patterns []string) error {
	for _, pending := range s.entries {
		entry := pending.entry
		if server != "" && entry.name != server {
			continue
		}
		if exposure != "" && !entry.cfg.hasExposure(exposure) &&
			!slices.ContainsFunc(patterns, func(p string) bool { return matchesNamespace(p, entry.name) }) {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-pending.ready:
		}
	}
	return ctx.Err()
}

var discoveryGlobal = regexp.MustCompile(`\b(searchTools|describeNamespace|describeTool|ALL_TOOLS)\b`)

// WaitForScript waits for namespaces named in a Codemode script. Discovery
// functions and catalog enumeration can inspect every configured server.
func (s *Startup) WaitForScript(ctx context.Context, code string) error {
	if discoveryGlobal.MatchString(code) {
		return s.Wait(ctx, "", "", nil)
	}
	for _, pending := range s.entries {
		if strings.Contains(code, namespace(pending.entry.name)) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-pending.ready:
			}
		}
	}
	return ctx.Err()
}

// Match patterns against the known namespace prefix. Wildcards can span
// the boundary between the server name and tool name.
func matchesNamespace(pattern, server string) bool {
	prefix := namespace(server) + "__"
	i := len(pattern)
	for j, ch := range pattern {
		if ch == '*' || ch == '?' || ch == '[' || ch == '\\' {
			i = j
			break
		}
	}
	literal := pattern[:i]
	return strings.HasPrefix(literal, prefix) ||
		i < len(pattern) && strings.HasPrefix(prefix, literal)
}
