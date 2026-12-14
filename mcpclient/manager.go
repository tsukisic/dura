package mcpclient

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
)

// Diagnostic captures a structured non-fatal or startup issue for one MCP server.
type Diagnostic struct {
	Server string
	Stage  string // "config" | "initialize" | "list_tools" | "collision" | "trust"
	Err    error
}

func (d Diagnostic) Error() string {
	if d.Server == "" {
		return fmt.Sprintf("mcp (%s): %v", d.Stage, d.Err)
	}
	return fmt.Sprintf("mcp (%s/%s): %v", d.Server, d.Stage, d.Err)
}

func (d Diagnostic) Unwrap() error { return d.Err }

// ManagerOption configures Manager behavior.
type ManagerOption func(*managerOptions)

type managerOptions struct {
	reservedTools    map[string]string
	strictCollisions bool
}

// WithReservedToolNames registers tool names owned by the host (e.g. built-in tools)
// so MCP servers cannot collide with or silently shadow them.
func WithReservedToolNames(names ...string) ManagerOption {
	return func(o *managerOptions) {
		if o.reservedTools == nil {
			o.reservedTools = make(map[string]string, len(names))
		}
		for _, n := range names {
			n = strings.TrimSpace(n)
			if n != "" {
				o.reservedTools[n] = "builtin"
			}
		}
	}
}

// WithStrictCollisions causes any tool name collision to fail NewManager/AttachClient
// instead of skipping the colliding tool and recording a diagnostic.
func WithStrictCollisions(strict bool) ManagerOption {
	return func(o *managerOptions) {
		o.strictCollisions = strict
	}
}

// Manager coordinates multiple named MCP servers, namespaces their tools, merges
// their instructions, tracks structured diagnostics, and shuts all clients down cleanly.
type Manager struct {
	mu               sync.Mutex
	closed           bool
	order            []string
	clients          map[string]*Client
	tools            []agent.Tool
	toolOwners       map[string]string
	strictCollisions bool
	diagnostics      []Diagnostic
	closeOnce        sync.Once
	closeErr         error
}

// NewManager initializes the configured named MCP servers in deterministic name order.
// Optional servers (Required == false) that fail to start or have tool collisions record
// a Diagnostic without aborting the rest; Required servers fail NewManager and clean up
// already-started clients.
func NewManager(ctx context.Context, servers map[string]Config, opts ...ManagerOption) (*Manager, error) {
	var mo managerOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&mo)
		}
	}
	m := &Manager{
		clients:          make(map[string]*Client, len(servers)),
		toolOwners:       make(map[string]string, len(mo.reservedTools)),
		strictCollisions: mo.strictCollisions,
	}
	for name, owner := range mo.reservedTools {
		m.toolOwners[name] = owner
	}

	names := make([]string, 0, len(servers))
	for name := range servers {
		names = append(names, name)
	}
	slices.Sort(names)

	for _, name := range names {
		trimmed := strings.TrimSpace(name)
		cfg := servers[name]
		if trimmed == "" {
			diag := Diagnostic{Server: name, Stage: "config", Err: errors.New("mcpclient: server name must not be empty")}
			m.diagnostics = append(m.diagnostics, diag)
			if cfg.Required {
				_ = m.Close(context.Background())
				return nil, diag
			}
			continue
		}
		if cfg.ServerName == "" {
			cfg.ServerName = trimmed
		}

		client, err := New(cfg)
		if err != nil {
			diag := Diagnostic{Server: trimmed, Stage: "config", Err: err}
			m.diagnostics = append(m.diagnostics, diag)
			if cfg.Required {
				_ = m.Close(context.Background())
				return nil, diag
			}
			continue
		}

		if err := client.Initialize(ctx); err != nil {
			_ = client.Close(context.Background())
			diag := Diagnostic{Server: trimmed, Stage: "initialize", Err: err}
			m.diagnostics = append(m.diagnostics, diag)
			if cfg.Required {
				_ = m.Close(context.Background())
				return nil, diag
			}
			continue
		}

		tools, err := client.Tools(ctx)
		if err != nil {
			_ = client.Close(context.Background())
			diag := Diagnostic{Server: trimmed, Stage: "list_tools", Err: err}
			m.diagnostics = append(m.diagnostics, diag)
			if cfg.Required {
				_ = m.Close(context.Background())
				return nil, diag
			}
			continue
		}

		if err := m.registerLocked(trimmed, client, tools, cfg.Required); err != nil {
			_ = client.Close(context.Background())
			_ = m.Close(context.Background())
			return nil, err
		}
	}

	return m, nil
}

// AttachClient registers an already-initialized client (such as a legacy --mcp-url or
// same-origin /mcp client) into the manager so its tools, instructions, and Close()
// lifecycle are managed alongside named mcpServers.
func (m *Manager) AttachClient(label string, client *Client, tools []agent.Tool) error {
	if m == nil || client == nil {
		return nil
	}
	label = strings.TrimSpace(label)
	if label == "" {
		label = client.cfg.Endpoint
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errors.New("mcpclient: manager is closed")
	}
	if _, exists := m.clients[label]; exists {
		diag := Diagnostic{Server: label, Stage: "config", Err: fmt.Errorf("mcpclient: duplicate server %q", label)}
		m.diagnostics = append(m.diagnostics, diag)
		return diag
	}
	return m.registerLocked(label, client, tools, false)
}

// AddDiagnostic appends a structured diagnostic (for example, a trust-policy rejection).
func (m *Manager) AddDiagnostic(diag Diagnostic) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.diagnostics = append(m.diagnostics, diag)
}

func (m *Manager) registerLocked(label string, client *Client, tools []agent.Tool, required bool) error {
	accepted := make([]agent.Tool, 0, len(tools))
	for _, tl := range tools {
		pubName := tl.Spec().Name
		if existingOwner, conflict := m.toolOwners[pubName]; conflict {
			diag := Diagnostic{
				Server: label,
				Stage:  "collision",
				Err:    fmt.Errorf("mcpclient: tool %q from server %q collides with existing tool from %q", pubName, label, existingOwner),
			}
			m.diagnostics = append(m.diagnostics, diag)
			if required || m.strictCollisions {
				return diag
			}
			// Never silently overwrite an existing tool.
			continue
		}
		m.toolOwners[pubName] = label
		accepted = append(accepted, tl)
	}
	m.clients[label] = client
	m.order = append(m.order, label)
	m.tools = append(m.tools, accepted...)
	slices.SortStableFunc(m.tools, func(a, b agent.Tool) int {
		return strings.Compare(a.Spec().Name, b.Spec().Name)
	})
	return nil
}

// Tools returns all aggregated MCP tools across connected servers in deterministic order.
func (m *Manager) Tools() []agent.Tool {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.tools)
}

const (
	maxServerInstructionsBytes = 4096
	maxTotalInstructionsBytes  = 12288
	instructionsTruncatedNote  = "\n...[truncated]"
)

// Instructions returns merged non-empty instructions from trusted servers only,
// annotated with server labels and bounded per server (4096B) and in total
// (12288B) on UTF-8 rune boundaries.
func (m *Manager) Instructions() string {
	if m == nil {
		return ""
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var sections []string
	for _, label := range m.order {
		c := m.clients[label]
		if c == nil || !c.Trusted() {
			continue
		}
		instr := strings.TrimSpace(c.Instructions())
		if instr == "" {
			continue
		}
		section := fmt.Sprintf("## MCP server: %s\n%s", label, instr)
		section = truncateUTF8Bytes(section, maxServerInstructionsBytes, instructionsTruncatedNote)
		sections = append(sections, section)
	}
	joined := strings.Join(sections, "\n\n")
	return truncateUTF8Bytes(joined, maxTotalInstructionsBytes, instructionsTruncatedNote)
}

func truncateUTF8Bytes(s string, maxBytes int, suffix string) string {
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 0 {
		return ""
	}
	if len(suffix) >= maxBytes {
		cut := 0
		for cut < len(suffix) {
			_, size := utf8.DecodeRuneInString(suffix[cut:])
			if cut+size > maxBytes {
				break
			}
			cut += size
		}
		return suffix[:cut]
	}
	budget := maxBytes - len(suffix)
	cut := 0
	for cut < len(s) {
		_, size := utf8.DecodeRuneInString(s[cut:])
		if cut+size > budget {
			break
		}
		cut += size
	}
	return s[:cut] + suffix
}

// Diagnostics returns a copy of all diagnostics recorded during initialization or registration.
func (m *Manager) Diagnostics() []Diagnostic {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.diagnostics)
}

// Client returns the connected *Client for the given server label.
func (m *Manager) Client(name string) (*Client, bool) {
	if m == nil {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.clients[name]
	return c, ok
}

// ServerNames returns connected server labels in registration/deterministic order.
func (m *Manager) ServerNames() []string {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.order)
}

// Close closes every managed MCP client concurrently and joins any errors.
// Close is idempotent.
func (m *Manager) Close(ctx context.Context) error {
	if m == nil {
		return nil
	}
	m.closeOnce.Do(func() {
		m.mu.Lock()
		m.closed = true
		clients := make([]*Client, 0, len(m.order))
		for _, label := range m.order {
			if c := m.clients[label]; c != nil {
				clients = append(clients, c)
			}
		}
		m.mu.Unlock()

		if len(clients) == 0 {
			return
		}
		errs := make([]error, len(clients))
		var wg sync.WaitGroup
		wg.Add(len(clients))
		for i, c := range clients {
			go func(idx int, cl *Client) {
				defer wg.Done()
				errs[idx] = cl.Close(ctx)
			}(i, c)
		}
		wg.Wait()
		m.closeErr = errors.Join(errs...)
	})
	return m.closeErr
}
