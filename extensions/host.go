// Package extensions hosts one generation of trusted external extension processes.
package extensions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
)

const (
	startupTimeout = 5 * time.Second
	drainTimeout   = 5 * time.Second
)

// Host owns one process generation. A caller can open a replacement, publish
// its tools, then close this generation after the old tool catalog drains.
type Host struct {
	processes    []*process
	catalog      *Catalog
	flags        []flagBinding
	events       map[agent.EventType][]*process
	hooks        map[hookName][]*process
	hookVersions []string

	mu       sync.Mutex
	active   int
	closing  bool
	drained  chan struct{}
	close    sync.Once
	closeErr error
}

var _ sdk.Commands = (*Host)(nil)

var (
	ErrClosed   = errors.New("extensions: generation is closed")
	ErrCommand  = errors.New("extensions: unknown command")
	toolName    = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	commandName = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
)

type registration struct {
	UI              *sdk.UIConfig `json:"ui"`
	ProtocolVersion int           `json:"protocolVersion"`
	declarations
	Events      []agent.EventType `json:"events"`
	Hooks       []hookName        `json:"hooks"`
	HookVersion string            `json:"hookVersion"`
	Flags       []Flag            `json:"flags"`
}

type command struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type launchSpec struct {
	Command string   `json:"command"`
	Args    []string `json:"args,omitempty"`
	Dir     string   `json:"dir,omitempty"`
}

// Open starts and registers every extension in paths. Paths must already have
// passed the caller's trust policy. ctx bounds startup of this generation.
func Open(ctx context.Context, cwd string, paths []string) (*Host, error) {
	return OpenWithUI(ctx, cwd, paths, nil)
}

// OpenWithUI registers native extensions with access to the frontend UI.
func OpenWithUI(ctx context.Context, cwd string, paths []string, ui *sdk.UI) (*Host, error) {
	host, err := OpenWithStagedUI(ctx, cwd, paths, ui)
	if err == nil {
		host.PublishUI()
	}
	return host, err
}

// OpenWithStagedUI prepares a generation without publishing UI to the frontend.
func OpenWithStagedUI(ctx context.Context, cwd string, paths []string, ui *sdk.UI) (*Host, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cwd, err := filepath.Abs(cwd)
	if err != nil {
		return nil, err
	}
	host := &Host{
		events:  make(map[agent.EventType][]*process),
		hooks:   make(map[hookName][]*process),
		drained: make(chan struct{}),
	}
	fail := func(err error) (*Host, error) {
		return nil, errors.Join(err, host.Close())
	}
	var bindings []resourceBinding
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		if !filepath.IsAbs(path) {
			path = filepath.Join(cwd, path)
		}
		spec, err := readLaunchSpec(cwd, path)
		if err != nil {
			return fail(fmt.Errorf("extension %s: %w", path, err))
		}
		process, err := startProcess(path, spec, ui)
		if err != nil {
			return fail(fmt.Errorf("extension %s: %w", path, err))
		}
		host.processes = append(host.processes, process)
		var regs registration
		startCtx, cancel := context.WithTimeout(ctx, startupTimeout)
		err = process.call(startCtx, "initialize", struct {
			ProtocolVersion int    `json:"protocolVersion"`
			CWD             string `json:"cwd"`
		}{1, cwd}, &regs, nil)
		cancel()
		if err != nil {
			return fail(err)
		}
		if regs.ProtocolVersion != 1 {
			return fail(fmt.Errorf("extension %s: unsupported protocol version %d", path, regs.ProtocolVersion))
		}
		if err := regs.UI.Validate(); err != nil {
			return fail(fmt.Errorf("extension %s: %w", path, err))
		}
		process.uiConfig = regs.UI
		if err := host.registerFlags(process, regs.Flags); err != nil {
			return fail(err)
		}
		bindings = append(bindings, resourceBinding{process: process, declarations: regs.declarations})
		if err := host.registerHooks(process, regs); err != nil {
			return fail(err)
		}
		for _, event := range regs.Events {
			if event == "" {
				return fail(fmt.Errorf("extension %s: empty event subscription", path))
			}
			if !slices.Contains(host.events[event], process) {
				host.events[event] = append(host.events[event], process)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return fail(err)
	}
	host.catalog, err = host.buildCatalog(bindings)
	if err != nil {
		return fail(err)
	}
	return host, nil
}

func readLaunchSpec(cwd, path string) (launchSpec, error) {
	spec := launchSpec{Command: path, Dir: cwd}
	info, err := os.Stat(path)
	if err != nil {
		return spec, err
	}
	if !info.Mode().IsRegular() {
		return spec, errors.New("expected a regular extension file")
	}
	switch filepath.Ext(path) {
	case ".json":
		data, err := os.ReadFile(path)
		if err != nil {
			return spec, err
		}
		spec = launchSpec{}
		if err := json.Unmarshal(data, &spec); err != nil {
			return spec, err
		}
		if strings.TrimSpace(spec.Command) == "" {
			return spec, errors.New("extension manifest requires command")
		}
		dir := filepath.Dir(path)
		if !filepath.IsAbs(spec.Command) && strings.ContainsRune(spec.Command, filepath.Separator) {
			spec.Command = filepath.Join(dir, spec.Command)
		}
		if spec.Dir == "" {
			spec.Dir = cwd
		} else if !filepath.IsAbs(spec.Dir) {
			spec.Dir = filepath.Join(dir, spec.Dir)
		}
	case ".js", ".mjs", ".cjs", ".ts", ".mts", ".cts":
		// Executable scripts can opt into their own interpreter via shebang.
		if info.Mode()&0111 == 0 {
			spec.Command, spec.Args = "node", []string{path}
		}
	}
	return spec, nil
}

// Catalog returns the initial resources of this process generation.
func (h *Host) Catalog() *Catalog { return h.catalog }

func (h *Host) Tools() []agent.Tool { return h.catalog.Tools() }
func (h *Host) Names() []string     { return h.catalog.Names() }
func (h *Host) Run(ctx context.Context, name, args string) (string, error) {
	return h.catalog.Run(ctx, name, args)
}

// OnEvent forwards a session event to processes that registered its type.
// It can be used directly as a session subscriber.
func (h *Host) OnEvent(event agent.Event) {
	targets := h.events[event.Type]
	if len(targets) == 0 {
		return
	}
	data, err := encodeMessage(0, "event", event)
	if err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closing {
		return
	}
	for _, process := range targets {
		switch event.Type {
		case agent.EventMessageDelta, agent.EventToolExecutionDelta:
			process.notifyIncremental(data)
		default:
			process.notify(data)
		}
	}
}

func (h *Host) begin() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closing {
		return ErrClosed
	}
	h.active++
	return nil
}

func (h *Host) end() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.active--
	if h.closing && h.active == 0 {
		close(h.drained)
	}
}

// Close retires this generation. It waits for active calls, then gives each
// process a chance to exit on stdin EOF before terminating the process group.
func (h *Host) Close() error {
	h.close.Do(func() {
		h.mu.Lock()
		h.closing = true
		if h.active == 0 {
			close(h.drained)
		}
		h.mu.Unlock()
		h.SetResourceUpdater(nil)

		timer := time.NewTimer(drainTimeout)
		defer timer.Stop()
		select {
		case <-h.drained:
		case <-timer.C:
			h.closeErr = errors.New("extensions: active calls did not drain")
		}
		h.RetireUI()
		results := make(chan error, len(h.processes))
		for _, process := range h.processes {
			go func() { results <- process.close() }()
		}
		for range h.processes {
			h.closeErr = errors.Join(h.closeErr, <-results)
		}
	})
	return h.closeErr
}

type tool struct {
	host     *Host
	process  *process
	spec     agent.ToolSpec
	revision uint64
}

func (t *tool) Spec() agent.ToolSpec {
	spec := t.spec
	spec = spec.Clone()
	return spec
}

func (t *tool) Execute(ctx context.Context, args json.RawMessage, emit func(string)) ([]agent.Block, error) {
	if err := t.host.begin(); err != nil {
		return nil, err
	}
	defer t.host.end()
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	var result struct {
		Content []agent.Block `json:"content"`
	}
	err := t.process.call(ctx, "tool/call", struct {
		Name             string          `json:"name"`
		Arguments        json.RawMessage `json:"arguments"`
		ResourceRevision uint64          `json:"resourceRevision,omitempty"`
	}{t.spec.Name, args, t.revision}, &result, emit)
	return result.Content, err
}
