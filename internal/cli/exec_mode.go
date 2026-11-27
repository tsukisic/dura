package cli

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/filejournal"
	"github.com/tsukisic/gopi/mcpclient"
	"github.com/tsukisic/gopi/orchestrate"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/trace"
)

type execMode string

const (
	execModeHost     execMode = "host"
	execModeReadOnly execMode = "readonly"
)

func parseExecMode(raw string) (execMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "host":
		return execModeHost, nil
	case "readonly", "ro":
		return execModeReadOnly, nil
	default:
		return "", fmt.Errorf("unknown exec mode %q (use host or readonly)", raw)
	}
}

func isExecModeArg(token string) bool {
	switch strings.ToLower(strings.TrimSpace(token)) {
	case "host", "readonly", "ro":
		return true
	default:
		return false
	}
}

type modeRuntime struct {
	mode           execMode
	journal        *filejournal.Journal
	journalTempDir string
	mcpTools       []agent.Tool
	mcpDiscovered  bool
	tracePath      string
	traceRec       *trace.Recorder
	pool           *orchestrate.Pool
	subagents      bool
}

func (m *modeRuntime) resetJournal() {
	if m == nil {
		return
	}
	if m.journalTempDir != "" {
		_ = os.RemoveAll(m.journalTempDir)
		m.journalTempDir = ""
	}
	m.journal = nil
}

func (m *modeRuntime) close() error {
	if m == nil {
		return nil
	}
	var errs []error
	m.resetJournal()
	if m.traceRec != nil {
		errs = append(errs, m.traceRec.Close())
		m.traceRec = nil
	}
	return errors.Join(errs...)
}

func (h *toolHost) initRuntimeFromSettings(ctx context.Context, res *resources.Resources, routes *modelRoutes) error {
	if h.runtime == nil {
		h.runtime = &modeRuntime{mode: execModeHost}
	}
	// Resolve defaults from settings.json, overridden by explicit CLI flags.
	if h.runtime.mode == "" || !h.runtimeInitialized {
		modeStr := h.options.execMode
		if modeStr == "" {
			modeStr = stringSetting(res, "execMode")
		}
		m, err := parseExecMode(modeStr)
		if err != nil {
			return err
		}
		h.runtime.mode = m
	}
	if h.runtime.tracePath == "" {
		h.runtime.tracePath = h.options.traceFile
		if h.runtime.tracePath == "" {
			h.runtime.tracePath = stringSetting(res, "traceFile")
		}
		if h.runtime.tracePath != "" && h.runtime.traceRec == nil {
			rec, err := trace.OpenRecorder(h.runtime.tracePath)
			if err != nil {
				return fmt.Errorf("open trace file: %w", err)
			}
			h.runtime.traceRec = rec
		}
	}
	if !h.runtimeInitialized {
		h.runtime.subagents = h.options.subagents || boolSetting(res, "subagents")
	}
	if h.runtime.pool == nil {
		h.runtime.pool = orchestrate.NewPool(orchestrate.PoolConfig{
			MaxConcurrency: 4,
			AllowedMode:    codingtools.ModeReadOnly,
			Trace:          h.runtime.traceRec,
		})
	}
	if !h.runtime.mcpDiscovered && !h.options.offline && !h.options.noTools {
		h.runtime.mcpDiscovered = true
		h.runtime.mcpTools = h.discoverMCPTools(ctx, res, routes)
	}
	h.runtimeInitialized = true
	return nil
}

func (h *toolHost) discoverMCPTools(ctx context.Context, res *resources.Resources, routes *modelRoutes) []agent.Tool {
	mcpURL := h.options.mcpURL
	if mcpURL == "" {
		mcpURL = stringSetting(res, "mcpUrl")
	}
	tokenEnv := h.options.mcpTokenEnv
	if tokenEnv == "" {
		tokenEnv = stringSetting(res, "mcpTokenEnv")
	}
	if mcpURL != "" {
		c, err := mcpclient.New(mcpclient.Config{
			Endpoint:    mcpURL,
			Trusted:     true,
			BearerToken: os.Getenv(tokenEnv),
		})
		if err != nil {
			fmt.Fprintf(h.stderr, "mcp (%s): %v\n", mcpURL, err)
			return nil
		}
		if err := c.Initialize(ctx); err != nil {
			fmt.Fprintf(h.stderr, "mcp (%s): %v\n", mcpURL, err)
			return nil
		}
		tools, err := c.Tools(ctx)
		if err != nil {
			fmt.Fprintf(h.stderr, "mcp (%s): %v\n", mcpURL, err)
			return nil
		}
		return tools
	}
	// Automatic same-origin /mcp discovery on user-connected endpoints (404 silently skipped).
	if routes == nil || h.target == nil {
		return nil
	}
	reg := routes.registry.Load()
	if reg == nil {
		return nil
	}
	model, err := reg.Resolve(h.target.Model())
	if err != nil || !model.UsesEndpointProfile() || model.BaseURL == "" {
		return nil
	}
	_, tools, err := mcpclient.ProbeSameOrigin(ctx, model.BaseURL, mcpclient.Config{
		Trusted:     true,
		BearerToken: model.Config().APIKey,
	})
	if err != nil {
		if h.options.verbose {
			fmt.Fprintf(h.stderr, "mcp probe (%s): %v\n", model.BaseURL, err)
		}
		return nil
	}
	return tools
}

func (h *toolHost) modeSystemPrompt(res *resources.Resources, tools []agent.Tool) string {
	return res.SystemPromptWithReader(defaultCodingPrompt(tools), skillReader(tools))
}

func (h *toolHost) ensureFileJournal(cwd string) (*filejournal.Journal, error) {
	if h.runtime.journal != nil && h.runtime.journal.CWD() == cwd {
		return h.runtime.journal, nil
	}
	h.runtime.resetJournal()
	stateDir, ephemeral := h.journalStateDir(cwd)
	j, err := filejournal.Open(cwd, stateDir)
	if err != nil {
		return nil, err
	}
	h.runtime.journal = j
	if ephemeral {
		h.runtime.journalTempDir = stateDir
	}
	return j, nil
}

func (h *toolHost) buildModeTools(ctx context.Context, res *resources.Resources, routes *modelRoutes) ([]agent.Tool, error) {
	if h.options.noTools {
		return nil, nil
	}
	var tools []agent.Tool
	switch h.runtime.mode {
	case execModeHost:
		base, err := prepareTools(h.options, res)
		if err != nil {
			return nil, err
		}
		if len(base) > 0 {
			j, err := h.ensureFileJournal(res.CWD)
			if err != nil {
				return nil, err
			}
			base = filejournal.Wrap(base, j)
		}
		tools = append(tools, base...)
		tools = append(tools, h.runtime.mcpTools...)
	case execModeReadOnly:
		roBackend, err := codingtools.NewRestrictedHostBackend(res.CWD, true)
		if err != nil {
			return nil, err
		}
		names, err := codingtools.ToolNames(codingtools.ModeReadOnly)
		if err != nil {
			return nil, err
		}
		base, err := codingtools.NewWithBackend(roBackend, names)
		if err != nil {
			return nil, err
		}
		tools = append(tools, base...)
		for _, t := range h.runtime.mcpTools {
			if ro, ok := t.(mcpclient.ReadOnlyTool); ok && ro.IsReadOnly() {
				tools = append(tools, t)
			}
		}
	default:
		return nil, fmt.Errorf("unknown exec mode %q", h.runtime.mode)
	}

	if h.runtime.subagents && routes != nil && h.target != nil {
		var roMCP []agent.Tool
		for _, t := range h.runtime.mcpTools {
			if ro, ok := t.(mcpclient.ReadOnlyTool); ok && ro.IsReadOnly() {
				roMCP = append(roMCP, t)
			}
		}
		tools = append(tools, orchestrate.NewForkJoinTool(h.runtime.pool, orchestrate.AgentSpec{
			Engine:     orchestrate.EngineDurable,
			Provider:   routes.execution(),
			Model:      h.target.Model(),
			Mode:       codingtools.ModeReadOnly,
			WorkDir:    res.CWD,
			ExtraTools: roMCP,
		}))
	}
	return tools, nil
}

// journalStateDir derives a deterministic state directory per persisted durable
// session path so SIGKILL restarts locate the same single-file pre-image journal.
func (h *toolHost) journalStateDir(cwd string) (dir string, ephemeral bool) {
	if h.target != nil && h.target.Path() != "" {
		sum := sha256.Sum256([]byte(h.target.Path() + "\x00" + cwd))
		return filepath.Join(h.home, "journals", hex.EncodeToString(sum[:8])), false
	}
	sum := sha256.Sum256([]byte(cwd))
	return filepath.Join(h.home, "journals", "mem-"+hex.EncodeToString(sum[:4])+"-"+rand.Text()[:8]), true
}

func (h *toolHost) currentMode() execMode {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runtime == nil || h.runtime.mode == "" {
		return execModeHost
	}
	return h.runtime.mode
}

func (h *toolHost) statusBadge() string {
	return "[" + string(h.currentMode()) + "]"
}

func (h *toolHost) modeCommand(ctx context.Context, args string) (string, error) {
	fields := strings.Fields(args)
	if len(fields) == 0 {
		h.mu.Lock()
		rt := h.runtime
		h.mu.Unlock()
		if rt == nil {
			return "mode=host", nil
		}
		return fmt.Sprintf("mode=%s", rt.mode), nil
	}
	target, err := parseExecMode(fields[0])
	if err != nil {
		return "", err
	}
	return h.switchExecMode(ctx, target)
}

func (h *toolHost) switchExecMode(ctx context.Context, target execMode) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runtime == nil {
		h.runtime = &modeRuntime{mode: execModeHost}
	}
	prev := h.runtime.mode
	h.runtime.mode = target

	c := h.commands
	c.mu.RLock()
	res := c.res
	c.mu.RUnlock()
	if res == nil {
		res = &resources.Resources{CWD: h.cwd}
	}
	tools, err := h.buildModeTools(ctx, res, c.routes)
	if err != nil {
		h.runtime.mode = prev
		return "", err
	}
	c.modelControlMu.Lock()
	execution := c.routes.execution()
	system := h.modeSystemPrompt(res, tools)
	_, setErr := h.target.SetExecution(execution, system, tools)
	c.modelControlMu.Unlock()
	if setErr != nil {
		h.runtime.mode = prev
		return "", setErr
	}
	return fmt.Sprintf("mode=%s", target), nil
}

func (h *toolHost) traceCommand(args string) (string, error) {
	h.mu.Lock()
	tracePath := ""
	if h.runtime != nil {
		tracePath = h.runtime.tracePath
	}
	h.mu.Unlock()

	traceID := strings.TrimSpace(args)
	if traceID == "" && h.target != nil {
		traceID = h.target.TraceID()
	}
	var out strings.Builder
	if traceID != "" {
		fmt.Fprintf(&out, "trace_id=%s\n", traceID)
	}
	if tracePath == "" {
		if traceID == "" {
			return "no active trace_id and no --trace-file configured", nil
		}
		out.WriteString("(no --trace-file configured; use this trace_id to query gateway /admin/traces/" + traceID + ")")
		return out.String(), nil
	}
	events, err := trace.ReadFile(tracePath, trace.Filter{TraceID: traceID})
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			out.WriteString("no trace events recorded yet")
			return out.String(), nil
		}
		return "", err
	}
	if err := trace.Format(&out, events); err != nil {
		return "", err
	}
	return strings.TrimRight(out.String(), "\n"), nil
}

func stringSetting(res *resources.Resources, key string) string {
	if res == nil || res.Settings == nil {
		return ""
	}
	raw, ok := res.Settings[key]
	if !ok {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return strings.TrimSpace(s)
	}
	return ""
}

func boolSetting(res *resources.Resources, key string) bool {
	if res == nil || res.Settings == nil {
		return false
	}
	raw, ok := res.Settings[key]
	if !ok {
		return false
	}
	var b bool
	return json.Unmarshal(raw, &b) == nil && b
}
