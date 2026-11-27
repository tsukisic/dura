package cli

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/mcpclient"
	"github.com/tsukisic/gopi/orchestrate"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/sandbox"
	"github.com/tsukisic/gopi/trace"
)

type execMode string

const (
	execModeHost     execMode = "host"
	execModeReadOnly execMode = "readonly"
	execModeSandbox  execMode = "sandbox"
)

func parseExecMode(raw string) (execMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "host":
		return execModeHost, nil
	case "readonly", "ro":
		return execModeReadOnly, nil
	case "sandbox":
		return execModeSandbox, nil
	default:
		return "", fmt.Errorf("unknown exec mode %q (use host, readonly, or sandbox)", raw)
	}
}

func isExecModeArg(token string) bool {
	switch strings.ToLower(strings.TrimSpace(token)) {
	case "host", "readonly", "ro", "sandbox":
		return true
	default:
		return false
	}
}

type modeRuntime struct {
	mode         execMode
	sandboxImage string
	sandboxWS    *sandbox.WorkspaceHandle
	sandboxState string
	mcpTools     []agent.Tool
	mcpDiscovered bool
	tracePath    string
	traceRec     *trace.Recorder
	pool         *orchestrate.Pool
	subagents    bool
}

func (m *modeRuntime) close() error {
	if m == nil || m.traceRec == nil {
		return nil
	}
	return m.traceRec.Close()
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
	if h.runtime.sandboxImage == "" {
		h.runtime.sandboxImage = h.options.sandboxImage
		if h.runtime.sandboxImage == "" {
			h.runtime.sandboxImage = stringSetting(res, "sandboxImage")
		}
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
		// Non-fatal: keep model session usable if optional /mcp probe fails.
		if h.options.verbose {
			fmt.Fprintf(h.stderr, "mcp probe (%s): %v\n", model.BaseURL, err)
		}
		return nil
	}
	return tools
}

func (h *toolHost) buildModeTools(res *resources.Resources, routes *modelRoutes) ([]agent.Tool, error) {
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
	case execModeSandbox:
		if strings.TrimSpace(h.runtime.sandboxImage) == "" {
			return nil, errors.New("sandbox mode requires --sandbox-image (or settings.sandboxImage, or /mode sandbox <image>)")
		}
		if h.runtime.sandboxWS == nil {
			stateDir := h.newSandboxStateDir(res.CWD)
			ws, err := sandbox.OpenPrivateCopy(res.CWD, stateDir)
			if err != nil {
				return nil, err
			}
			h.runtime.sandboxWS = ws
			h.runtime.sandboxState = stateDir
		}
		rec := h.runtime.traceRec
		backend, err := sandbox.NewDockerBackend(sandbox.DockerConfig{
			Workspace: h.runtime.sandboxWS,
			Image:     h.runtime.sandboxImage,
			OnEvent: func(e sandbox.DockerEvent) {
				if rec == nil {
					return
				}
				code := e.ExitCode
				_ = rec.Record(trace.Event{
					Kind:          "container",
					TraceID:       e.TraceID,
					AgentID:       e.AgentID,
					ParentAgentID: e.ParentAgentID,
					ToolCallID:    e.ToolCallID,
					IntentID:      e.IntentID,
					ToolName:      "bash",
					Container:     e.ContainerName,
					ExitCode:      &code,
					KillReason:    e.KillReason,
					DurationMS:    e.Elapsed.Milliseconds(),
				})
			},
		})
		if err != nil {
			return nil, err
		}
		base, err := sandbox.NewTools(backend, codingtools.ModeExecute)
		if err != nil {
			return nil, err
		}
		tools = append(tools, base...)
		tools = append(tools, h.runtime.mcpTools...)
	default:
		return nil, fmt.Errorf("unknown exec mode %q", h.runtime.mode)
	}

	if h.runtime.subagents && routes != nil && h.target != nil {
		wsRoot := res.CWD
		if h.runtime.mode == execModeSandbox && h.runtime.sandboxWS != nil {
			if dir, err := h.runtime.sandboxWS.WorkDir(); err == nil {
				wsRoot = dir
			}
		}
		roWS, err := sandbox.OpenReadOnly(wsRoot)
		if err != nil {
			return nil, err
		}
		var roMCP []agent.Tool
		for _, t := range h.runtime.mcpTools {
			if ro, ok := t.(mcpclient.ReadOnlyTool); ok && ro.IsReadOnly() {
				roMCP = append(roMCP, t)
			}
		}
		tools = append(tools, orchestrate.NewForkJoinTool(h.runtime.pool, orchestrate.AgentSpec{
			Engine:     orchestrate.EngineSession,
			Provider:   routes.execution(),
			Model:      h.target.Model(),
			Mode:       codingtools.ModeReadOnly,
			Workspace:  roWS,
			ExtraTools: roMCP,
		}))
	}
	return tools, nil
}

func (h *toolHost) newSandboxStateDir(cwd string) string {
	sum := sha256.Sum256([]byte(cwd))
	return filepath.Join(h.home, "sandboxes", hex.EncodeToString(sum[:6])+"-"+rand.Text()[:8])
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
		info := fmt.Sprintf("mode=%s", rt.mode)
		if rt.mode == execModeSandbox {
			info += fmt.Sprintf(" (image=%s)", rt.sandboxImage)
			if rt.sandboxWS != nil {
				if diff, err := rt.sandboxWS.ExportDiff(ctx); err == nil && strings.TrimSpace(diff) != "" {
					info += " [unapplied changes; use /diff]"
				}
			}
		}
		return info, nil
	}

	target, err := parseExecMode(fields[0])
	if err != nil {
		return "", err
	}
	var imageOverride string
	var discard bool
	for _, f := range fields[1:] {
		if f == "discard" || f == "--discard" {
			discard = true
		} else if imageOverride == "" {
			imageOverride = f
		}
	}
	return h.switchExecMode(ctx, target, imageOverride, discard, false)
}

func (h *toolHost) switchExecMode(ctx context.Context, target execMode, imageOverride string, discard, resetSandbox bool) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.runtime == nil {
		h.runtime = &modeRuntime{mode: execModeHost}
	}
	prev := h.runtime.mode
	// Guardrail: leaving sandbox with unapplied diff must be explicit to avoid losing edits or confusing context.
	if prev == execModeSandbox && target != execModeSandbox && h.runtime.sandboxWS != nil && !discard {
		diff, err := h.runtime.sandboxWS.ExportDiff(ctx)
		if err != nil {
			return "", fmt.Errorf("check sandbox diff before switching: %w", err)
		}
		if strings.TrimSpace(diff) != "" {
			return "", fmt.Errorf("sandbox has unapplied changes; run /diff (or /diff apply) first, or /mode %s discard to drop them", target)
		}
	}
	if imageOverride != "" {
		h.runtime.sandboxImage = imageOverride
	}
	if target == execModeSandbox && strings.TrimSpace(h.runtime.sandboxImage) == "" {
		return "", errors.New("sandbox mode requires an image: /mode sandbox <image> (or --sandbox-image)")
	}
	oldWS := h.runtime.sandboxWS
	oldState := h.runtime.sandboxState
	if target != execModeSandbox || resetSandbox || prev != execModeSandbox {
		h.runtime.sandboxWS = nil
		h.runtime.sandboxState = ""
	}
	h.runtime.mode = target

	c := h.commands
	c.mu.RLock()
	res := c.res
	c.mu.RUnlock()
	if res == nil {
		res = &resources.Resources{CWD: h.cwd}
	}
	tools, err := h.buildModeTools(res, c.routes)
	if err != nil {
		// Roll back state cleanly on failure.
		h.runtime.mode = prev
		h.runtime.sandboxWS = oldWS
		h.runtime.sandboxState = oldState
		return "", err
	}
	c.modelControlMu.Lock()
	execution := c.routes.execution()
	system := res.SystemPromptWithReader(defaultCodingPrompt(tools), skillReader(tools))
	_, setErr := h.target.SetExecution(execution, system, tools)
	c.modelControlMu.Unlock()
	if setErr != nil {
		h.runtime.mode = prev
		h.runtime.sandboxWS = oldWS
		h.runtime.sandboxState = oldState
		return "", setErr
	}
	switch {
	case target == execModeSandbox && prev == execModeHost:
		return fmt.Sprintf("mode=sandbox (image=%s; private copy initialized from current workspace)", h.runtime.sandboxImage), nil
	case target == execModeSandbox:
		return fmt.Sprintf("mode=sandbox (image=%s)", h.runtime.sandboxImage), nil
	default:
		return fmt.Sprintf("mode=%s", target), nil
	}
}

func (h *toolHost) diffCommand(ctx context.Context, args string) (string, error) {
	h.mu.Lock()
	rt := h.runtime
	cwd := h.cwd
	h.mu.Unlock()
	if rt == nil || rt.mode != execModeSandbox || rt.sandboxWS == nil {
		return "", errors.New("/diff is only available in sandbox mode")
	}
	diff, err := rt.sandboxWS.ExportDiff(ctx)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(diff) == "" {
		return "(no changes in sandbox)", nil
	}
	arg := strings.TrimSpace(args)
	if arg == "" {
		return diff, nil
	}
	if arg == "apply" {
		cmd := exec.CommandContext(ctx, "git", "apply", "--whitespace=nowarn", "-")
		cmd.Dir = cwd
		cmd.Stdin = strings.NewReader(diff)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return "", fmt.Errorf("apply diff failed: %w: %s", err, strings.TrimSpace(stderr.String()))
		}
		return "Applied sandbox diff to " + cwd, nil
	}
	dst := projectPath(cwd, arg)
	if err := os.WriteFile(dst, []byte(diff), 0o644); err != nil {
		return "", err
	}
	return "Exported diff to " + dst, nil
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
