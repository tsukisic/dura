// Package policy provides the shared security/execution policy model and
// settings.json resolver used by CLI, dura-acp, and durad.
//
// Security boundary invariants:
//   - Global user ~/.dura/settings.json is loaded separately from project
//     <cwd>/.dura/settings.json BEFORE merging so user/daemon config defines the
//     security ceiling.
//   - Project settings can only NARROW (never escalate) sandboxMode,
//     networkAccess, agents.enabled, or readableRoots.
//   - Project executable extensions (hooks, mcpServers) require canonical
//     project trust verification and are unconditionally disabled for durad
//     background queue runs (source == "queue").
package policy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tsukisic/dura/hooks"
	"github.com/tsukisic/dura/mcpclient"
	"github.com/tsukisic/dura/resources"
)

// PolicySnapshotVersion is the current schema version persisted in daemon.db.
const PolicySnapshotVersion = 1

// SandboxMode is the standard top-level execution mode aligned with Codex/agy.
type SandboxMode string

const (
	SandboxReadOnly         SandboxMode = "read-only"
	SandboxWorkspaceWrite   SandboxMode = "workspace-write"
	SandboxDangerFullAccess SandboxMode = "danger-full-access"
)

// SandboxBackend selects the isolation runtime for workspace-write mode.
type SandboxBackend string

const (
	BackendOS     SandboxBackend = "os"
	BackendDocker SandboxBackend = "docker"
)

// ParseSandboxMode parses a standard sandboxMode string.
func ParseSandboxMode(raw string) (SandboxMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(SandboxReadOnly):
		return SandboxReadOnly, nil
	case string(SandboxWorkspaceWrite):
		return SandboxWorkspaceWrite, nil
	case string(SandboxDangerFullAccess):
		return SandboxDangerFullAccess, nil
	default:
		return "", fmt.Errorf("unknown sandbox mode %q (use read-only, workspace-write, or danger-full-access)", raw)
	}
}

// ParseSandboxBackend parses a sandboxBackend string.
func ParseSandboxBackend(raw string) (SandboxBackend, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(BackendOS):
		return BackendOS, nil
	case string(BackendDocker):
		return BackendDocker, nil
	default:
		return "", fmt.Errorf("unknown sandbox backend %q (use os or docker)", raw)
	}
}

// ParseLegacyExecMode parses a legacy --exec-mode value.
func ParseLegacyExecMode(raw string) (string, SandboxMode, SandboxBackend, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "host":
		return "host", SandboxDangerFullAccess, BackendOS, nil
	case "readonly", "ro":
		return "readonly", SandboxReadOnly, BackendOS, nil
	case "sandbox":
		return "sandbox", SandboxWorkspaceWrite, BackendOS, nil
	case "container":
		return "container", SandboxWorkspaceWrite, BackendDocker, nil
	default:
		return "", "", "", fmt.Errorf("unknown exec mode %q (use host, readonly, sandbox, or container)", raw)
	}
}

// ParseModeOrLegacy accepts either standard sandboxMode names or legacy execMode aliases.
func ParseModeOrLegacy(raw string) (mode SandboxMode, backend SandboxBackend, legacy string, isLegacy bool, err error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if m, okErr := ParseSandboxMode(trimmed); okErr == nil {
		return m, BackendOS, "", false, nil
	}
	leg, m, b, legErr := ParseLegacyExecMode(trimmed)
	if legErr == nil {
		return m, b, leg, true, nil
	}
	return "", "", "", false, fmt.Errorf("unknown mode %q (use workspace-write, read-only, danger-full-access, or legacy host/readonly/sandbox/container)", raw)
}

// SandboxModeRank returns the monotonic privilege rank: read-only < workspace-write < danger-full-access.
func SandboxModeRank(m SandboxMode) int {
	switch m {
	case SandboxReadOnly:
		return 0
	case SandboxWorkspaceWrite:
		return 1
	case SandboxDangerFullAccess:
		return 2
	default:
		return 0
	}
}

// ToolFilter records CLI/settings tool filtering constraints applied across all modes.
type ToolFilter struct {
	NoTools       bool     `json:"noTools,omitempty"`
	NoBuiltins    bool     `json:"noBuiltins,omitempty"`
	ToolsExplicit bool     `json:"toolsExplicit,omitempty"`
	Tools         []string `json:"tools,omitempty"`
	ExcludeTools  []string `json:"excludeTools,omitempty"`
}

// EffectivePolicy is the resolved, versioned execution policy snapshot shared
// across CLI, dura-acp, durad, and crash recovery.
type EffectivePolicy struct {
	Version        int            `json:"version"`
	LegacyExecMode string         `json:"legacyExecMode,omitempty"`
	SandboxMode    SandboxMode    `json:"sandboxMode"`
	SandboxBackend SandboxBackend `json:"sandboxBackend"`
	NetworkAccess  bool           `json:"networkAccess"`
	SandboxImage   string         `json:"sandboxImage,omitempty"`
	ReadableRoots  []string       `json:"readableRoots,omitempty"`
	AgentsEnabled  bool           `json:"agentsEnabled"`
	ToolFilter     ToolFilter     `json:"toolFilter,omitempty"`
	TraceFile      string         `json:"traceFile,omitempty"`
	MCPURL         string         `json:"mcpUrl,omitempty"`
	MCPTokenEnv    string         `json:"mcpTokenEnv,omitempty"`
}

// IsLegacy reports whether this policy was resolved via a legacy execMode.
func (p EffectivePolicy) IsLegacy() bool {
	return strings.TrimSpace(p.LegacyExecMode) != ""
}

// StoredModeString returns the mode label persisted in active_exec_mode.
func (p EffectivePolicy) StoredModeString() string {
	if p.IsLegacy() {
		return p.LegacyExecMode
	}
	if p.SandboxMode != "" {
		return string(p.SandboxMode)
	}
	return string(SandboxWorkspaceWrite)
}

// ACPModeID returns the canonical standard ACP mode ID advertised in SessionSnapshot.
func (p EffectivePolicy) ACPModeID() string {
	if p.SandboxMode != "" {
		return string(p.SandboxMode)
	}
	return string(SandboxWorkspaceWrite)
}

// LegacyFromExecMode constructs an EffectivePolicy preserving exact legacy
// execMode semantics (used for legacy daemon.db rows where policy_snapshot_version == 0
// or explicit legacy --exec-mode invocations).
func LegacyFromExecMode(execMode, sandboxImage string, agentsEnabled bool) (EffectivePolicy, error) {
	if strings.TrimSpace(execMode) == "" {
		execMode = "host"
	}
	leg, sm, sb, err := ParseLegacyExecMode(execMode)
	if err != nil {
		// Also accept standard sandboxMode strings in case a row stored one.
		if std, stdErr := ParseSandboxMode(execMode); stdErr == nil {
			return EffectivePolicy{
				Version:        PolicySnapshotVersion,
				SandboxMode:    std,
				SandboxBackend: BackendOS,
				SandboxImage:   strings.TrimSpace(sandboxImage),
				AgentsEnabled:  agentsEnabled,
			}, nil
		}
		return EffectivePolicy{}, err
	}
	return EffectivePolicy{
		Version:        PolicySnapshotVersion,
		LegacyExecMode: leg,
		SandboxMode:    sm,
		SandboxBackend: sb,
		NetworkAccess:  false,
		SandboxImage:   strings.TrimSpace(sandboxImage),
		AgentsEnabled:  agentsEnabled,
	}, nil
}

// WithModeSwitch produces a new EffectivePolicy for an interactive/ACP mode switch.
func (p EffectivePolicy) WithModeSwitch(targetMode string) (EffectivePolicy, error) {
	sm, sb, leg, isLegacy, err := ParseModeOrLegacy(targetMode)
	if err != nil {
		return EffectivePolicy{}, err
	}
	next := p
	next.Version = PolicySnapshotVersion
	next.SandboxMode = sm
	if isLegacy {
		next.LegacyExecMode = leg
		next.SandboxBackend = sb
	} else {
		next.LegacyExecMode = ""
		if next.SandboxBackend == "" {
			next.SandboxBackend = BackendOS
		}
	}
	return next, nil
}

// MarshalSnapshot encodes p as canonical JSON.
func (p EffectivePolicy) MarshalSnapshot() (string, error) {
	if p.Version <= 0 {
		p.Version = PolicySnapshotVersion
	}
	b, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// UnmarshalSnapshot decodes a persisted EffectivePolicy snapshot.
func UnmarshalSnapshot(raw string) (EffectivePolicy, error) {
	var p EffectivePolicy
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		return EffectivePolicy{}, err
	}
	if p.SandboxBackend == "" {
		p.SandboxBackend = BackendOS
	}
	if p.SandboxMode == "" {
		if p.LegacyExecMode != "" {
			if _, sm, sb, err := ParseLegacyExecMode(p.LegacyExecMode); err == nil {
				p.SandboxMode = sm
				p.SandboxBackend = sb
			}
		} else {
			p.SandboxMode = SandboxWorkspaceWrite
		}
	}
	return p, nil
}

// ResolveInput holds all inputs for unified config/policy resolution across
// CLI, dura-acp, and durad.
type ResolveInput struct {
	HomeDir               string
	CWD                   string
	Source                string // "cli" | "acp" | "queue"
	Resources             *resources.Resources
	ProjectTrusted        *bool
	FlagSandboxMode       string
	FlagSandboxBackend    string
	FlagNetworkAccess     *bool
	FlagExecMode          string
	FlagSandboxImage      string
	FlagSubagents         *bool
	FlagTraceFile         string
	FlagMCPURL            string
	FlagMCPTokenEnv       string
	FlagMCPConfig         string
	FlagHooksConfig       string
	ToolFilter            ToolFilter
	AdditionalDirectories []string
}

// ResolvedConfig is the complete resolved security policy and extension config.
type ResolvedConfig struct {
	Policy          EffectivePolicy
	UserSettings    map[string]json.RawMessage
	ProjectSettings map[string]json.RawMessage
	ProjectTrusted  bool
	MCPServers      map[string]mcpclient.Config
	MCPDiagnostics  []mcpclient.Diagnostic
	HooksConfig     hooks.Config
	HookDiagnostics []hooks.Diagnostic
}

// Resolve loads user and (if trusted and not queue) project settings separately
// BEFORE merging, enforcing that user/daemon settings define the security ceiling.
func Resolve(in ResolveInput) (ResolvedConfig, error) {
	if strings.TrimSpace(in.FlagSandboxMode) != "" && strings.TrimSpace(in.FlagExecMode) != "" {
		return ResolvedConfig{}, errors.New("cannot combine --sandbox and --exec-mode")
	}

	source := strings.ToLower(strings.TrimSpace(in.Source))
	if source == "" {
		source = "cli"
	}
	isQueue := source == "queue"

	cwd := strings.TrimSpace(in.CWD)
	if cwd == "" && in.Resources != nil {
		cwd = in.Resources.CWD
	}
	if cwd != "" {
		if abs, err := filepath.Abs(cwd); err == nil {
			cwd = abs
		}
	}
	homeDir := strings.TrimSpace(in.HomeDir)
	if homeDir == "" && in.Resources != nil {
		homeDir = in.Resources.Home
	}
	if homeDir != "" {
		if abs, err := filepath.Abs(homeDir); err == nil {
			homeDir = abs
		}
	}

	// 1. Load user-global settings (~/.dura/settings.json) separately.
	var userSettings map[string]json.RawMessage
	if in.Resources != nil {
		userSettings = in.Resources.UserSettingsMap()
	} else if homeDir != "" {
		if m, err := resources.ReadUserSettings(homeDir); err == nil {
			userSettings = m
		}
	}

	// 2. Determine canonical project trust (always false for background queue).
	projectTrusted := false
	if !isQueue {
		if in.ProjectTrusted != nil {
			projectTrusted = *in.ProjectTrusted
		} else if in.Resources != nil {
			projectTrusted = in.Resources.Trusted
		} else if cwd != "" && homeDir != "" {
			if trusted, found, err := resources.LookupTrust(cwd, homeDir); err == nil && found && trusted {
				projectTrusted = true
			}
		}
	}

	// 3. Load project settings (<cwd>/.dura/settings.json) ONLY when trusted and not queue.
	var projectSettings map[string]json.RawMessage
	if projectTrusted && !isQueue {
		if in.Resources != nil {
			projectSettings = in.Resources.ProjectSettingsMap()
		} else if cwd != "" {
			projDir := filepath.Join(cwd, resources.ProjectDir)
			if homeDir == "" || !sameCleanDir(projDir, homeDir) {
				if m, err := readSettingsJSON(filepath.Join(projDir, "settings.json")); err == nil {
					projectSettings = m
				}
			}
		}
	}

	// 4. Resolve sandboxMode, sandboxBackend, and legacyExecMode (user defines ceiling).
	var (
		sandboxMode    SandboxMode
		sandboxBackend SandboxBackend
		legacyExecMode string
	)
	hasExplicitModeFlag := strings.TrimSpace(in.FlagSandboxMode) != "" || strings.TrimSpace(in.FlagExecMode) != ""
	switch {
	case strings.TrimSpace(in.FlagExecMode) != "":
		leg, sm, sb, err := ParseLegacyExecMode(in.FlagExecMode)
		if err != nil {
			return ResolvedConfig{}, err
		}
		legacyExecMode = leg
		sandboxMode = sm
		sandboxBackend = sb
	case strings.TrimSpace(in.FlagSandboxMode) != "":
		sm, err := ParseSandboxMode(in.FlagSandboxMode)
		if err != nil {
			return ResolvedConfig{}, err
		}
		sandboxMode = sm
	case isQueue:
		// Background queue always defaults to workspace-write unless explicitly overridden via flag.
		sandboxMode = SandboxWorkspaceWrite
		sandboxBackend = BackendOS
	default:
		if rawSM := rawStringSetting(userSettings, "sandboxMode"); rawSM != "" {
			sm, err := ParseSandboxMode(rawSM)
			if err != nil {
				return ResolvedConfig{}, fmt.Errorf("settings sandboxMode: %w", err)
			}
			sandboxMode = sm
		} else if rawEM := rawStringSetting(userSettings, "execMode"); rawEM != "" {
			leg, sm, sb, err := ParseLegacyExecMode(rawEM)
			if err != nil {
				return ResolvedConfig{}, fmt.Errorf("settings execMode: %w", err)
			}
			legacyExecMode = leg
			sandboxMode = sm
			sandboxBackend = sb
		} else {
			// New default when neither sandboxMode nor legacy execMode is set.
			sandboxMode = SandboxWorkspaceWrite
			sandboxBackend = BackendOS
		}
	}

	// Project settings may NARROW sandboxMode (lower privilege rank), NEVER escalate.
	if !hasExplicitModeFlag && len(projectSettings) > 0 {
		if rawSM := rawStringSetting(projectSettings, "sandboxMode"); rawSM != "" {
			if projSM, err := ParseSandboxMode(rawSM); err == nil && SandboxModeRank(projSM) < SandboxModeRank(sandboxMode) {
				sandboxMode = projSM
				legacyExecMode = ""
			}
		} else if rawEM := rawStringSetting(projectSettings, "execMode"); rawEM != "" {
			if leg, projSM, projSB, err := ParseLegacyExecMode(rawEM); err == nil && SandboxModeRank(projSM) < SandboxModeRank(sandboxMode) {
				sandboxMode = projSM
				sandboxBackend = projSB
				if legacyExecMode != "" {
					legacyExecMode = leg
				}
			}
		}
	}

	// Resolve sandboxBackend.
	if strings.TrimSpace(in.FlagSandboxBackend) != "" {
		sb, err := ParseSandboxBackend(in.FlagSandboxBackend)
		if err != nil {
			return ResolvedConfig{}, err
		}
		sandboxBackend = sb
	} else if sandboxBackend == "" {
		if rawSB := rawStringSetting(userSettings, "sandboxBackend"); rawSB != "" {
			sb, err := ParseSandboxBackend(rawSB)
			if err != nil {
				return ResolvedConfig{}, fmt.Errorf("settings sandboxBackend: %w", err)
			}
			sandboxBackend = sb
		} else {
			sandboxBackend = BackendOS
		}
	}

	// Resolve sandboxImage.
	sandboxImage := strings.TrimSpace(in.FlagSandboxImage)
	if sandboxImage == "" {
		sandboxImage = rawStringSetting(userSettings, "sandboxImage")
	}
	if sandboxImage == "" && len(projectSettings) > 0 {
		sandboxImage = rawStringSetting(projectSettings, "sandboxImage")
	}

	// 5. Resolve networkAccess (queue defaults to false; project can only narrow true -> false).
	networkAccess := false
	if isQueue {
		if in.FlagNetworkAccess != nil {
			networkAccess = *in.FlagNetworkAccess
		}
	} else {
		if v, ok := rawBoolSetting(userSettings, "networkAccess"); ok {
			networkAccess = v
		}
		if in.FlagNetworkAccess != nil {
			networkAccess = *in.FlagNetworkAccess
		} else if len(projectSettings) > 0 {
			if v, ok := rawBoolSetting(projectSettings, "networkAccess"); ok && !v {
				networkAccess = false
			}
		}
	}

	// 6. Resolve agents.enabled (default true for new sandboxMode sessions; false for legacy execMode unless opted in).
	agentsEnabled := legacyExecMode == ""
	if v, ok := parseAgentsEnabled(userSettings); ok {
		agentsEnabled = v
	}
	if in.FlagSubagents != nil {
		agentsEnabled = *in.FlagSubagents
	} else if len(projectSettings) > 0 {
		if v, ok := parseAgentsEnabled(projectSettings); ok && !v {
			agentsEnabled = false
		}
	}

	// 7. Resolve readableRoots from user settings (`filesystem.readableRoots`) + ACP additionalDirectories.
	// Project settings are NOT permitted to add arbitrary host paths outside cwd.
	var rawReadable []string
	rawReadable = append(rawReadable, parseFilesystemReadableRoots(userSettings)...)
	rawReadable = append(rawReadable, in.AdditionalDirectories...)
	readableRoots, err := NormalizeReadableRoots(cwd, rawReadable)
	if err != nil {
		return ResolvedConfig{}, fmt.Errorf("readableRoots: %w", err)
	}

	// 8. Resolve tool filter (defaultTools from user/trusted project settings when --tools not explicit).
	tf := in.ToolFilter
	if !tf.ToolsExplicit && len(tf.Tools) == 0 {
		if configured, ok, err := parseDefaultTools(projectSettings); err != nil {
			return ResolvedConfig{}, fmt.Errorf("defaultTools: %w", err)
		} else if ok {
			tf.Tools = configured
		} else if configured, ok, err := parseDefaultTools(userSettings); err != nil {
			return ResolvedConfig{}, fmt.Errorf("defaultTools: %w", err)
		} else if ok {
			tf.Tools = configured
		}
	}

	// 9. Resolve traceFile, mcpUrl, mcpTokenEnv (user settings ceiling; project cannot override trace/mcpUrl for queue).
	traceFile := strings.TrimSpace(in.FlagTraceFile)
	if traceFile == "" {
		traceFile = rawStringSetting(userSettings, "traceFile")
	}
	if traceFile == "" && len(projectSettings) > 0 {
		traceFile = rawStringSetting(projectSettings, "traceFile")
	}
	mcpURL := strings.TrimSpace(in.FlagMCPURL)
	if mcpURL == "" {
		mcpURL = rawStringSetting(userSettings, "mcpUrl")
	}
	if mcpURL == "" && len(projectSettings) > 0 {
		mcpURL = rawStringSetting(projectSettings, "mcpUrl")
	}
	mcpTokenEnv := strings.TrimSpace(in.FlagMCPTokenEnv)
	if mcpTokenEnv == "" {
		mcpTokenEnv = rawStringSetting(userSettings, "mcpTokenEnv")
	}
	if mcpTokenEnv == "" && len(projectSettings) > 0 {
		mcpTokenEnv = rawStringSetting(projectSettings, "mcpTokenEnv")
	}

	// 10. Resolve MCP servers & Hooks with strict trust & queue boundary.
	mcpServers, mcpDiags, err := resolveMCPServers(userSettings, projectSettings, cwd, homeDir, projectTrusted, isQueue, in.FlagMCPConfig)
	if err != nil {
		return ResolvedConfig{}, err
	}
	hooksCfg, hookDiags, err := resolveHooksConfig(userSettings, projectSettings, cwd, homeDir, projectTrusted, isQueue, in.FlagHooksConfig)
	if err != nil {
		return ResolvedConfig{}, err
	}

	eff := EffectivePolicy{
		Version:        PolicySnapshotVersion,
		LegacyExecMode: legacyExecMode,
		SandboxMode:    sandboxMode,
		SandboxBackend: sandboxBackend,
		NetworkAccess:  networkAccess,
		SandboxImage:   sandboxImage,
		ReadableRoots:  readableRoots,
		AgentsEnabled:  agentsEnabled,
		ToolFilter:     tf,
		TraceFile:      traceFile,
		MCPURL:         mcpURL,
		MCPTokenEnv:    mcpTokenEnv,
	}

	return ResolvedConfig{
		Policy:          eff,
		UserSettings:    userSettings,
		ProjectSettings: projectSettings,
		ProjectTrusted:  projectTrusted,
		MCPServers:      mcpServers,
		MCPDiagnostics:  mcpDiags,
		HooksConfig:     hooksCfg,
		HookDiagnostics: hookDiags,
	}, nil
}

// NormalizeReadableRoots canonicalizes, deduplicates, and sorts extra read-only
// directory paths (used for filesystem.readableRoots and ACP additionalDirectories).
func NormalizeReadableRoots(cwd string, raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	canonCWD := ""
	if strings.TrimSpace(cwd) != "" {
		if abs, err := filepath.Abs(cwd); err == nil {
			if real, err := filepath.EvalSymlinks(abs); err == nil {
				canonCWD = filepath.Clean(real)
			} else {
				canonCWD = filepath.Clean(abs)
			}
		}
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		p := trimmed
		if p == "~" || strings.HasPrefix(p, "~/") || strings.HasPrefix(p, "~\\") {
			home, err := os.UserHomeDir()
			if err != nil {
				return nil, fmt.Errorf("expand home for %q: %w", trimmed, err)
			}
			p = filepath.Join(home, p[1:])
		} else if !filepath.IsAbs(p) && canonCWD != "" {
			p = filepath.Join(canonCWD, p)
		}
		abs, err := filepath.Abs(p)
		if err != nil {
			return nil, fmt.Errorf("resolve %q: %w", trimmed, err)
		}
		resolved := filepath.Clean(abs)
		if real, err := filepath.EvalSymlinks(abs); err == nil {
			resolved = filepath.Clean(real)
		}
		if canonCWD != "" && resolved == canonCWD {
			continue
		}
		if _, dup := seen[resolved]; dup {
			continue
		}
		seen[resolved] = struct{}{}
		out = append(out, resolved)
	}
	slices.Sort(out)
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// CanonicalDirsHash computes a deterministic hash over canonicalized directory paths.
func CanonicalDirsHash(dirs []string) string {
	if len(dirs) == 0 {
		return ""
	}
	cp := slices.Clone(dirs)
	slices.Sort(cp)
	sum := sha256.Sum256([]byte(strings.Join(cp, "\x00")))
	return hex.EncodeToString(sum[:16])
}

// FilterBuiltinToolNames applies ToolFilter across any mode's allowed built-in
// tool names. The result is strictly a subset (intersection) of allowedNames,
// preserving allowedNames' order so modes never escalate tools.
//
// When filter.ToolsExplicit is false and len(filter.Tools) == 0, defaultNames
// (which may be a subset of allowedNames, e.g. 4 tools for host) is used as the
// starting set before applying ExcludeTools.
func FilterBuiltinToolNames(allowedNames, defaultNames []string, filter ToolFilter) ([]string, error) {
	if filter.NoTools || filter.NoBuiltins {
		return nil, nil
	}
	if len(allowedNames) == 0 {
		return nil, nil
	}
	allowedSet := make(map[string]bool, len(allowedNames))
	for _, n := range allowedNames {
		allowedSet[n] = true
	}

	// Build full universe of known built-in names so unknown tool names still error
	// cleanly while valid write tools requested in read-only mode are safely intersected out.
	allKnown := []string{"read", "bash", "edit", "write", "grep", "find", "ls"}
	selection := filter.Tools
	if selection == nil && !filter.ToolsExplicit {
		if len(defaultNames) > 0 {
			selection = defaultNames
		} else {
			selection = allowedNames
		}
	}

	selected := make(map[string]bool)
	changes := len(selection) > 0 && (strings.HasPrefix(selection[0], "+") || strings.HasPrefix(selection[0], "-"))
	if changes {
		base := defaultNames
		if len(base) == 0 {
			base = allowedNames
		}
		for _, name := range base {
			selected[name] = true
		}
	}
	for _, p := range selection {
		change := strings.HasPrefix(p, "+") || strings.HasPrefix(p, "-")
		if change != changes {
			return nil, errors.New("use either a tool allowlist or +/- changes")
		}
		enable := !strings.HasPrefix(p, "-")
		if change {
			p = p[1:]
		}
		matched := false
		for _, name := range allKnown {
			ok, err := path.Match(p, name)
			if err != nil {
				return nil, fmt.Errorf("invalid tool pattern %q: %w", p, err)
			}
			if ok {
				selected[name] = enable
				matched = true
			}
		}
		if !matched && !strings.ContainsAny(p, "*?[") {
			return nil, fmt.Errorf("unknown tool %q", p)
		}
	}
	for name := range selected {
		for _, ex := range filter.ExcludeTools {
			if ok, _ := path.Match(ex, name); ok {
				delete(selected, name)
				break
			}
		}
	}

	out := make([]string, 0, len(allowedNames))
	for _, name := range allowedNames {
		if selected[name] && allowedSet[name] {
			out = append(out, name)
		}
	}
	return out, nil
}

func sameCleanDir(a, b string) bool {
	ca, _ := filepath.Abs(a)
	cb, _ := filepath.Abs(b)
	if ra, err := filepath.EvalSymlinks(ca); err == nil {
		ca = ra
	}
	if rb, err := filepath.EvalSymlinks(cb); err == nil {
		cb = rb
	}
	return filepath.Clean(ca) == filepath.Clean(cb)
}

func readSettingsJSON(path string) (map[string]json.RawMessage, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(bytes.TrimPrefix(data, []byte("\ufeff")), &m); err != nil {
		return nil, err
	}
	return m, nil
}

func rawStringSetting(m map[string]json.RawMessage, key string) string {
	if len(m) == 0 {
		return ""
	}
	raw, ok := m[key]
	if !ok || len(bytes.TrimSpace(raw)) == 0 {
		return ""
	}
	var val string
	if json.Unmarshal(raw, &val) == nil {
		return strings.TrimSpace(val)
	}
	return ""
}

func rawBoolSetting(m map[string]json.RawMessage, key string) (bool, bool) {
	if len(m) == 0 {
		return false, false
	}
	raw, ok := m[key]
	if !ok || len(bytes.TrimSpace(raw)) == 0 {
		return false, false
	}
	var val *bool
	if json.Unmarshal(raw, &val) == nil && val != nil {
		return *val, true
	}
	return false, false
}

func parseAgentsEnabled(m map[string]json.RawMessage) (bool, bool) {
	if len(m) == 0 {
		return false, false
	}
	if raw, ok := m["agents"]; ok && len(bytes.TrimSpace(raw)) > 0 {
		var obj struct {
			Enabled *bool `json:"enabled"`
		}
		if json.Unmarshal(raw, &obj) == nil && obj.Enabled != nil {
			return *obj.Enabled, true
		}
	}
	return rawBoolSetting(m, "subagents")
}

func parseFilesystemReadableRoots(m map[string]json.RawMessage) []string {
	if len(m) == 0 {
		return nil
	}
	raw, ok := m["filesystem"]
	if !ok || len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	var obj struct {
		ReadableRoots []string `json:"readableRoots"`
	}
	if json.Unmarshal(raw, &obj) == nil {
		return obj.ReadableRoots
	}
	return nil
}

func parseDefaultTools(m map[string]json.RawMessage) ([]string, bool, error) {
	if len(m) == 0 {
		return nil, false, nil
	}
	raw, ok := m["defaultTools"]
	if !ok || len(bytes.TrimSpace(raw)) == 0 {
		return nil, false, nil
	}
	var configured []string
	if err := json.Unmarshal(raw, &configured); err != nil {
		return nil, false, err
	}
	if configured == nil {
		return nil, false, nil
	}
	return configured, true, nil
}

// --- Shared MCP & Hooks config loaders ---

type mcpServerEntry struct {
	Transport               string            `json:"transport,omitempty"`
	URL                     string            `json:"url,omitempty"`
	Endpoint                string            `json:"endpoint,omitempty"`
	Headers                 map[string]string `json:"headers,omitempty"`
	BearerToken             string            `json:"bearerToken,omitempty"`
	BearerTokenEnv          string            `json:"bearerTokenEnv,omitempty"`
	Command                 string            `json:"command,omitempty"`
	Args                    []string          `json:"args,omitempty"`
	Env                     map[string]string `json:"env,omitempty"`
	CWD                     string            `json:"cwd,omitempty"`
	ToolPrefix              string            `json:"toolPrefix,omitempty"`
	Trusted                 bool              `json:"trusted,omitempty"`
	ContractVersion         string            `json:"contractVersion,omitempty"`
	ReadOnlyAllowlist       map[string]string `json:"readOnlyAllowlist,omitempty"`
	ProtocolVersion         string            `json:"protocolVersion,omitempty"`
	AllowedProtocolVersions []string          `json:"allowedProtocolVersions,omitempty"`
	Required                bool              `json:"required,omitempty"`
	Disabled                bool              `json:"disabled,omitempty"`
}

func (e mcpServerEntry) isStdio() bool {
	switch strings.ToLower(strings.TrimSpace(e.Transport)) {
	case "stdio":
		return true
	case "http", "streamable-http", "streamable_http":
		return false
	default:
		return strings.TrimSpace(e.Command) != ""
	}
}

func (e mcpServerEntry) toClientConfig(serverName, baseDir string) mcpclient.Config {
	endpoint := strings.TrimSpace(e.URL)
	if endpoint == "" {
		endpoint = strings.TrimSpace(e.Endpoint)
	}
	token := strings.TrimSpace(e.BearerToken)
	if token == "" && strings.TrimSpace(e.BearerTokenEnv) != "" {
		token = os.Getenv(strings.TrimSpace(e.BearerTokenEnv))
	}
	cwd := strings.TrimSpace(e.CWD)
	if cwd != "" && !filepath.IsAbs(cwd) && baseDir != "" {
		cwd = filepath.Join(baseDir, cwd)
	}
	return mcpclient.Config{
		ServerName:              serverName,
		Transport:               e.Transport,
		Endpoint:                endpoint,
		Headers:                 e.Headers,
		BearerToken:             token,
		Command:                 e.Command,
		Args:                    e.Args,
		Env:                     e.Env,
		CWD:                     cwd,
		ToolPrefix:              e.ToolPrefix,
		Trusted:                 e.Trusted,
		ContractVersion:         e.ContractVersion,
		ReadOnlyAllowlist:       e.ReadOnlyAllowlist,
		ProtocolVersion:         e.ProtocolVersion,
		AllowedProtocolVersions: e.AllowedProtocolVersions,
		Required:                e.Required,
	}
}

func decodeMCPServersMap(raw json.RawMessage) (map[string]mcpServerEntry, error) {
	if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, nil
	}
	var entries map[string]mcpServerEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, fmt.Errorf("decode mcpServers: %w", err)
	}
	return entries, nil
}

func applyMCPEntries(dst map[string]mcpclient.Config, entries map[string]mcpServerEntry, baseDir string) {
	names := make([]string, 0, len(entries))
	for name := range entries {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		entry := entries[name]
		if entry.Disabled {
			delete(dst, name)
			continue
		}
		dst[name] = entry.toClientConfig(name, baseDir)
	}
}

func resolveMCPServers(
	userSettings, projectSettings map[string]json.RawMessage,
	cwd, homeDir string,
	projectTrusted, isQueue bool,
	flagMCPConfig string,
) (map[string]mcpclient.Config, []mcpclient.Diagnostic, error) {
	configs := make(map[string]mcpclient.Config)
	var diags []mcpclient.Diagnostic

	// 1. User-global settings (~/.dura/settings.json): always allowed.
	if raw, ok := userSettings["mcpServers"]; ok {
		entries, err := decodeMCPServersMap(raw)
		if err != nil {
			diags = append(diags, mcpclient.Diagnostic{Server: "user-settings", Stage: "config", Err: err})
		} else {
			applyMCPEntries(configs, entries, cwd)
		}
	}

	// 2. Project-level settings (<cwd>/.dura/settings.json): strictly trust-gated & disabled in queue.
	if projectTrusted && !isQueue {
		if raw, ok := projectSettings["mcpServers"]; ok {
			entries, err := decodeMCPServersMap(raw)
			if err != nil {
				diags = append(diags, mcpclient.Diagnostic{Server: "project-settings", Stage: "config", Err: err})
			} else {
				applyMCPEntries(configs, entries, cwd)
			}
		}
	} else if !isQueue && cwd != "" {
		// Emit trust diagnostic if untrusted project defines stdio MCP servers.
		projDir := filepath.Join(cwd, resources.ProjectDir)
		if homeDir == "" || !sameCleanDir(projDir, homeDir) {
			if m, err := readSettingsJSON(filepath.Join(projDir, "settings.json")); err == nil {
				if raw, ok := m["mcpServers"]; ok {
					if entries, err := decodeMCPServersMap(raw); err == nil {
						names := make([]string, 0, len(entries))
						for name := range entries {
							names = append(names, name)
						}
						slices.Sort(names)
						for _, name := range names {
							entry := entries[name]
							if !entry.Disabled && entry.isStdio() {
								diags = append(diags, mcpclient.Diagnostic{
									Server: name,
									Stage:  "trust",
									Err:    errors.New("project-level stdio MCP server rejected because project is not trusted"),
								})
							}
						}
					}
				}
			}
		}
	}

	// 3. Explicit CLI --mcp-config <path>: always allowed and merged on top.
	if cfgPath := strings.TrimSpace(flagMCPConfig); cfgPath != "" {
		absPath, err := filepath.Abs(cfgPath)
		if err != nil {
			return nil, diags, fmt.Errorf("resolve --mcp-config %q: %w", cfgPath, err)
		}
		data, err := os.ReadFile(absPath)
		if err != nil {
			return nil, diags, fmt.Errorf("read --mcp-config %q: %w", cfgPath, err)
		}
		var file struct {
			MCPServers map[string]mcpServerEntry `json:"mcpServers"`
		}
		if err := json.Unmarshal(bytes.TrimPrefix(data, []byte("\ufeff")), &file); err != nil {
			return nil, diags, fmt.Errorf("parse --mcp-config %q: %w", cfgPath, err)
		}
		if file.MCPServers == nil {
			return nil, diags, fmt.Errorf("parse --mcp-config %q: missing mcpServers object", cfgPath)
		}
		applyMCPEntries(configs, file.MCPServers, filepath.Dir(absPath))
	}

	return configs, diags, nil
}

func resolveHooksConfig(
	userSettings, projectSettings map[string]json.RawMessage,
	cwd, homeDir string,
	projectTrusted, isQueue bool,
	flagHooksConfig string,
) (hooks.Config, []hooks.Diagnostic, error) {
	var cfg hooks.Config
	var diags []hooks.Diagnostic

	// 1. User-global settings (~/.dura/settings.json): always allowed.
	if raw, ok := userSettings["hooks"]; ok && len(bytes.TrimSpace(raw)) > 0 && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		parsed, err := hooks.ParseConfig(raw)
		if err != nil {
			diags = append(diags, hooks.Diagnostic{Stage: "config", Name: "user-settings", Err: err})
		} else {
			cfg = cfg.Merge(parsed.ResolveBaseDir(cwd))
		}
	}

	// 2. Project-level settings (<cwd>/.dura/settings.json): strictly trust-gated & disabled in queue.
	if projectTrusted && !isQueue {
		if raw, ok := projectSettings["hooks"]; ok && len(bytes.TrimSpace(raw)) > 0 && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			parsed, err := hooks.ParseConfig(raw)
			if err != nil {
				diags = append(diags, hooks.Diagnostic{Stage: "config", Name: "project-settings", Err: err})
			} else {
				cfg = cfg.Merge(parsed.ResolveBaseDir(cwd))
			}
		}
	} else if !isQueue && cwd != "" {
		projDir := filepath.Join(cwd, resources.ProjectDir)
		if homeDir == "" || !sameCleanDir(projDir, homeDir) {
			if m, err := readSettingsJSON(filepath.Join(projDir, "settings.json")); err == nil {
				if raw, ok := m["hooks"]; ok && len(bytes.TrimSpace(raw)) > 0 && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
					parsed, err := hooks.ParseConfig(raw)
					if err != nil {
						diags = append(diags, hooks.Diagnostic{
							Stage: "trust",
							Name:  "project-settings",
							Err:   errors.New("project-level external command hooks rejected because project is not trusted"),
						})
					} else if !parsed.IsEmpty() {
						emit := func(facet string, list []hooks.CommandHookConfig) {
							for _, item := range list {
								if item.Disabled || strings.TrimSpace(item.Command) == "" {
									continue
								}
								name := strings.TrimSpace(item.Name)
								if name == "" {
									name = item.Command
								}
								diags = append(diags, hooks.Diagnostic{
									Stage: "trust",
									Facet: facet,
									Name:  name,
									Err:   errors.New("project-level external command hook rejected because project is not trusted"),
								})
							}
						}
						emit("sessionStart", parsed.SessionStart)
						emit("beforePrompt", parsed.BeforePrompt)
						emit("preToolUse", parsed.PreToolUse)
						emit("postToolUse", parsed.PostToolUse)
						emit("turnEnd", parsed.TurnEnd)
						emit("subagentStop", parsed.SubagentStop)
					}
				}
			}
		}
	}

	// 3. Explicit CLI --hooks-config <path>: always allowed and merged on top.
	if cfgPath := strings.TrimSpace(flagHooksConfig); cfgPath != "" {
		parsed, err := hooks.LoadConfigFile(cfgPath)
		if err != nil {
			return hooks.Config{}, diags, fmt.Errorf("load --hooks-config %q: %w", cfgPath, err)
		}
		cfg = cfg.Merge(parsed)
	}

	return cfg, diags, nil
}
