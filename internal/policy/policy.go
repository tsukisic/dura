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

// DecodeStoredMode decodes a canonical SandboxMode or a retired legacy
// daemon.db exec_mode label ("host", "readonly", "ro", "sandbox", "container")
// into orthogonal (SandboxMode, SandboxBackend) for backward-compatible
// recovery of persisted daemon.db rows. For canonical SandboxMode values,
// backend is empty so the caller/settings backend is preserved.
func DecodeStoredMode(raw string) (SandboxMode, SandboxBackend, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if m, err := ParseSandboxMode(trimmed); err == nil {
		return m, "", nil
	}
	switch trimmed {
	case "host":
		return SandboxDangerFullAccess, BackendOS, nil
	case "readonly", "ro":
		return SandboxReadOnly, BackendOS, nil
	case "sandbox":
		return SandboxWorkspaceWrite, BackendOS, nil
	case "container":
		return SandboxWorkspaceWrite, BackendDocker, nil
	default:
		return "", "", fmt.Errorf("unknown stored mode %q (use read-only, workspace-write, or danger-full-access)", raw)
	}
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

// StoredModeString returns the canonical SandboxMode persisted in active_exec_mode.
func (p EffectivePolicy) StoredModeString() string {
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

// WithModeSwitch produces a new EffectivePolicy for an interactive/ACP mode switch.
func (p EffectivePolicy) WithModeSwitch(targetMode string) (EffectivePolicy, error) {
	sm, err := ParseSandboxMode(targetMode)
	if err != nil {
		return EffectivePolicy{}, err
	}
	next := p
	next.Version = PolicySnapshotVersion
	next.SandboxMode = sm
	if next.SandboxBackend == "" {
		next.SandboxBackend = BackendOS
	}
	return next, nil
}

// PolicyPatch captures partial 4-dimensional execution policy updates parsed
// from `/mode` arguments. Nil fields preserve the existing value.
type PolicyPatch struct {
	SandboxMode    *SandboxMode
	SandboxBackend *SandboxBackend
	NetworkAccess  *bool
	AgentsEnabled  *bool
}

// IsEmpty reports whether patch specifies no changes.
func (p PolicyPatch) IsEmpty() bool {
	return p.SandboxMode == nil && p.SandboxBackend == nil && p.NetworkAccess == nil && p.AgentsEnabled == nil
}

func isRetiredLegacyModeToken(tok string) bool {
	switch tok {
	case "host", "readonly", "ro", "sandbox", "container":
		return true
	default:
		return false
	}
}

func parseOnOffBool(raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "on", "true":
		return true, nil
	case "off", "false":
		return false, nil
	default:
		return false, fmt.Errorf("invalid boolean value %q (use on, off, true, or false)", raw)
	}
}

func parseStrictSandboxBackend(raw string) (SandboxBackend, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(BackendOS):
		return BackendOS, nil
	case string(BackendDocker):
		return BackendDocker, nil
	default:
		return "", fmt.Errorf("unknown sandbox backend %q (use os or docker)", raw)
	}
}

// ParseModePatch parses space-separated 4-dimensional `/mode` arguments:
//   - SandboxMode: read-only | workspace-write | danger-full-access (or sandbox=<mode> / mode=<mode>)
//   - SandboxBackend: backend=os | backend=docker (or os | docker)
//   - NetworkAccess: net=on|off|true|false | network=on|off|true|false
//   - AgentsEnabled: agents=on|off|true|false
//
// Retired legacy names (host, readonly, ro, sandbox, container) and unknown tokens
// are rejected with a clear error.
func ParseModePatch(args string) (PolicyPatch, error) {
	fields := strings.Fields(args)
	if len(fields) == 0 {
		return PolicyPatch{}, nil
	}
	var patch PolicyPatch
	for _, raw := range fields {
		tok := strings.ToLower(strings.TrimSpace(raw))
		if key, val, hasEq := strings.Cut(tok, "="); hasEq {
			switch key {
			case "sandbox", "mode":
				if isRetiredLegacyModeToken(val) {
					return PolicyPatch{}, fmt.Errorf("legacy mode %q has been retired; use read-only, workspace-write, or danger-full-access", val)
				}
				sm, err := ParseSandboxMode(val)
				if err != nil {
					return PolicyPatch{}, err
				}
				patch.SandboxMode = &sm
			case "backend":
				sb, err := parseStrictSandboxBackend(val)
				if err != nil {
					return PolicyPatch{}, err
				}
				patch.SandboxBackend = &sb
			case "net", "network":
				b, err := parseOnOffBool(val)
				if err != nil {
					return PolicyPatch{}, fmt.Errorf("%s: %w", key, err)
				}
				patch.NetworkAccess = &b
			case "agents":
				b, err := parseOnOffBool(val)
				if err != nil {
					return PolicyPatch{}, fmt.Errorf("%s: %w", key, err)
				}
				patch.AgentsEnabled = &b
			default:
				return PolicyPatch{}, fmt.Errorf("unknown /mode option %q (use read-only|workspace-write|danger-full-access, backend=os|docker, net=on|off, agents=on|off)", raw)
			}
			continue
		}

		if isRetiredLegacyModeToken(tok) {
			return PolicyPatch{}, fmt.Errorf("legacy mode %q has been retired; use read-only, workspace-write, or danger-full-access", raw)
		}
		if sm, err := ParseSandboxMode(tok); err == nil {
			patch.SandboxMode = &sm
			continue
		}
		if sb, err := parseStrictSandboxBackend(tok); err == nil {
			patch.SandboxBackend = &sb
			continue
		}
		return PolicyPatch{}, fmt.Errorf("unknown /mode argument %q (use read-only|workspace-write|danger-full-access, backend=os|docker, net=on|off, agents=on|off)", raw)
	}
	return patch, nil
}

// WithPolicyPatch applies a 4-dimensional PolicyPatch onto p and returns the
// updated EffectivePolicy.
func (p EffectivePolicy) WithPolicyPatch(patch PolicyPatch) (EffectivePolicy, error) {
	next := p
	next.Version = PolicySnapshotVersion
	if patch.SandboxMode != nil {
		sm, err := ParseSandboxMode(string(*patch.SandboxMode))
		if err != nil {
			return EffectivePolicy{}, err
		}
		next.SandboxMode = sm
	}
	if patch.SandboxBackend != nil {
		sb, err := parseStrictSandboxBackend(string(*patch.SandboxBackend))
		if err != nil {
			return EffectivePolicy{}, err
		}
		next.SandboxBackend = sb
	}
	if patch.NetworkAccess != nil {
		next.NetworkAccess = *patch.NetworkAccess
	}
	if patch.AgentsEnabled != nil {
		next.AgentsEnabled = *patch.AgentsEnabled
	}
	if next.SandboxMode == "" {
		next.SandboxMode = SandboxWorkspaceWrite
	}
	if next.SandboxBackend == "" {
		next.SandboxBackend = BackendOS
	}
	return next, nil
}

// FormatSummary renders all 4 execution policy dimensions in a concise line.
func (p EffectivePolicy) FormatSummary() string {
	mode := p.SandboxMode
	if mode == "" {
		mode = SandboxWorkspaceWrite
	}
	backend := p.SandboxBackend
	if backend == "" {
		backend = BackendOS
	}
	netStr := "off"
	if p.NetworkAccess {
		netStr = "on"
	}
	agentsStr := "off"
	if p.AgentsEnabled {
		agentsStr = "on"
	}
	return fmt.Sprintf("mode=%s backend=%s net=%s agents=%s", mode, backend, netStr, agentsStr)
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
	var envelope struct {
		EffectivePolicy
		DeprecatedMode string `json:"legacyExecMode,omitempty"`
	}
	if err := json.Unmarshal([]byte(raw), &envelope); err != nil {
		return EffectivePolicy{}, err
	}
	p := envelope.EffectivePolicy
	if p.SandboxMode == "" {
		if sm, sb, err := DecodeStoredMode(envelope.DeprecatedMode); err == nil {
			p.SandboxMode = sm
			if sb != "" && p.SandboxBackend == "" {
				p.SandboxBackend = sb
			}
		} else {
			p.SandboxMode = SandboxWorkspaceWrite
		}
	}
	if p.SandboxBackend == "" {
		p.SandboxBackend = BackendOS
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

	// Reject retired legacy "execMode" settings loudly so previously narrow
	// configurations (e.g. execMode="readonly") cannot silently widen on upgrade.
	if rawEM := rawStringSetting(userSettings, "execMode"); rawEM != "" {
		return ResolvedConfig{}, fmt.Errorf("user settings execMode (%q) has been retired; migrate to sandboxMode (read-only, workspace-write, danger-full-access) and sandboxBackend (os, docker)", rawEM)
	}
	if len(projectSettings) > 0 {
		if rawEM := rawStringSetting(projectSettings, "execMode"); rawEM != "" {
			return ResolvedConfig{}, fmt.Errorf("project settings execMode (%q) has been retired; migrate to sandboxMode (read-only, workspace-write, danger-full-access) and sandboxBackend (os, docker)", rawEM)
		}
	}

	// 4. Resolve sandboxMode and sandboxBackend (user defines ceiling).
	var (
		sandboxMode    SandboxMode
		sandboxBackend SandboxBackend
	)
	hasExplicitModeFlag := strings.TrimSpace(in.FlagSandboxMode) != ""
	switch {
	case hasExplicitModeFlag:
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
		} else {
			sandboxMode = SandboxWorkspaceWrite
		}
	}

	// Project settings may NARROW sandboxMode (lower privilege rank), NEVER escalate.
	if !hasExplicitModeFlag && len(projectSettings) > 0 {
		if rawSM := rawStringSetting(projectSettings, "sandboxMode"); rawSM != "" {
			if projSM, err := ParseSandboxMode(rawSM); err == nil && SandboxModeRank(projSM) < SandboxModeRank(sandboxMode) {
				sandboxMode = projSM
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

	// 6. Resolve agents.enabled (default true; project settings may narrow to false).
	agentsEnabled := true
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
