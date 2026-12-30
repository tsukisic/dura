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
	"net/url"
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
const PolicySnapshotVersion = 2

// OpenSandboxToolName is the built-in name of the optional remote OpenSandbox
// execution tool (disabled by default).
const OpenSandboxToolName = "sandbox_exec"

// SandboxMode is the standard top-level execution mode aligned with Codex/agy.
type SandboxMode string

const (
	SandboxReadOnly         SandboxMode = "read-only"
	SandboxWorkspaceWrite   SandboxMode = "workspace-write"
	SandboxDangerFullAccess SandboxMode = "danger-full-access"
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
	case "container", "docker":
		return "", fmt.Errorf("sandbox mode %q has been retired; use read-only, workspace-write, or danger-full-access", raw)
	default:
		return "", fmt.Errorf("unknown sandbox mode %q (use read-only, workspace-write, or danger-full-access)", raw)
	}
}

// DecodeStoredMode accepts canonical modes and the retained daemon.db aliases.
func DecodeStoredMode(raw string) (SandboxMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "host":
		return SandboxDangerFullAccess, nil
	case "readonly", "ro":
		return SandboxReadOnly, nil
	case "sandbox":
		return SandboxWorkspaceWrite, nil
	default:
		return ParseSandboxMode(raw)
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

// OpenSandboxPolicy records snapshot-safe enablement and config fingerprint for
// the optional sandbox_exec tool. Connection targets and secret env var names
// are never stored in or accepted from EffectivePolicy snapshots.
type OpenSandboxPolicy struct {
	Enabled    bool   `json:"enabled"`
	ConfigHash string `json:"configHash,omitempty"`
}

// OpenSandboxConnection holds user-level OpenSandbox connection settings loaded
// strictly from ~/.dura/settings.json.
type OpenSandboxConnection struct {
	Domain              string            `json:"domain,omitempty"`
	Protocol            string            `json:"protocol,omitempty"`
	APIKeyEnv           string            `json:"apiKeyEnv,omitempty"`
	Image               string            `json:"image,omitempty"`
	TimeoutSeconds      int               `json:"timeoutSeconds,omitempty"`
	EndpointHostRewrite map[string]string `json:"endpointHostRewrite,omitempty"`
}

// DefaultOpenSandboxTimeoutSeconds is the default upper bound for sandbox_exec
// command execution when timeoutSeconds is omitted from user settings.
const (
	DefaultOpenSandboxTimeoutSeconds = 180
	MaxOpenSandboxTimeoutSeconds     = 3600
)

// Clone returns a deep copy of c.
func (c *OpenSandboxConnection) Clone() *OpenSandboxConnection {
	if c == nil {
		return nil
	}
	cp := *c
	if len(c.EndpointHostRewrite) > 0 {
		cp.EndpointHostRewrite = make(map[string]string, len(c.EndpointHostRewrite))
		for k, v := range c.EndpointHostRewrite {
			cp.EndpointHostRewrite[k] = v
		}
	}
	return &cp
}

// NormalizeAndValidate validates and canonicalizes user-level OpenSandbox
// connection settings.
func (c OpenSandboxConnection) NormalizeAndValidate() (OpenSandboxConnection, error) {
	domainRaw := strings.TrimSpace(c.Domain)
	if domainRaw == "" {
		return OpenSandboxConnection{}, errors.New("openSandbox.domain is required")
	}
	if hasControlOrSpace(domainRaw) {
		return OpenSandboxConnection{}, fmt.Errorf("openSandbox.domain %q contains whitespace or control characters", domainRaw)
	}
	proto := strings.ToLower(strings.TrimSpace(c.Protocol))
	if proto != "" && proto != "http" && proto != "https" {
		return OpenSandboxConnection{}, fmt.Errorf("openSandbox.protocol %q must be http or https", c.Protocol)
	}
	var host string
	if strings.Contains(domainRaw, "://") {
		u, err := url.Parse(domainRaw)
		if err != nil {
			return OpenSandboxConnection{}, fmt.Errorf("openSandbox.domain %q: %w", domainRaw, err)
		}
		scheme := strings.ToLower(u.Scheme)
		if scheme != "http" && scheme != "https" {
			return OpenSandboxConnection{}, fmt.Errorf("openSandbox.domain scheme %q must be http or https", u.Scheme)
		}
		if proto != "" && proto != scheme {
			return OpenSandboxConnection{}, fmt.Errorf("openSandbox.protocol %q conflicts with domain scheme %q", proto, scheme)
		}
		if u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
			return OpenSandboxConnection{}, fmt.Errorf("openSandbox.domain %q must be a host[:port] without path, query, or userinfo", domainRaw)
		}
		proto = scheme
		host = u.Host
	} else {
		u, err := url.Parse("http://" + domainRaw)
		if err != nil {
			return OpenSandboxConnection{}, fmt.Errorf("openSandbox.domain %q: %w", domainRaw, err)
		}
		if u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" {
			return OpenSandboxConnection{}, fmt.Errorf("openSandbox.domain %q must be a host[:port] without path, query, or userinfo", domainRaw)
		}
		if proto == "" {
			proto = "http"
		}
		host = u.Host
	}

	image := strings.TrimSpace(c.Image)
	if image == "" {
		return OpenSandboxConnection{}, errors.New("openSandbox.image is required")
	}
	if hasControlOrSpace(image) {
		return OpenSandboxConnection{}, fmt.Errorf("openSandbox.image %q contains whitespace or control characters", image)
	}

	apiKeyEnv := strings.TrimSpace(c.APIKeyEnv)
	if apiKeyEnv != "" && !isValidEnvVarName(apiKeyEnv) {
		return OpenSandboxConnection{}, fmt.Errorf("openSandbox.apiKeyEnv %q is not a valid environment variable name", apiKeyEnv)
	}

	timeoutSec := c.TimeoutSeconds
	if timeoutSec <= 0 || timeoutSec > MaxOpenSandboxTimeoutSeconds {
		return OpenSandboxConnection{}, fmt.Errorf("openSandbox.timeoutSeconds must be between 1 and %d (got %d)", MaxOpenSandboxTimeoutSeconds, timeoutSec)
	}

	var rewrite map[string]string
	if len(c.EndpointHostRewrite) > 0 {
		rewrite = make(map[string]string, len(c.EndpointHostRewrite))
		for k, v := range c.EndpointHostRewrite {
			tk := strings.TrimSpace(k)
			tv := strings.TrimSpace(v)
			if tk == "" || tv == "" || hasControlOrSpace(tk) || hasControlOrSpace(tv) {
				return OpenSandboxConnection{}, fmt.Errorf("openSandbox.endpointHostRewrite contains invalid mapping %q -> %q", k, v)
			}
			rewrite[tk] = tv
		}
	}

	return OpenSandboxConnection{
		Domain:              host,
		Protocol:            proto,
		APIKeyEnv:           apiKeyEnv,
		Image:               image,
		TimeoutSeconds:      timeoutSec,
		EndpointHostRewrite: rewrite,
	}, nil
}

// ConfigHash computes a deterministic 32-hex SHA-256 fingerprint over the
// normalized OpenSandbox connection settings.
func (c OpenSandboxConnection) ConfigHash() string {
	norm, err := c.NormalizeAndValidate()
	if err != nil {
		norm = c
	}
	b, _ := json.Marshal(norm)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

func hasControlOrSpace(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] <= 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func isValidEnvVarName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		isLetter := (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || ch == '_'
		isDigit := ch >= '0' && ch <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if i > 0 && !isLetter && !isDigit {
			return false
		}
	}
	return true
}

// EffectivePolicy is the resolved, versioned execution policy snapshot shared
// across CLI, dura-acp, durad, and crash recovery.
type EffectivePolicy struct {
	Version       int                `json:"version"`
	SandboxMode   SandboxMode        `json:"sandboxMode"`
	NetworkAccess bool               `json:"networkAccess"`
	ReadableRoots []string           `json:"readableRoots,omitempty"`
	AgentsEnabled bool               `json:"agentsEnabled"`
	ToolFilter    ToolFilter         `json:"toolFilter,omitempty"`
	TraceFile     string             `json:"traceFile,omitempty"`
	MCPURL        string             `json:"mcpUrl,omitempty"`
	MCPTokenEnv   string             `json:"mcpTokenEnv,omitempty"`
	OpenSandbox   *OpenSandboxPolicy `json:"openSandbox,omitempty"`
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
	return next, nil
}

// PolicyPatch captures partial execution policy updates parsed
// from `/mode` arguments. Nil fields preserve the existing value.
type PolicyPatch struct {
	SandboxMode   *SandboxMode
	NetworkAccess *bool
	AgentsEnabled *bool
	ApprovalMode  *ApprovalMode
}

// IsEmpty reports whether patch specifies no changes.
func (p PolicyPatch) IsEmpty() bool {
	return p.SandboxMode == nil && p.NetworkAccess == nil && p.AgentsEnabled == nil && p.ApprovalMode == nil
}

// HasExecutionChanges reports whether patch modifies sandbox, network, or
// subagent execution dimensions (requiring a runtime/catalog rebuild).
func (p PolicyPatch) HasExecutionChanges() bool {
	return p.SandboxMode != nil || p.NetworkAccess != nil || p.AgentsEnabled != nil
}

func isRetiredLegacyModeToken(tok string) bool {
	switch tok {
	case "host", "readonly", "ro", "sandbox", "container", "docker":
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

// ParseModePatch parses space-separated partial `/mode` arguments:
//   - SandboxMode: read-only | workspace-write | danger-full-access (or sandbox=<mode> / mode=<mode>)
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
			case "approval":
				am, err := ParseApprovalMode(val)
				if err != nil {
					return PolicyPatch{}, fmt.Errorf("%s: %w", key, err)
				}
				patch.ApprovalMode = &am
			default:
				return PolicyPatch{}, fmt.Errorf("unknown /mode option %q (use read-only|workspace-write|danger-full-access, net=on|off, agents=on|off, approval=auto|external|ask)", raw)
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
		return PolicyPatch{}, fmt.Errorf("unknown /mode argument %q (use read-only|workspace-write|danger-full-access, net=on|off, agents=on|off, approval=auto|external|ask)", raw)
	}
	return patch, nil
}

// WithPolicyPatch applies a partial PolicyPatch onto p and returns the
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
	if patch.NetworkAccess != nil {
		next.NetworkAccess = *patch.NetworkAccess
	}
	if patch.AgentsEnabled != nil {
		next.AgentsEnabled = *patch.AgentsEnabled
	}
	if next.SandboxMode == "" {
		next.SandboxMode = SandboxWorkspaceWrite
	}
	return next, nil
}

// FormatSummary renders the interactive execution policy dimensions in a concise line.
func (p EffectivePolicy) FormatSummary() string {
	mode := p.SandboxMode
	if mode == "" {
		mode = SandboxWorkspaceWrite
	}
	netStr := "off"
	if p.NetworkAccess {
		netStr = "on"
	}
	agentsStr := "off"
	if p.AgentsEnabled {
		agentsStr = "on"
	}
	return fmt.Sprintf("mode=%s net=%s agents=%s", mode, netStr, agentsStr)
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
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		return EffectivePolicy{}, err
	}
	if err := rejectRetiredPolicyFields(fields, "policy snapshot"); err != nil {
		return EffectivePolicy{}, err
	}
	if rawOS, ok := fields["openSandbox"]; ok && len(bytes.TrimSpace(rawOS)) > 0 && !bytes.Equal(bytes.TrimSpace(rawOS), []byte("null")) {
		var osp OpenSandboxPolicy
		dec := json.NewDecoder(bytes.NewReader(rawOS))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&osp); err != nil {
			return EffectivePolicy{}, fmt.Errorf("policy snapshot openSandbox: %w", err)
		}
		if osp.Enabled && strings.TrimSpace(osp.ConfigHash) == "" {
			return EffectivePolicy{}, errors.New("policy snapshot openSandbox: configHash is required when enabled")
		}
	}
	var p EffectivePolicy
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		return EffectivePolicy{}, err
	}
	if p.Version != PolicySnapshotVersion {
		return EffectivePolicy{}, fmt.Errorf("unsupported policy snapshot version %d (expected %d)", p.Version, PolicySnapshotVersion)
	}
	mode, err := ParseSandboxMode(string(p.SandboxMode))
	if err != nil {
		return EffectivePolicy{}, err
	}
	p.SandboxMode = mode
	if p.OpenSandbox != nil && !p.OpenSandbox.Enabled {
		p.OpenSandbox = nil
	}
	return p, nil
}

func rejectRetiredPolicyFields(fields map[string]json.RawMessage, source string) error {
	for key := range fields {
		switch strings.ToLower(key) {
		case "execmode", "legacyexecmode", "sandboxbackend", "sandboximage", "docker_image_ref":
			return fmt.Errorf("%s field %q has been retired; use sandboxMode (read-only, workspace-write, danger-full-access)", source, key)
		}
	}
	return nil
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
	FlagApprovalMode      string
	DefaultApprovalMode   ApprovalMode
	NonInteractive        bool
	FlagNetworkAccess     *bool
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
	Policy                EffectivePolicy
	ApprovalMode          ApprovalMode
	UserSettings          map[string]json.RawMessage
	ProjectSettings       map[string]json.RawMessage
	ProjectTrusted        bool
	MCPServers            map[string]mcpclient.Config
	MCPDiagnostics        []mcpclient.Diagnostic
	HooksConfig           hooks.Config
	HookDiagnostics       []hooks.Diagnostic
	OpenSandboxConnection *OpenSandboxConnection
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

	if err := rejectRetiredPolicyFields(userSettings, "user settings"); err != nil {
		return ResolvedConfig{}, err
	}
	if err := rejectRetiredPolicyFields(projectSettings, "project settings"); err != nil {
		return ResolvedConfig{}, err
	}

	// 4. Resolve sandboxMode (user defines ceiling).
	sandboxMode := SandboxWorkspaceWrite
	if raw := rawStringSetting(userSettings, "sandboxMode"); raw != "" {
		mode, err := ParseSandboxMode(raw)
		if err != nil {
			return ResolvedConfig{}, fmt.Errorf("user settings sandboxMode: %w", err)
		}
		// Queue work defaults to workspace-write unless explicitly overridden.
		if !isQueue {
			sandboxMode = mode
		}
	}
	hasExplicitModeFlag := strings.TrimSpace(in.FlagSandboxMode) != ""
	if hasExplicitModeFlag {
		mode, err := ParseSandboxMode(in.FlagSandboxMode)
		if err != nil {
			return ResolvedConfig{}, err
		}
		sandboxMode = mode
	}

	// Project settings may narrow the user's default mode.
	if raw := rawStringSetting(projectSettings, "sandboxMode"); raw != "" {
		mode, err := ParseSandboxMode(raw)
		if err != nil {
			return ResolvedConfig{}, fmt.Errorf("project settings sandboxMode: %w", err)
		}
		if !hasExplicitModeFlag && SandboxModeRank(mode) < SandboxModeRank(sandboxMode) {
			sandboxMode = mode
		}
	}

	// 4b. Resolve approvalMode (queue & non-interactive default to auto unless
	// explicitly flagged; interactive CLI TUI and ACP CreateSession pass
	// DefaultApprovalMode=external, overridable by user settings.json).
	approvalMode := ApprovalAuto
	if strings.TrimSpace(string(in.DefaultApprovalMode)) != "" {
		parsed, err := ParseApprovalMode(string(in.DefaultApprovalMode))
		if err != nil {
			return ResolvedConfig{}, fmt.Errorf("default approvalMode: %w", err)
		}
		if !isQueue && !in.NonInteractive {
			approvalMode = parsed
		}
	}
	if raw := rawStringSetting(userSettings, "approvalMode"); raw != "" {
		mode, err := ParseApprovalMode(raw)
		if err != nil {
			return ResolvedConfig{}, fmt.Errorf("user settings approvalMode: %w", err)
		}
		if !isQueue && !in.NonInteractive {
			approvalMode = mode
		}
	}
	hasExplicitApprovalFlag := strings.TrimSpace(in.FlagApprovalMode) != ""
	if hasExplicitApprovalFlag {
		mode, err := ParseApprovalMode(in.FlagApprovalMode)
		if err != nil {
			return ResolvedConfig{}, err
		}
		approvalMode = mode
	}
	if raw := rawStringSetting(projectSettings, "approvalMode"); raw != "" {
		mode, err := ParseApprovalMode(raw)
		if err != nil {
			return ResolvedConfig{}, fmt.Errorf("project settings approvalMode: %w", err)
		}
		if !hasExplicitApprovalFlag && !isQueue && !in.NonInteractive && ApprovalStrictnessRank(mode) > ApprovalStrictnessRank(approvalMode) {
			approvalMode = mode
		}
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

	// 11. Resolve optional OpenSandbox connection strictly from user settings.
	// Project settings may only narrow enabled -> false; queue, non-interactive,
	// and ApprovalAuto runs never enable sandbox_exec.
	openSandboxConn, err := resolveOpenSandboxConnection(userSettings, projectSettings, isQueue)
	if err != nil {
		return ResolvedConfig{}, err
	}
	var openSandboxPol *OpenSandboxPolicy
	if openSandboxConn != nil && !isQueue && !in.NonInteractive && (approvalMode == ApprovalExternal || approvalMode == ApprovalAsk) {
		openSandboxPol = &OpenSandboxPolicy{
			Enabled:    true,
			ConfigHash: openSandboxConn.ConfigHash(),
		}
	}

	eff := EffectivePolicy{
		Version:       PolicySnapshotVersion,
		SandboxMode:   sandboxMode,
		NetworkAccess: networkAccess,
		ReadableRoots: readableRoots,
		AgentsEnabled: agentsEnabled,
		ToolFilter:    tf,
		TraceFile:     traceFile,
		MCPURL:        mcpURL,
		MCPTokenEnv:   mcpTokenEnv,
		OpenSandbox:   openSandboxPol,
	}

	return ResolvedConfig{
		Policy:                eff,
		ApprovalMode:          approvalMode,
		UserSettings:          userSettings,
		ProjectSettings:       projectSettings,
		ProjectTrusted:        projectTrusted,
		MCPServers:            mcpServers,
		MCPDiagnostics:        mcpDiags,
		HooksConfig:           hooksCfg,
		HookDiagnostics:       hookDiags,
		OpenSandboxConnection: openSandboxConn,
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
	allKnown := []string{"read", "edit", "bash", OpenSandboxToolName}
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

func resolveOpenSandboxConnection(userSettings, projectSettings map[string]json.RawMessage, isQueue bool) (*OpenSandboxConnection, error) {
	if isQueue || len(userSettings) == 0 {
		return nil, nil
	}
	raw, ok := userSettings["openSandbox"]
	if !ok || len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, nil
	}
	var cfg struct {
		Enabled             bool              `json:"enabled"`
		Domain              string            `json:"domain"`
		Protocol            string            `json:"protocol"`
		APIKeyEnv           string            `json:"apiKeyEnv"`
		Image               string            `json:"image"`
		TimeoutSeconds      *int              `json:"timeoutSeconds"`
		EndpointHostRewrite map[string]string `json:"endpointHostRewrite"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("user settings openSandbox: %w", err)
	}
	if !cfg.Enabled {
		return nil, nil
	}
	timeoutSec := DefaultOpenSandboxTimeoutSeconds
	if cfg.TimeoutSeconds != nil {
		timeoutSec = *cfg.TimeoutSeconds
	}
	norm, err := (OpenSandboxConnection{
		Domain:              cfg.Domain,
		Protocol:            cfg.Protocol,
		APIKeyEnv:           cfg.APIKeyEnv,
		Image:               cfg.Image,
		TimeoutSeconds:      timeoutSec,
		EndpointHostRewrite: cfg.EndpointHostRewrite,
	}).NormalizeAndValidate()
	if err != nil {
		return nil, fmt.Errorf("user settings %w", err)
	}
	// Project settings may only narrow enabled -> false; connection settings in
	// project config are never honored.
	if len(projectSettings) > 0 {
		if projRaw, ok := projectSettings["openSandbox"]; ok && len(bytes.TrimSpace(projRaw)) > 0 && !bytes.Equal(bytes.TrimSpace(projRaw), []byte("null")) {
			var proj struct {
				Enabled *bool `json:"enabled"`
			}
			if err := json.Unmarshal(projRaw, &proj); err != nil {
				return nil, fmt.Errorf("project settings openSandbox: %w", err)
			}
			if proj.Enabled != nil && !*proj.Enabled {
				return nil, nil
			}
		}
	}
	return &norm, nil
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
