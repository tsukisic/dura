// Package hooks provides external command JSON hook configuration and adapters
// implementing durablesession.HookMiddleware.
package hooks

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/durablesession"
)

// CommandHookConfig configures one external command invoked for a lifecycle facet.
type CommandHookConfig struct {
	Name       string            `json:"name,omitempty"`
	Command    string            `json:"command"`
	Args       []string          `json:"args,omitempty"`
	TimeoutMS  int               `json:"timeoutMs,omitempty"`
	FailPolicy string            `json:"failPolicy,omitempty"` // "open" (default) | "closed"
	Env        map[string]string `json:"env,omitempty"`
	CWD        string            `json:"cwd,omitempty"`
	Tools      []string          `json:"tools,omitempty"`
	Disabled   bool              `json:"disabled,omitempty"`
}

// EffectiveFailPolicy normalizes and returns the hook's failure handling policy.
func (c CommandHookConfig) EffectiveFailPolicy() durablesession.FailPolicy {
	switch strings.ToLower(strings.TrimSpace(c.FailPolicy)) {
	case "closed":
		return durablesession.FailClosed
	default:
		return durablesession.FailOpen
	}
}

func (c CommandHookConfig) clone() CommandHookConfig {
	out := c
	out.Args = slices.Clone(c.Args)
	out.Tools = slices.Clone(c.Tools)
	if c.Env != nil {
		out.Env = maps.Clone(c.Env)
	}
	return out
}

func (c CommandHookConfig) validate(facet string) error {
	if c.Disabled {
		return nil
	}
	if strings.TrimSpace(c.Command) == "" {
		return fmt.Errorf("hooks.%s: command is required", facet)
	}
	if c.TimeoutMS < 0 {
		return fmt.Errorf("hooks.%s (%s): timeoutMs must be non-negative", facet, c.Command)
	}
	switch strings.ToLower(strings.TrimSpace(c.FailPolicy)) {
	case "", "open", "closed":
	default:
		return fmt.Errorf("hooks.%s (%s): invalid failPolicy %q (expected open or closed)", facet, c.Command, c.FailPolicy)
	}
	return nil
}

// Config configures external command hooks across all 5 durable session facets.
type Config struct {
	SessionStart []CommandHookConfig `json:"sessionStart,omitempty"`
	BeforePrompt []CommandHookConfig `json:"beforePrompt,omitempty"`
	PreToolUse   []CommandHookConfig `json:"preToolUse,omitempty"`
	PostToolUse  []CommandHookConfig `json:"postToolUse,omitempty"`
	TurnEnd      []CommandHookConfig `json:"turnEnd,omitempty"`
	SubagentStop []CommandHookConfig `json:"subagentStop,omitempty"`
}

// Diagnostic describes a non-fatal configuration or trust-gate finding.
type Diagnostic struct {
	Stage string
	Facet string
	Name  string
	Err   error
}

func (d Diagnostic) Error() string {
	var parts []string
	if d.Stage != "" {
		parts = append(parts, "hooks "+d.Stage)
	} else {
		parts = append(parts, "hooks")
	}
	if d.Facet != "" {
		parts = append(parts, d.Facet)
	}
	if d.Name != "" {
		parts = append(parts, d.Name)
	}
	if d.Err != nil {
		return strings.Join(parts, " ") + ": " + d.Err.Error()
	}
	return strings.Join(parts, " ")
}

// ControlConfig builds an out-of-the-box Config wiring Dura's SessionStart,
// BeforePrompt (UserPromptSubmit), and PostToolUse facets to `Control hook dura`.
func ControlConfig(controlBin string, extraEnv map[string]string) Config {
	bin := strings.TrimSpace(controlBin)
	if bin == "" {
		bin = "Control"
	}
	envCopy := func() map[string]string {
		if extraEnv == nil {
			return nil
		}
		return maps.Clone(extraEnv)
	}
	return Config{
		SessionStart: []CommandHookConfig{{
			Name:       "control-session-start",
			Command:    bin,
			Args:       []string{"hook", "dura", "session-start", "--route-topics"},
			TimeoutMS:  4000,
			FailPolicy: string(durablesession.FailOpen),
			Env:        envCopy(),
		}},
		BeforePrompt: []CommandHookConfig{{
			Name:       "control-user-prompt",
			Command:    bin,
			Args:       []string{"hook", "dura", "user-prompt"},
			TimeoutMS:  4000,
			FailPolicy: string(durablesession.FailOpen),
			Env:        envCopy(),
		}},
		PostToolUse: []CommandHookConfig{{
			Name:       "control-post-tool",
			Command:    bin,
			Args:       []string{"hook", "dura", "post-tool"},
			TimeoutMS:  4000,
			FailPolicy: string(durablesession.FailOpen),
			Env:        envCopy(),
		}},
	}
}

// EnabledCount returns the total number of enabled external command hooks configured.
func (c Config) EnabledCount() int {
	count := 0
	for _, list := range [][]CommandHookConfig{
		c.SessionStart, c.BeforePrompt, c.PreToolUse, c.PostToolUse, c.TurnEnd, c.SubagentStop,
	} {
		for _, item := range list {
			if !item.Disabled && strings.TrimSpace(item.Command) != "" {
				count++
			}
		}
	}
	return count
}

// IsEmpty reports whether no enabled external command hooks are configured.
func (c Config) IsEmpty() bool {
	return c.EnabledCount() == 0
}

// Validate verifies all enabled hooks in the configuration.
func (c Config) Validate() error {
	var errs []error
	check := func(facet string, list []CommandHookConfig) {
		for _, h := range list {
			if err := h.validate(facet); err != nil {
				errs = append(errs, err)
			}
		}
	}
	check("sessionStart", c.SessionStart)
	check("beforePrompt", c.BeforePrompt)
	check("preToolUse", c.PreToolUse)
	check("postToolUse", c.PostToolUse)
	check("turnEnd", c.TurnEnd)
	check("subagentStop", c.SubagentStop)
	return errors.Join(errs...)
}

// Merge appends hooks from other onto a cloned copy of c.
func (c Config) Merge(other Config) Config {
	out := c.Clone()
	appendEnabled := func(dst []CommandHookConfig, src []CommandHookConfig) []CommandHookConfig {
		for _, item := range src {
			if item.Disabled {
				continue
			}
			dst = append(dst, item.clone())
		}
		return dst
	}
	out.SessionStart = appendEnabled(out.SessionStart, other.SessionStart)
	out.BeforePrompt = appendEnabled(out.BeforePrompt, other.BeforePrompt)
	out.PreToolUse = appendEnabled(out.PreToolUse, other.PreToolUse)
	out.PostToolUse = appendEnabled(out.PostToolUse, other.PostToolUse)
	out.TurnEnd = appendEnabled(out.TurnEnd, other.TurnEnd)
	out.SubagentStop = appendEnabled(out.SubagentStop, other.SubagentStop)
	return out
}

// Clone returns a deep copy of Config.
func (c Config) Clone() Config {
	cloneList := func(in []CommandHookConfig) []CommandHookConfig {
		if len(in) == 0 {
			return nil
		}
		out := make([]CommandHookConfig, len(in))
		for i, item := range in {
			out[i] = item.clone()
		}
		return out
	}
	return Config{
		SessionStart: cloneList(c.SessionStart),
		BeforePrompt: cloneList(c.BeforePrompt),
		PreToolUse:   cloneList(c.PreToolUse),
		PostToolUse:  cloneList(c.PostToolUse),
		TurnEnd:      cloneList(c.TurnEnd),
		SubagentStop: cloneList(c.SubagentStop),
	}
}

// ResolveBaseDir resolves relative hook CWD entries against baseDir.
func (c Config) ResolveBaseDir(baseDir string) Config {
	out := c.Clone()
	if strings.TrimSpace(baseDir) == "" {
		return out
	}
	resolve := func(list []CommandHookConfig) {
		for i := range list {
			cwd := strings.TrimSpace(list[i].CWD)
			if cwd != "" && !filepath.IsAbs(cwd) {
				list[i].CWD = filepath.Join(baseDir, cwd)
			}
		}
	}
	resolve(out.SessionStart)
	resolve(out.BeforePrompt)
	resolve(out.PreToolUse)
	resolve(out.PostToolUse)
	resolve(out.TurnEnd)
	resolve(out.SubagentStop)
	return out
}

// LoadConfigFile reads and parses a JSON hooks configuration file (used by --hooks-config).
func LoadConfigFile(path string) (Config, error) {
	absPath, err := filepath.Abs(strings.TrimSpace(path))
	if err != nil {
		return Config{}, fmt.Errorf("resolve hooks config %q: %w", path, err)
	}
	data, err := os.ReadFile(absPath)
	if err != nil {
		return Config{}, fmt.Errorf("read hooks config %q: %w", path, err)
	}
	cfg, err := ParseConfig(data)
	if err != nil {
		return Config{}, fmt.Errorf("parse hooks config %q: %w", path, err)
	}
	return cfg.ResolveBaseDir(filepath.Dir(absPath)), nil
}

// ParseConfig parses a JSON hooks configuration object. It accepts either a
// top-level {"hooks": {...}} envelope or a direct facet map {"sessionStart": [...]}.
func ParseConfig(data []byte) (Config, error) {
	trimmed := bytes.TrimSpace(bytes.TrimPrefix(data, []byte("\ufeff")))
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return Config{}, nil
	}
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &rawMap); err != nil {
		return Config{}, fmt.Errorf("decode hooks JSON: %w", err)
	}
	if inner, ok := rawMap["hooks"]; ok && len(rawMap) == 1 {
		return ParseConfig(inner)
	}
	var cfg Config
	for key, raw := range rawMap {
		if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			continue
		}
		var list []CommandHookConfig
		if err := json.Unmarshal(raw, &list); err != nil {
			var single CommandHookConfig
			if singleErr := json.Unmarshal(raw, &single); singleErr != nil {
				return Config{}, fmt.Errorf("decode hooks.%s: %w", key, err)
			}
			list = []CommandHookConfig{single}
		}
		switch normalizeFacetKey(key) {
		case "sessionstart":
			cfg.SessionStart = append(cfg.SessionStart, list...)
		case "beforeprompt", "userpromptsubmit", "userprompt":
			cfg.BeforePrompt = append(cfg.BeforePrompt, list...)
		case "pretooluse", "pretool":
			cfg.PreToolUse = append(cfg.PreToolUse, list...)
		case "posttooluse", "posttool":
			cfg.PostToolUse = append(cfg.PostToolUse, list...)
		case "turnend":
			cfg.TurnEnd = append(cfg.TurnEnd, list...)
		case "subagentstop":
			cfg.SubagentStop = append(cfg.SubagentStop, list...)
		default:
			return Config{}, fmt.Errorf("unknown hook facet %q", key)
		}
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func normalizeFacetKey(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.ReplaceAll(s, "_", "")
	s = strings.ReplaceAll(s, "-", "")
	return s
}
