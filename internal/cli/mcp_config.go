package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tsukisic/gopi/mcpclient"
	"github.com/tsukisic/gopi/resources"
)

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

type mcpConfigFile struct {
	MCPServers map[string]mcpServerEntry `json:"mcpServers"`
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

// loadMCPServerConfigs collects MCP server definitions across user settings,
// project settings (subject to project trust), and explicit --mcp-config files.
// Project-level stdio servers are strictly rejected unless res.Trusted is true.
func loadMCPServerConfigs(res *resources.Resources, opts options) (map[string]mcpclient.Config, []mcpclient.Diagnostic, error) {
	configs := make(map[string]mcpclient.Config)
	var diags []mcpclient.Diagnostic

	cwd := ""
	if res != nil {
		cwd = res.CWD
	}

	// 1. User-global settings (~/.gopi/settings.json): always allowed (HTTP + Stdio).
	if raw, ok := userMCPServersRaw(res); ok {
		entries, err := decodeMCPServersMap(raw)
		if err != nil {
			diags = append(diags, mcpclient.Diagnostic{Server: "user-settings", Stage: "config", Err: err})
		} else {
			applyMCPEntries(configs, entries, cwd)
		}
	}

	// 2. Project-level settings (<cwd>/.gopi/settings.json): trust-gated.
	if res != nil {
		if res.Trusted {
			if raw, ok := res.ProjectSettingValue("mcpServers"); ok {
				entries, err := decodeMCPServersMap(raw)
				if err != nil {
					diags = append(diags, mcpclient.Diagnostic{Server: "project-settings", Stage: "config", Err: err})
				} else {
					applyMCPEntries(configs, entries, cwd)
				}
			}
		} else {
			// Project is untrusted: never execute project-level stdio commands, and
			// surface a clear trust diagnostic if the project defines any stdio servers.
			diags = append(diags, inspectUntrustedProjectMCP(res)...)
		}
	}

	// 3. Explicit CLI --mcp-config <path>: always allowed and overrides settings.json.
	if cfgPath := strings.TrimSpace(opts.mcpConfig); cfgPath != "" {
		absPath, err := filepath.Abs(cfgPath)
		if err != nil {
			return nil, diags, fmt.Errorf("resolve --mcp-config %q: %w", cfgPath, err)
		}
		data, err := os.ReadFile(absPath)
		if err != nil {
			return nil, diags, fmt.Errorf("read --mcp-config %q: %w", cfgPath, err)
		}
		var file mcpConfigFile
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

func userMCPServersRaw(res *resources.Resources) (json.RawMessage, bool) {
	if res == nil {
		return nil, false
	}
	if raw, ok := res.UserSetting("mcpServers"); ok {
		return raw, true
	}
	// Fallback for manually constructed test Resources (Home == "") without project scoping.
	if res.Home == "" && !res.ProjectSetting("mcpServers") && res.Settings != nil {
		raw, ok := res.Settings["mcpServers"]
		return raw, ok
	}
	return nil, false
}

func inspectUntrustedProjectMCP(res *resources.Resources) []mcpclient.Diagnostic {
	if res == nil {
		return nil
	}
	var raw json.RawMessage
	if v, ok := res.ProjectSettingValue("mcpServers"); ok {
		raw = v
	} else if res.CWD != "" {
		projectDir := filepath.Join(res.CWD, resources.ProjectDir)
		if res.Home == "" || projectDir != res.Home {
			path := filepath.Join(projectDir, "settings.json")
			data, err := os.ReadFile(path)
			if err == nil {
				var settings map[string]json.RawMessage
				if json.Unmarshal(bytes.TrimPrefix(data, []byte("\ufeff")), &settings) == nil {
					raw = settings["mcpServers"]
				}
			}
		}
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	entries, err := decodeMCPServersMap(raw)
	if err != nil {
		return nil
	}
	names := make([]string, 0, len(entries))
	for name := range entries {
		names = append(names, name)
	}
	slices.Sort(names)

	var diags []mcpclient.Diagnostic
	for _, name := range names {
		entry := entries[name]
		if entry.Disabled {
			continue
		}
		if entry.isStdio() {
			diags = append(diags, mcpclient.Diagnostic{
				Server: name,
				Stage:  "trust",
				Err:    errors.New("project-level stdio MCP server rejected because project is not trusted"),
			})
		}
	}
	return diags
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
