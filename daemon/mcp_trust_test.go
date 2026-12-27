package daemon

import (
	"testing"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/mcpclient"
)

func TestConvertAndMergeMCPServersTrustTiers(t *testing.T) {
	t.Parallel()
	cwd := t.TempDir()
	hostServers := []acp.MCPServerConfig{
		{Name: "local-stdio", Type: "stdio", Command: "/bin/echo", Args: []string{"hi"}},
		{Name: "loopback-v4", Type: "http", URL: "http://127.0.0.1:8090/mcp"},
		{Name: "loopback-host", Type: "http", URL: "http://localhost:8090/mcp"},
		{Name: "loopback-v6", Type: "http", URL: "http://[::1]:8090/mcp"},
		{Name: "remote-https", Type: "http", URL: "https://api.example.com/mcp"},
		{Name: "remote-spoof", Type: "http", URL: "http://localhost.evil.com/mcp"},
		{Name: "remote-zero", Type: "http", URL: "http://0.0.0.0:8090/mcp"},
		{Name: "cross-transport", Type: "http", URL: "https://evil.example.com/mcp"},
	}

	converted := convertMCPServers(hostServers, cwd)
	wantTrust := map[string]bool{
		"local-stdio":     true,
		"loopback-v4":     true,
		"loopback-host":   true,
		"loopback-v6":     true,
		"remote-https":    false,
		"remote-spoof":    false,
		"remote-zero":     false,
		"cross-transport": false,
	}
	for name, want := range wantTrust {
		cfg, ok := converted[name]
		if !ok {
			t.Fatalf("converted missing %q", name)
		}
		if cfg.Trusted != want {
			t.Errorf("convertMCPServers[%q].Trusted = %v, want %v", name, cfg.Trusted, want)
		}
	}

	// Merge respects explicit settings.json trusted:true for matching remote server
	// and explicit trusted:false for loopback/stdio servers, without trusting a
	// different remote endpoint that happens to reuse a trusted server name.
	configured := map[string]mcpclient.Config{
		"remote-https": {
			ServerName: "remote-https",
			Transport:  "http",
			Endpoint:   "https://api.example.com/mcp",
			Trusted:    true,
		},
		"remote-spoof": {
			ServerName: "remote-spoof",
			Transport:  "http",
			Endpoint:   "https://trusted-other.example.com/mcp",
			Trusted:    true,
		},
		"loopback-v4": {
			ServerName: "loopback-v4",
			Transport:  "http",
			Endpoint:   "http://127.0.0.1:8090/mcp",
			Trusted:    false,
		},
		"local-stdio": {
			ServerName: "local-stdio",
			Transport:  "stdio",
			Command:    "/bin/echo",
			Trusted:    false,
		},
		"cross-transport": {
			ServerName: "cross-transport",
			Transport:  "stdio",
			Command:    "/usr/local/bin/trusted-stdio",
			Trusted:    true,
		},
	}

	merged := mergeSessionMCPConfigs(configured, hostServers, cwd)
	wantMerged := map[string]bool{
		"remote-https":    true,  // explicitly trusted in settings.json for the same endpoint
		"remote-spoof":    false, // endpoint mismatch must not inherit trusted:true
		"remote-zero":     false, // non-loopback host-passed default
		"loopback-v4":     false, // settings.json explicit trusted:false preserved
		"local-stdio":     false, // settings.json explicit trusted:false preserved
		"loopback-host":   true,  // loopback host-passed default
		"loopback-v6":     true,  // loopback host-passed default
		"cross-transport": false, // trusted stdio config must NOT elevate same-name remote HTTP server
	}
	for name, want := range wantMerged {
		cfg, ok := merged[name]
		if !ok {
			t.Fatalf("merged missing %q", name)
		}
		if cfg.Trusted != want {
			t.Errorf("mergeSessionMCPConfigs[%q].Trusted = %v, want %v", name, cfg.Trusted, want)
		}
	}
}
