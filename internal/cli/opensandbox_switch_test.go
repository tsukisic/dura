package cli

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/dura/internal/policy"
	"github.com/tsukisic/dura/resources"
)

func TestInitRuntimeFromSettings_ProjectSwitchRefreshesOpenSandbox(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	projEnabled := t.TempDir()
	projDisabled := t.TempDir()

	userCfg := `{
		"openSandbox": {
			"enabled": true,
			"domain": "127.0.0.1:8080",
			"protocol": "http",
			"image": "ubuntu:24.04",
			"timeoutSeconds": 120
		}
	}`
	if err := os.WriteFile(filepath.Join(home, "settings.json"), []byte(userCfg), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(projDisabled, ".dura"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDisabled, ".dura", "settings.json"), []byte(`{"openSandbox":{"enabled":false}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	host := &toolHost{
		cwd:      projEnabled,
		home:     home,
		options:  options{offline: true},
		stderr:   io.Discard,
		commands: &commandSet{interactive: true},
	}

	loadRes := func(dir string) *resources.Resources {
		res, err := resources.Load(dir, home, true)
		if err != nil {
			t.Fatalf("resources.Load(%s): %v", dir, err)
		}
		return res
	}

	if _, err := host.initRuntimeFromSettings(ctx, loadRes(projEnabled), nil); err != nil {
		t.Fatalf("init projEnabled: %v", err)
	}
	if host.currentApprovalMode() != policy.ApprovalExternal {
		t.Fatalf("approval = %q, want external", host.currentApprovalMode())
	}
	if host.runtime.effPolicy.OpenSandbox == nil || !host.runtime.effPolicy.OpenSandbox.Enabled || host.runtime.openSandboxConn == nil {
		t.Fatalf("expected OpenSandbox enabled in projEnabled, got pol=%+v conn=%+v", host.runtime.effPolicy.OpenSandbox, host.runtime.openSandboxConn)
	}

	if _, err := host.initRuntimeFromSettings(ctx, loadRes(projDisabled), nil); err != nil {
		t.Fatalf("switch projDisabled: %v", err)
	}
	if host.runtime.effPolicy.OpenSandbox != nil || host.runtime.openSandboxConn != nil {
		t.Fatalf("expected OpenSandbox disabled after switching to projDisabled, got pol=%+v conn=%+v", host.runtime.effPolicy.OpenSandbox, host.runtime.openSandboxConn)
	}

	if _, err := host.initRuntimeFromSettings(ctx, loadRes(projEnabled), nil); err != nil {
		t.Fatalf("switch back projEnabled: %v", err)
	}
	if host.runtime.effPolicy.OpenSandbox == nil || !host.runtime.effPolicy.OpenSandbox.Enabled || host.runtime.openSandboxConn == nil {
		t.Fatalf("expected OpenSandbox re-enabled after switching back to projEnabled")
	}
}
