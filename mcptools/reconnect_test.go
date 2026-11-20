package mcptools_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/tsukisic/gopi/mcptools"
)

func TestReconnectRepairsStdioWithUnrelatedCallInFlight(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	endpoint := serve(t, testServer("stable", func(ctx context.Context) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
	}))
	dir := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	servers := map[string]any{
		"broken": map[string]any{"command": filepath.Join(dir, "missing"), "exposure": "direct"},
		"stable": map[string]any{"url": endpoint, "headers": map[string]string{"Authorization": "Bearer local-fixture"}, "exposure": "direct"},
	}
	config := configFile(t, dir, "mcp.json", servers)
	startup, err := mcptools.PrepareStartup(dir, dir, []string{config}, nil, mcptools.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	m := startup.Manager
	defer func() {
		cancel()
		m.Close()
	}()
	startup.Run(ctx, nil)
	status := m.Status().Servers
	if len(status) != 2 || status[0].State != "error" || status[0].Error == "" || status[1].State != "connected" {
		t.Fatalf("initial status: %+v", status)
	}
	stable := m.DirectTools()[0]
	result := make(chan error, 1)
	go func() {
		blocks, err := stable.Execute(ctx, nil, nil)
		if err == nil && (len(blocks) != 1 || blocks[0].Text != "stable") {
			err = errors.New("stable call returned unexpected content")
		}
		result <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	servers["broken"] = map[string]any{
		"command": exe, "args": []string{"-test.run=^TestMCPStdioHelper$"},
		"env": map[string]string{"GOPI_MCP_STDIO_HELPER": "repaired stdio", "GORACE": "atexit_sleep_ms=0"}, "exposure": "direct",
	}
	// If reconnect reopens the entire configuration, the stable connection would
	// be replaced or lost because its on-disk definition is now broken.
	servers["stable"] = map[string]any{"command": filepath.Join(dir, "must-not-launch")}
	configFile(t, dir, config, servers)
	if err := m.Reconnect(ctx, "broken", nil); err != nil {
		t.Fatal(err)
	}
	status = m.Status().Servers
	if status[0].State != "connected" || status[0].Error != "" || status[1].State != "connected" {
		t.Fatalf("repaired status: %+v", status)
	}
	tools := m.DirectTools()
	if !slices.Contains(tools, stable) {
		t.Fatal("reconnect replaced an unrelated tool handle")
	}
	blocks, err := tools[0].Execute(ctx, nil, nil)
	if err != nil || len(blocks) != 1 || blocks[0].Text != "repaired stdio" {
		t.Fatalf("repaired tool: %v, %v", blocks, err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if _, err := stable.Execute(ctx, nil, nil); err != nil {
		t.Fatalf("unrelated handle stopped accepting calls: %v", err)
	}
}

func TestReconnectDrainsSelectedCallAndRetiresItsHandle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	first := serve(t, testServer("first", func(ctx context.Context) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
	}))
	second := serve(t, testServer("second", nil))
	dir := t.TempDir()
	write := func(endpoint string) string {
		return configFile(t, dir, "mcp.json", map[string]any{
			"selected": map[string]any{"url": endpoint, "headers": map[string]string{"Authorization": "Bearer local-fixture"}, "exposure": "direct"},
		})
	}
	m, err := mcptools.OpenWithCredentials(ctx, dir, dir, []string{write(first)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancel()
		m.Close()
	}()
	old := m.DirectTools()[0]
	result := make(chan error, 1)
	go func() {
		blocks, err := old.Execute(ctx, nil, nil)
		if err == nil && (len(blocks) != 1 || blocks[0].Text != "first") {
			err = errors.New("old call did not finish on its original server")
		}
		result <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	write(second)
	rejected := errors.New("host rejected proposed catalog")
	err = m.Reconnect(ctx, "selected", func() error {
		if m.DirectTools()[0] == old {
			t.Error("host did not see the proposed tool")
		}
		resource, err := m.ReadResource(ctx, "selected", "fixture://docs")
		if err != nil || len(resource.Contents) != 1 || resource.Contents[0].Text != "first" {
			t.Errorf("admission exposed an unaccepted connection: %v, %v", resource, err)
		}
		return rejected
	})
	if !errors.Is(err, rejected) || m.DirectTools()[0] != old {
		t.Fatalf("catalog rejection did not retain original handles: %v", err)
	}
	if err := m.Reconnect(ctx, "selected", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := old.Execute(ctx, nil, nil); !errors.Is(err, mcptools.ErrRetired) {
		t.Fatalf("old tool remained available: %v", err)
	}
	blocks, err := m.DirectTools()[0].Execute(ctx, nil, nil)
	if err != nil || len(blocks) != 1 || blocks[0].Text != "second" {
		t.Fatalf("replacement call: %v, %v", blocks, err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}
