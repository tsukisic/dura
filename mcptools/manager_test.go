package mcptools_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/gopi/mcptools"
)

func TestHTTPReloadDrainsCallAndPublishesReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	old := testServer("old", func(ctx context.Context) {
		close(entered)
		select {
		case <-ctx.Done():
		case <-release:
		}
	})
	next := testServer("new", nil)
	t.Setenv("GOPI_TEST_MCP_KEY", "local-fixture")
	first := serve(t, old)
	second := serve(t, next)
	dir := t.TempDir()
	write := func(name, endpoint string) string {
		return configFile(t, dir, name, map[string]any{"demo": map[string]any{
			"url": endpoint, "headers": map[string]string{"Authorization": "Bearer ${GOPI_TEST_MCP_KEY}"},
			"exposure": "direct", "toolExposure": map[string]string{"search_it": "deferred"},
		}})
	}
	m, err := mcptools.Open(ctx, dir, []string{write("first.json", first)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancel()
		m.Close()
	}()
	oldTool := m.DirectTools()[0]
	results := make(chan error, 1)
	go func() {
		blocks, err := oldTool.Execute(ctx, nil, nil)
		if err == nil && (len(blocks) != 1 || blocks[0].Text != "old") {
			err = errors.New("old call returned the replacement's content")
		}
		results <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := m.Reload(ctx, []string{write("second.json", second)}); err != nil {
		t.Fatal(err)
	}
	if _, err := oldTool.Execute(ctx, nil, nil); !errors.Is(err, mcptools.ErrRetired) {
		t.Fatalf("using retired handle: %v", err)
	}
	blocks, err := m.DirectTools()[0].Execute(ctx, nil, nil)
	if err != nil || len(blocks) != 1 || blocks[0].Text != "new" {
		t.Fatalf("replacement tool: %v, %v", blocks, err)
	}
	var names []string
	discovery := m.DiscoveryTool(func(found []string) error {
		names = found
		return nil
	})
	if _, err := discovery.Execute(ctx, json.RawMessage(`{"query":"search"}`), nil); err != nil || len(m.DeferredTools(names...)) != 1 {
		t.Fatalf("discover and activate: %v, %v", names, err)
	}
	page, err := m.ListResources(ctx, "", "")
	if err != nil || len(page.Resources) != 1 {
		t.Fatalf("list resources: %+v, %v", page, err)
	}
	resource, err := m.ReadResource(ctx, "demo", "fixture://docs")
	if err != nil || len(resource.Contents) != 1 || resource.Contents[0].Text != "new" {
		t.Fatalf("read resource: %+v, %v", resource, err)
	}
	close(release)
	if err := <-results; err != nil {
		t.Fatal(err)
	}
}

func TestStdioWithConfigOverride(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	base := configFile(t, dir, "user.json", map[string]any{"stdio": map[string]any{
		"command": exe, "args": []string{"-test.run=^TestMCPStdioHelper$"},
		"env": map[string]string{"GOPI_MCP_STDIO_HELPER": "stdio fixture"}, "exposure": "hidden",
	}})
	project := configFile(t, dir, "project.json", map[string]any{"stdio": map[string]any{"exposure": "direct"}})
	manager, err := mcptools.Open(ctx, dir, []string{base, project})
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	tools := manager.DirectTools()
	if len(tools) != 2 {
		t.Fatalf("direct tools: %v", tools)
	}
	blocks, err := tools[0].Execute(ctx, nil, nil)
	if err != nil || len(blocks) != 1 || blocks[0].Text != "stdio fixture" {
		t.Fatalf("stdio tool: %v, %v", blocks, err)
	}
}

func TestMCPStdioHelper(t *testing.T) {
	label := os.Getenv("GOPI_MCP_STDIO_HELPER")
	if label == "" {
		t.Skip("stdio subprocess helper")
	}
	if err := testServer(label, nil).Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		t.Fatal(err)
	}
}

func testServer(label string, block func(context.Context)) *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil)
	for _, name := range []string{"get_it", "search_it"} {
		server.AddTool(&mcp.Tool{Name: name, InputSchema: json.RawMessage(`{"type":"object"}`)},
			func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				if block != nil {
					block(ctx)
				}
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: label}}}, nil
			})
	}
	server.AddResource(&mcp.Resource{URI: "fixture://docs", Name: "docs"},
		func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "fixture://docs", Text: label}}}, nil
		})
	return server
}

func serve(t *testing.T, server *mcp.Server) string {
	t.Helper()
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil)
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer local-fixture" {
			http.Error(w, "missing test credential", http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(httpServer.Close)
	return httpServer.URL
}

func configFile(t *testing.T, dir, name string, servers map[string]any) string {
	t.Helper()
	path := filepath.Join(dir, name)
	bytes, err := json.Marshal(map[string]any{"mcpServers": servers})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, bytes, 0600); err != nil {
		t.Fatal(err)
	}
	return name
}
