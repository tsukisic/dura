package mcptools_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/mcptools"
)

func TestStartupCancelClosesUnresponsiveHandshake(t *testing.T) {
	entered := make(chan struct{})
	var requests atomic.Int32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			var request struct{ Method string }
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Error(err)
			}
			if requests.Add(1) == 1 {
				close(entered)
			}
			<-r.Context().Done()
		}
	}))
	defer endpoint.Close()
	dir := t.TempDir()
	config := configFile(t, dir, "mcp.json", map[string]any{
		"slow": map[string]any{"url": endpoint.URL, "exposure": "direct"},
	})
	startup, err := mcptools.PrepareStartup(dir, dir, []string{config}, nil, mcptools.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer startup.Manager.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		startup.Run(ctx, nil)
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("HTTP handshake did not start")
	}
	// A local script can run while the remote handshake is outstanding.
	for _, code := range []string{"return 42", "return tools.mcp__other__work({})"} {
		call, stop := context.WithTimeout(ctx, time.Second)
		err := startup.WaitForScript(call, code)
		stop()
		if err != nil {
			t.Fatalf("unrelated server delayed %q: %v", code, err)
		}
	}
	for _, code := range []string{"return tools.mcp__slow__work({})", "return ALL_TOOLS"} {
		call, stop := context.WithTimeout(ctx, 20*time.Millisecond)
		err := startup.WaitForScript(call, code)
		stop()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%q did not wait for the pending server: %v", code, err)
		}
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("HTTP handshake cleanup blocked on the canceled server")
	}
	if count := requests.Load(); count != 1 {
		t.Fatalf("canceled handshake made %d HTTP requests", count)
	}
}
