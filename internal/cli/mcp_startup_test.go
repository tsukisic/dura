package cli

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMCPPrintFirstRequestWithSlowIndirectServer(t *testing.T) {
	for _, exposure := range []string{"direct", "deferred"} {
		t.Run(exposure, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("GOPI_HOME", home)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			healthy := mcp.NewServer(&mcp.Implementation{Name: "healthy", Version: "1"}, nil)
			healthy.AddTool(&mcp.Tool{Name: "greet", InputSchema: json.RawMessage(`{"type":"object"}`)},
				func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
					return &mcp.CallToolResult{}, nil
				})
			slowEntered, slowCanceled := make(chan struct{}), make(chan struct{})
			mux := http.NewServeMux()
			mux.Handle("/healthy", mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return healthy }, nil))
			mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				close(slowEntered)
				<-r.Context().Done()
				close(slowCanceled)
			})
			mux.HandleFunc("/chat/completions", func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					Tools []struct{ Function struct{ Name string } }
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
				}
				var names []string
				for _, tool := range request.Tools {
					names = append(names, tool.Function.Name)
				}
				if !slices.Contains(names, "mcp__healthy__greet") {
					t.Errorf("first request tools = %v", names)
				}
				select {
				case <-slowEntered:
				case <-ctx.Done():
					t.Error("slow server was never started")
				}
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			})
			fixture := httptest.NewServer(mux)
			defer fixture.Close()
			writeResourceJSON(t, filepath.Join(home, "mcp.json"), map[string]any{
				"mcpServers": map[string]any{
					"healthy": map[string]any{"url": fixture.URL + "/healthy", "exposure": exposure},
					"slow":    map[string]any{"url": fixture.URL + "/slow", "exposure": "codemode"},
					"broken":  map[string]any{"command": filepath.Join(home, "missing"), "exposure": "direct"},
				},
			})
			in, err := os.Open(os.DevNull)
			if err != nil {
				t.Fatal(err)
			}
			defer in.Close()
			out, err := os.CreateTemp(home, "stdout")
			if err != nil {
				t.Fatal(err)
			}
			defer out.Close()
			args := []string{"--print", "--no-session", "--no-approve", "--api", "openai-completions",
				"--base-url", fixture.URL, "--api-key", "fixture", "--model", "fixture"}
			if exposure == "deferred" {
				args = append(args, "--tools", "mcp__healthy__greet")
			}
			if err := Run(ctx, append(args, "test first request"), in, out, io.Discard); err != nil {
				t.Fatal(err)
			}
			select {
			case <-slowCanceled:
			case <-ctx.Done():
				t.Fatal("print shutdown did not cancel the slow handshake")
			}
		})
	}
}
