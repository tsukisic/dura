package cli

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/provider"
)

func TestSelectedModelContextWindowDrivesCompaction(t *testing.T) {
	for _, engine := range []string{"durable"} {
		t.Run(engine, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			home := t.TempDir()
			t.Setenv("DURA_HOME", home)
			for _, key := range []string{"DURA_API_KEY", "DURA_BASE_URL", "DURA_API", "DURA_MODEL"} {
				t.Setenv(key, "")
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"fixture response\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			}))
			t.Cleanup(server.Close)
			writeModels := func(smallWindow int) {
				t.Helper()
				writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{"providers": map[string]any{
					"fixture": map[string]any{"api": "openai-completions", "baseUrl": server.URL, "models": []map[string]any{
						{"id": "large", "contextWindow": 100000}, {"id": "small", "contextWindow": smallWindow},
					}},
				}})
			}
			writeModels(18000)
			front, _ := startTestFrontend(t, t.Context(), "--no-session", "--no-tools", "--offline", "--no-approve", "--model", "fixture/large")
			prompt := func(wantCompaction bool) {
				t.Helper()
				compacted := false
				detach := front.conversation.Subscribe(func(event agent.Event) {
					if event.Type == agent.EventCompactionEnd && event.Error == "" && event.Reason == "threshold" {
						compacted = true
					}
				})
				defer detach()
				if err := front.prompt(t.Context(), strings.Repeat("history ", 500)); err != nil || compacted != wantCompaction {
					t.Fatalf("prompt = %v, compaction = %v, want %v", err, compacted, wantCompaction)
				}
			}
			for range 3 {
				prompt(false)
			}
			front.selectModel(t, "fixture", "small")
			prompt(true)
		})
	}
}
