package cli

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/resources"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/transcript"
	"github.com/tsukisic/gopi/workspace"
)

func TestSessionInfoLegacyUsageAndSyntheticContext(t *testing.T) {
	user := agent.Message{Role: "user"}
	assistant := agent.Message{Role: "assistant"}
	out := formatSessionInfo("", "", []transcript.Entry{
		{Type: transcript.EntryMessage, Message: &user},
		{Type: transcript.EntryMessage, Message: &assistant, Usage: &agent.Usage{Input: 10, Output: 2, CacheRead: 5}},
		{Type: transcript.EntryBranch, Context: &transcript.BranchContext{
			Messages: []transcript.ContextMessage{{Message: user}, {Message: assistant}},
		}},
	})
	assertSessionInfo(t, out,
		"File: In-memory",
		"Messages: 2 total, 1 user, 1 assistant",
		"Tokens: 17 total, 15 input, 2 output",
		"Cost: unknown",
		"unknown model: unknown (17 tokens)",
	)
}

func TestSessionInfoUsageSurvivesReopenAndFork(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model    string
			Messages []struct{ Role, Content string }
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		switch req.Model {
		case "auto":
			last := req.Messages[len(req.Messages)-1]
			switch {
			case strings.Contains(last.Content, "Summarize the conversation above"):
				fmt.Fprint(w, "data: "+`{"model":"concrete","choices":[{"delta":{"content":"summary"},"finish_reason":"stop"}],"usage":{"prompt_tokens":25,"completion_tokens":5,"cost":0.001}}`+"\n\n")
			case last.Role == "tool":
				if text := last.Content; !strings.Contains(text, "fixture contents") {
					t.Errorf("tool response = %q", text)
				}
				fmt.Fprint(w, "data: "+`{"model":"concrete","choices":[{"delta":{"content":"done"},"finish_reason":"stop"}],"usage":{"prompt_tokens":60,"completion_tokens":15,"cost":0}}`+"\n\n")
			default:
				fmt.Fprint(w, "data: "+`{"model":"concrete","choices":[{"delta":{"tool_calls":[{"index":0,"id":"read_1","function":{"name":"read","arguments":"{\"path\":\"fixture.txt\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":100,"completion_tokens":10,"prompt_tokens_details":{"cached_tokens":40,"cache_write_tokens":10}}}`+"\n\n")
			}
		case "unpriced":
			fmt.Fprint(w, "data: "+`{"model":"another","choices":[{"delta":{"content":"done"},"finish_reason":"stop"}],"usage":{"prompt_tokens":50,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":20}}}`+"\n\n")
		default:
			t.Errorf("unexpected request model %q", req.Model)
			http.Error(w, "unexpected model", http.StatusBadRequest)
			return
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(server.Close)
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			dir := t.TempDir()
			configPath := filepath.Join(dir, "models.json")
			writeResourceJSON(t, configPath, map[string]any{"providers": map[string]any{
				"gateway": map[string]any{
					"api": provider.OpenAIChatCompletions, "baseUrl": server.URL + "/v1",
					"models": []map[string]any{
						{"id": "auto", "cost": provider.TokenCost{Input: 99}},
						{"id": "concrete", "cost": provider.TokenCost{Input: 2, Output: 4, CacheRead: 1, CacheWrite: 3}},
						{"id": "unpriced"},
					},
				},
			}})
			reg, err := provider.LoadRegistry(configPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "fixture.txt"), []byte("fixture contents"), 0600); err != nil {
				t.Fatal(err)
			}
			tools, err := codingtools.New(dir, []string{"read"})
			if err != nil {
				t.Fatal(err)
			}
			routes := newModelRoutes(reg)
			cfg := sdk.Config{CWD: dir, Provider: routes, Model: "gateway/auto", Tools: tools}
			ext := ".jsonl"
			if engine == "durable" {
				ext = ".sqlite"
			}
			ctx := t.Context()
			open := func(path string) *workspace.Workspace {
				w, err := workspace.Open(ctx, path, engine, cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = w.Close() })
				return w
			}
			info := func(w *workspace.Workspace) string {
				commands := &commandSet{session: w, res: &resources.Resources{}}
				got, err := commands.Run(ctx, "session", "")
				if err != nil {
					t.Fatal(err)
				}
				return got
			}
			path := filepath.Join(dir, "main"+ext)
			w := open(path)
			if err := w.Prompt(ctx, "use read"); err != nil {
				t.Fatal(err)
			}
			forkAt := w.Head()
			initial := info(w)
			assertSessionInfo(t, initial,
				"Messages: 4 total, 1 user, 2 assistant",
				"Tools: 1 calls, 1 results",
				"Tokens: 185 total, 160 input, 25 output",
				"Cache: 40 read, 10 written (25.0% hit rate)",
				"Cost: $0.000210",
				"gateway/concrete: $0.000210 (185 tokens)",
			)
			if err := w.SetModel("gateway/unpriced"); err != nil {
				t.Fatal(err)
			}
			if err := w.Prompt(ctx, "cost is unknown"); err != nil {
				t.Fatal(err)
			}
			if err := w.Fork(ctx, forkAt); err != nil {
				t.Fatal(err)
			}
			all := info(w)
			assertSessionInfo(t, all,
				"Messages: 6 total, 2 user, 3 assistant",
				"Tokens: 240 total, 210 input, 30 output",
				"Cache: 60 read, 10 written (28.6% hit rate)",
				"Cost: unknown (known subtotal $0.000210)",
				"gateway/another: unknown (55 tokens)",
			)
			if strings.Contains(all, "gateway/auto:") || strings.Contains(all, "gateway/unpriced:") {
				t.Fatalf("grouped by selected route instead of response model:\n%s", all)
			}
			fork := filepath.Join(dir, "fork"+ext)
			if err := w.CloneAt(ctx, forkAt, fork); err != nil {
				t.Fatal(err)
			}
			if err := w.SetModel("gateway/auto"); err != nil {
				t.Fatal(err)
			}
			if err := w.Compact(ctx, 0); err != nil {
				t.Fatal(err)
			}
			all = info(w)
			assertSessionInfo(t, all,
				"Messages: 6 total, 2 user, 3 assistant",
				"Tools: 1 calls, 1 results",
				"Tokens: 270 total, 235 input, 35 output",
				"Cost: unknown (known subtotal $0.001210)",
				"gateway/concrete: $0.001210 (215 tokens)",
			)
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if reopened := info(open(path)); reopened != all {
				t.Fatalf("reopened session usage changed:\n%s\nwant:\n%s", reopened, all)
			}
			if cloned := info(open(fork)); cloned != strings.Replace(initial, path, fork, 1) {
				t.Fatalf("fork usage changed:\n%s\nwant ancestry only:\n%s", cloned, initial)
			}
		})
	}
}

func assertSessionInfo(t *testing.T, got string, want ...string) {
	t.Helper()
	for _, line := range want {
		if !strings.Contains(got, line) {
			t.Errorf("missing %q in:\n%s", line, got)
		}
	}
}
