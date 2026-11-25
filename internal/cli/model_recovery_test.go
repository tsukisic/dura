package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/provider"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/transcript"
)

func TestDurableReopenChecksModelRoute(t *testing.T) {
	for _, change := range []string{"endpoint", "credential"} {
		t.Run(change, func(t *testing.T) {
			home := connectTestHome(t)
			const keyEnv = "GOPI_RECOVERY_KEY"
			t.Setenv(keyEnv, "original")
			first := make(chan struct{})
			var attempts, wrongEndpoint atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct{ Model string }
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Model != "saved" {
					t.Errorf("saved request = %+v, %v", request, err)
				}
				if attempts.Add(1) == 1 {
					if got := r.Header.Get("Authorization"); got != "Bearer original" {
						t.Errorf("initial request key = %q", got)
					}
					close(first)
					<-r.Context().Done()
					return
				}
				if got := r.Header.Get("Authorization"); got != "Bearer rotated" {
					t.Errorf("resumed request key = %q", got)
				}
				endpointTestReply(w, "resumed")
			}))
			defer server.Close()
			other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wrongEndpoint.Add(1)
				http.Error(w, "unexpected request", http.StatusBadRequest)
			}))
			defer other.Close()

			configure := func(root string) {
				t.Helper()
				writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{
					"defaultEndpoint": "gateway",
					"endpoints": map[string]provider.EndpointProfile{
						"gateway": {BaseURL: root, APIKeyEnv: keyEnv},
					},
				})
			}
			configure(server.URL)
			ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
			defer stop()
			firstRun, interrupt := context.WithCancel(ctx)
			defer interrupt()
			go func() {
				select {
				case <-first:
					interrupt()
				case <-firstRun.Done():
				}
			}()
			base := []string{"--offline", "--no-tools", "-p"}
			args := append(append([]string(nil), base...), "--engine", "durable", "--session-id", "paused", "--model", "gateway/saved", "hello")
			if _, _, err := runConnectTestCLI(t, firstRun, args...); !errors.Is(err, context.Canceled) {
				t.Fatalf("initial run returned %v", err)
			}
			t.Setenv(keyEnv, "rotated")
			if change == "endpoint" {
				configure(other.URL)
			}
			out, stderr, err := runConnectTestCLI(t, ctx, append(base, "--continue")...)
			if change == "endpoint" {
				if err == nil || !strings.Contains(err.Error(), "provider configuration is unavailable") || wrongEndpoint.Load() != 0 || attempts.Load() != 1 {
					t.Fatalf("changed route stdout=%q stderr=%q err=%v attempts=%d wrong=%d", out, stderr, err, attempts.Load(), wrongEndpoint.Load())
				}
			} else if err != nil || out != "resumed" || attempts.Load() != 2 {
				t.Fatalf("rotated key stdout=%q stderr=%q err=%v attempts=%d", out, stderr, err, attempts.Load())
			}
		})
	}
}

func TestEndpointSelectorsSurviveReopenAndFork(t *testing.T) {
	home := connectTestHome(t)
	t.Setenv("GOPI_FIRST_KEY", "first-key")
	t.Setenv("GOPI_SECOND_KEY", "second-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct{ Model string }
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Model != "same" {
			t.Errorf("unexpected model = %+v, %v", request, err)
		}
		switch r.URL.Path {
		case "/responses/v1/responses":
			if r.Header.Get("Authorization") != "Bearer first-key" {
				t.Error("Responses route received wrong key")
			}
			endpointTestReply(w, "first")
		case "/chat/v1/chat/completions":
			if r.Header.Get("Authorization") != "Bearer second-key" {
				t.Error("Completions route received wrong key")
			}
			fmt.Fprint(w, `data: {"choices":[{"delta":{"content":"second"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	endpoints := map[string]provider.EndpointProfile{
		"first":  {BaseURL: server.URL + "/responses/v1", APIKeyEnv: "GOPI_FIRST_KEY"},
		"second": {BaseURL: server.URL + "/chat/v1", API: provider.OpenAIChatCompletions, APIKeyEnv: "GOPI_SECOND_KEY"},
	}
	configure := func() {
		t.Helper()
		writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{"defaultEndpoint": "first", "endpoints": endpoints})
	}
	configure()
	dir := t.TempDir()
	run := func(want string, args ...string) error {
		t.Helper()
		flags := []string{"--offline", "--no-tools", "--session-dir", dir, "-p"}
		out, stderr, err := runConnectTestCLI(t, t.Context(), append(flags, args...)...)
		if err == nil && out != want {
			t.Fatalf("stdout=%q stderr=%q want=%q", out, stderr, want)
		}
		return err
	}
	for _, name := range []string{"first", "second"} {
		if err := run(name, "--model", name+"/same", "--session-id", name, "initial"); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(dir, "second.jsonl")
	if err := run("second", "--session", path, "reopen"); err != nil {
		t.Fatal(err)
	}
	if err := run("second", "--fork", path, "--session-id", "second-fork", "fork"); err != nil {
		t.Fatal(err)
	}
	delete(endpoints, "second")
	configure()
	if err := run("", "--session", path, "missing"); err == nil || !strings.Contains(err.Error(), `unknown model "second/same"`) {
		t.Fatalf("missing saved selector error = %v", err)
	}
}

// Older compaction records have no route fingerprint.
type legacyCompactionProvider struct{ agent.Provider }

func TestDurableCompactionRecoveryChecksRegistryRoute(t *testing.T) {
	for _, mode := range []string{"manual", "background"} {
		for _, change := range []string{"endpoint", "credential", "legacy"} {
			t.Run(mode+"/"+change, func(t *testing.T) {
				ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
				defer stop()
				home := connectTestHome(t)
				const keyEnv = "GOPI_COMPACTION_RECOVERY_KEY"
				t.Setenv(keyEnv, "original")
				started := make(chan struct{})
				var original, replacement atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var req struct{ Model, Instructions string }
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Model != "saved" {
						t.Errorf("request model: %+v, %v", req, err)
					}
					if req.Instructions != "You summarize conversation history for continuity." {
						endpointTestReply(w, "answer")
						return
					}
					if original.Add(1) == 1 {
						if got := r.Header.Get("Authorization"); got != "Bearer original" {
							t.Errorf("first summary credential: %q", got)
						}
						close(started)
						<-r.Context().Done()
						return
					}
					if got := r.Header.Get("Authorization"); got != "Bearer rotated" {
						t.Errorf("recovered summary credential: %q", got)
					}
					endpointTestReply(w, "summary")
				}))
				defer server.Close()
				other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					replacement.Add(1)
					endpointTestReply(w, "summary")
				}))
				defer other.Close()
				routes := func(root string) modelExecution {
					t.Helper()
					modelPath := provider.ModelConfigPath(home)
					writeResourceJSON(t, modelPath, map[string]any{
						"defaultEndpoint": "gateway",
						"endpoints": map[string]provider.EndpointProfile{
							"gateway": {BaseURL: root, APIKeyEnv: keyEnv},
						},
					})
					reg, err := provider.LoadRegistry(modelPath)
					if err != nil {
						t.Fatal(err)
					}
					return newModelRoutes(reg).execution()
				}
				path := filepath.Join(t.TempDir(), "compaction.sqlite")
				cfg := sdk.Config{Model: "gateway/saved", Provider: routes(server.URL)}
				if change == "legacy" {
					cfg.Provider = legacyCompactionProvider{cfg.Provider}
				}
				if mode == "background" {
					cfg.AutoCompaction = sdk.AutoCompactionConfig{BackgroundThresholdTokens: 1, KeepLast: 1}
				}
				s, err := durablesession.Open(ctx, path, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer s.Close()
				if err := s.Prompt(ctx, "first"); err != nil {
					t.Fatal(err)
				}
				attempt, interrupt := context.WithCancel(ctx)
				defer interrupt()
				manualDone := make(chan error, 1)
				if mode == "manual" {
					go func() { manualDone <- s.Compact(attempt, 1) }()
				} else if err := s.Prompt(ctx, "second"); err != nil {
					t.Fatal(err)
				}
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				interrupt()
				if mode == "manual" {
					if err := <-manualDone; !errors.Is(err, context.Canceled) {
						t.Fatalf("interrupted manual compaction: %v", err)
					}
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				id := savedCompactionTask(t, ctx, path)
				task := readCompactionTask(t, ctx, path, id)
				var input struct{ Model, ModelRouteVersion string }
				if err := json.Unmarshal(task.Input, &input); err != nil || input.Model != cfg.Model ||
					(input.ModelRouteVersion == "") != (change == "legacy") {
					t.Fatalf("persisted compaction route: %+v, %v", input, err)
				}

				t.Setenv(keyEnv, "rotated")
				root := server.URL
				if change != "credential" {
					root = other.URL
				}
				cfg.Provider = routes(root)
				cfg.AutoCompaction = sdk.AutoCompactionConfig{}
				reopened, err := durablesession.Open(ctx, path, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer reopened.Close()
				const routeError = "model route is unavailable"
				if mode == "manual" {
					err := reopened.Resume(ctx)
					if change == "endpoint" && (err == nil || !strings.Contains(err.Error(), routeError)) ||
						change != "endpoint" && err != nil {
						t.Fatalf("resumed manual compaction: %v", err)
					}
				}
				ticker := time.NewTicker(time.Millisecond)
				defer ticker.Stop()
				for task = readCompactionTask(t, ctx, path, id); !task.Status.Terminal(); task = readCompactionTask(t, ctx, path, id) {
					select {
					case <-ticker.C:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
				switch change {
				case "endpoint":
					if task.Status != durable.Failed || !strings.Contains(task.Error, routeError) || original.Load() != 1 || replacement.Load() != 0 {
						t.Fatalf("changed route: status=%s error=%q original=%d replacement=%d", task.Status, task.Error, original.Load(), replacement.Load())
					}
				case "credential":
					if task.Status != durable.Completed || original.Load() != 2 || replacement.Load() != 0 {
						t.Fatalf("rotated key: status=%s error=%q original=%d replacement=%d", task.Status, task.Error, original.Load(), replacement.Load())
					}
				case "legacy":
					if task.Status != durable.Completed || original.Load() != 1 || replacement.Load() != 1 {
						t.Fatalf("legacy record: status=%s error=%q original=%d replacement=%d", task.Status, task.Error, original.Load(), replacement.Load())
					}
				}
			})
		}
	}
}

func savedCompactionTask(t *testing.T, ctx context.Context, path string) durable.TaskID {
	t.Helper()
	rt, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	graph, err := rt.TaskGraph(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for id, node := range graph.Tasks {
		if node.Kind == "gopi.conversation.compaction" {
			return id
		}
	}
	t.Fatalf("no saved compaction task: %+v", graph.Tasks)
	return 0
}

func readCompactionTask(t *testing.T, ctx context.Context, path string, id durable.TaskID) durable.Task {
	t.Helper()
	var task durable.Task
	err := durable.ReadSnapshotWithTasks(ctx, path, func(_ func(durable.DocumentDefinition) (durable.Document, error), getTask func(durable.TaskID) (durable.Task, error)) error {
		var err error
		task, err = getTask(id)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return task
}

func TestOpenSavedSessionWithoutGatewayDefault(t *testing.T) {
	home := connectTestHome(t)
	var discovery, selected, fallback atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/models"):
			discovery.Add(1)
			http.Error(w, "catalog unavailable", http.StatusServiceUnavailable)
		case strings.HasPrefix(r.URL.Path, "/fallback"):
			fallback.Add(1)
			endpointTestReply(w, "fallback")
		default:
			var req struct{ Model string }
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Model != "saved" {
				t.Errorf("saved model request: %+v, %v", req, err)
			}
			selected.Add(1)
			endpointTestReply(w, "saved model")
		}
	}))
	defer server.Close()
	writeResourceJSON(t, provider.ModelConfigPath(home), map[string]any{
		"defaultEndpoint": "gateway",
		"endpoints": map[string]provider.EndpointProfile{
			"gateway": {BaseURL: server.URL + "/selected"},
		},
		"providers": map[string]any{
			"openai": map[string]string{"baseUrl": server.URL + "/fallback", "apiKey": "fallback-fixture"},
		},
	})
	for _, name := range []string{"header-only.jsonl", "history.jsonl", "history.sqlite", "recorded.jsonl", "recorded.sqlite"} {
		t.Run(name, func(t *testing.T) {
			for _, offline := range []bool{true, false} {
				mode := "discovery-fails"
				if offline {
					mode = "offline"
				}
				t.Run(mode, func(t *testing.T) {
					path := filepath.Join(t.TempDir(), name)
					var entries []transcript.Entry
					recorded := strings.HasPrefix(name, "recorded")
					if name != "header-only.jsonl" {
						entry := savedModelTestEntry()
						if recorded {
							entry.Model = "gateway/saved"
						} else {
							// The model on the abandoned branch must never supply
							// the missing selection on the active branch.
							abandoned := entry
							abandoned.ID = "abandoned"
							abandoned.Model = "gateway/abandoned"
							entries = append(entries, abandoned)
						}
						entries = append(entries, entry)
					}
					writeSavedModelTestTranscript(t, path, "", entries)
					args := []string{"--no-tools", "-p", "--session", path, "continue"}
					if offline {
						args = append([]string{"--offline"}, args...)
					}
					beforeSelected, beforeDiscovery := selected.Load(), discovery.Load()
					out, stderr, err := runConnectTestCLI(t, t.Context(), args...)
					if recorded {
						if err != nil || out != "saved model" || selected.Load() != beforeSelected+1 {
							t.Fatalf("recorded model stdout=%q stderr=%q err=%v count=%d", out, stderr, err, selected.Load())
						}
					} else if err == nil || !strings.Contains(err.Error(), `no discovered or configured models for endpoint "gateway"; specify --model`) ||
						selected.Load() != beforeSelected || fallback.Load() != 0 {
						t.Fatalf("missing model stdout=%q stderr=%q err=%v selected=%d fallback=%d", out, stderr, err, selected.Load(), fallback.Load())
					}
					if (discovery.Load() == beforeDiscovery) != offline || fallback.Load() != 0 {
						t.Fatalf("offline=%v discovery=%d fallback=%d", offline, discovery.Load()-beforeDiscovery, fallback.Load())
					}
				})
			}
		})
	}
}

func savedModelTestEntry() transcript.Entry {
	return transcript.Entry{
		ID: "history", Type: transcript.EntryMessage, Time: time.Now().UTC(),
		Message: &agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "earlier answer"}}},
	}
}

func writeSavedModelTestTranscript(t *testing.T, path, cwd string, entries []transcript.Entry) {
	t.Helper()
	metadata := transcript.TranscriptMetadata{
		ID: strings.TrimSuffix(filepath.Base(path), filepath.Ext(path)), CWD: cwd, Timestamp: time.Now().UTC(),
	}
	if filepath.Ext(path) == ".sqlite" {
		rt, err := durable.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(durablesession.SeedTranscriptWithMetadata(t.Context(), rt, entries, metadata), rt.Close()); err != nil {
			t.Fatal(err)
		}
		return
	}
	var data bytes.Buffer
	encoder := json.NewEncoder(&data)
	if err := transcript.EncodeTranscriptHeader(encoder, metadata); err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if err := encoder.Encode(entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(path, data.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
}
