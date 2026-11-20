package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/provider"
)

type manualCacheClock struct {
	mu    sync.Mutex
	now   time.Time
	timer *manualCacheTimer
}

type manualCacheTimer struct {
	at  time.Time
	run func()
}

func (m *manualCacheClock) clock() cacheClock {
	return cacheClock{
		now: func() time.Time {
			m.mu.Lock()
			defer m.mu.Unlock()
			return m.now
		},
		after: func(delay time.Duration, run func()) func() bool {
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.timer != nil {
				panic("unexpected second refresh timer")
			}
			timer := &manualCacheTimer{at: m.now.Add(delay), run: run}
			m.timer = timer
			return func() bool {
				m.mu.Lock()
				defer m.mu.Unlock()
				if m.timer != timer {
					return false
				}
				m.timer = nil
				return true
			}
		},
	}
}

func (m *manualCacheClock) advance(delta time.Duration) <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.now = m.now.Add(delta)
	if m.timer == nil || m.timer.at.After(m.now) {
		return nil
	}
	timer := m.timer
	m.timer = nil
	done := make(chan struct{})
	go func() {
		defer close(done)
		timer.run()
	}()
	return done
}

func TestCacheWarmingThroughRPC(t *testing.T) {
	for _, key := range []string{"GOPI_API_KEY", "GOPI_API", "GOPI_BASE_URL", "GOPI_OFFLINE"} {
		t.Setenv(key, "")
	}
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	for _, variant := range []struct {
		engine, api, cap string
		tokens           float64
	}{
		{"session", "openai-completions", "max_completion_tokens", 1},
		{"durable", "openai-responses", "max_output_tokens", 16},
	} {
		t.Run(variant.engine, func(t *testing.T) {
			root := t.TempDir()
			t.Setenv("GOPI_HOME", root)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			normal, warm := make(chan map[string]any, 8), make(chan map[string]any, 8)
			canceled := make(chan struct{}, 1)
			var blockWarm atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var payload map[string]any
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Error(err)
					http.Error(w, "decode request", 400)
					return
				}
				if payload[variant.cap] == nil {
					normal <- payload
				} else {
					warm <- payload
					if blockWarm.Load() {
						select {
						case <-r.Context().Done():
							canceled <- struct{}{}
						case <-ctx.Done():
						}
						return
					}
				}
				w.Header().Set("Content-Type", "text/event-stream")
				if variant.api == "openai-completions" {
					fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":1}}\n\ndata: [DONE]\n\n")
				} else {
					fmt.Fprint(w, "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"answer\"}]}],\"usage\":{\"input_tokens\":1000,\"output_tokens\":1}}}\n\n")
				}
			}))
			defer server.Close()
			writeResourceJSON(t, filepath.Join(root, "models.json"), map[string]any{"providers": map[string]any{
				"fixture": map[string]any{"api": variant.api, "baseUrl": server.URL, "models": []any{
					map[string]any{"id": "cached", "promptCache": provider.PromptCache{Short: 60}},
					map[string]any{"id": "unknown"},
					map[string]any{"id": "priced", "promptCache": provider.PromptCache{Short: 60}, "cost": provider.TokenCost{Input: 500}},
				}},
			}})
			actionFile := filepath.Join(root, "action")
			eventFile := filepath.Join(root, "event")
			setAction := func(action string) {
				t.Helper()
				if err := os.WriteFile(actionFile, []byte(action), 0600); err != nil {
					t.Fatal(err)
				}
			}
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			manifest := filepath.Join(root, "extension.json")
			writeResourceJSON(t, manifest, map[string]any{"command": exe, "args": []string{
				"-test.run=^TestCacheWarmingFixture$", "--", "cache-warming-fixture", actionFile, eventFile,
			}})
			in, input := extensionTestPipe(t)
			out, output := extensionTestPipe(t)
			stopRead := context.AfterFunc(ctx, func() { out.Close() })
			defer stopRead()
			clock := &manualCacheClock{now: time.Unix(0, 0)}
			done := make(chan error, 1)
			go func() {
				defer output.Close()
				done <- run(ctx, []string{"--mode", "rpc", "--engine", variant.engine, "--no-session", "--no-approve",
					"--no-mcp", "--no-builtin-tools", "--extension", manifest, "--model", "fixture/cached"}, in, output, io.Discard, "", clock.clock())
			}()
			encoder, decoder := json.NewEncoder(input), json.NewDecoder(out)
			send := func(kind string, fields map[string]any) {
				t.Helper()
				fields["type"], fields["id"] = kind, kind
				if err := encoder.Encode(fields); err != nil {
					t.Fatal(err)
				}
			}
			wait := func(kind string) {
				t.Helper()
				for {
					var r struct {
						Type, ID, Error string
						Success         bool
					}
					if err := decoder.Decode(&r); err != nil {
						t.Fatalf("waiting for %s: %v", kind, err)
					}
					if r.Type == kind || (r.Type == "response" && r.ID == kind) {
						if r.Error != "" || (r.Type == "response" && !r.Success) {
							t.Fatalf("RPC %s: %+v", kind, r)
						}
						return
					}
				}
			}
			prompt := func(message string) map[string]any {
				t.Helper()
				send("prompt", map[string]any{"message": message})
				wait("agent_settled")
				select {
				case got := <-normal:
					return got
				case <-ctx.Done():
					t.Fatal("foreground model was not called")
					return nil
				}
			}
			tick := func(delta time.Duration) <-chan struct{} {
				t.Helper()
				trigger := clock.advance(delta)
				if trigger == nil {
					t.Fatal("expected a refresh timer")
				}
				return trigger
			}
			waitTick := func(trigger <-chan struct{}) {
				t.Helper()
				select {
				case <-trigger:
				case <-ctx.Done():
					t.Fatal("refresh did not finish")
				}
			}
			setAction("stop")
			prompt("veto")
			if clock.advance(49*time.Second) != nil {
				t.Fatal("refresh timer fired before TTL minus the safety margin")
			}
			waitTick(tick(time.Second))
			select {
			case <-warm:
				t.Fatal("hook veto sent a refresh")
			default:
			}
			data, err := os.ReadFile(eventFile)
			if err != nil {
				t.Fatal(err)
			}
			var event extensions.CacheWarmingDecision
			if err := json.Unmarshal(data, &event); err != nil {
				t.Fatal(err)
			}
			if event.Model != "fixture/cached" || event.Phase != "idle" || event.ContinuationProbability != 0.15 || event.Action != "stop" {
				t.Fatalf("hook received %+v", event)
			}

			setAction("warm")
			foreground := prompt("warm")
			waitTick(tick(50 * time.Second))
			select {
			case background := <-warm:
				if background[variant.cap] != variant.tokens {
					t.Fatalf("refresh cap = %v, want %v", background[variant.cap], variant.tokens)
				}
				delete(background, variant.cap)
				if !reflect.DeepEqual(foreground, background) {
					t.Fatalf("cache key inputs changed: foreground=%v refresh=%v", foreground, background)
				}
			default:
				t.Fatal("hook override did not send a refresh")
			}

			blockWarm.Store(true)
			inFlight := tick(50 * time.Second)
			select {
			case <-warm:
			case <-ctx.Done():
				t.Fatal("scheduled follow-up refresh did not start")
			}
			send("abort", map[string]any{})
			wait("abort")
			waitTick(inFlight)
			select {
			case <-canceled:
			case <-ctx.Done():
				t.Fatal("provider did not observe cancellation")
			}
			if clock.advance(time.Minute) != nil {
				t.Fatal("aborted refresh scheduled a retry")
			}

			send("set_model", map[string]any{"provider": "fixture", "modelId": "unknown"})
			wait("set_model")
			prompt("unknown TTL")
			if clock.advance(time.Minute) != nil {
				t.Fatal("model without a TTL scheduled a refresh")
			}

			blockWarm.Store(false)
			setAction("")
			send("set_model", map[string]any{"provider": "fixture", "modelId": "priced"})
			wait("set_model")
			prompt("priced")
			waitTick(tick(50 * time.Second))
			select {
			case <-warm:
			default:
				t.Fatal("default decision did not refresh a request with sufficient expected savings")
			}

			blockWarm.Store(true)
			setAction("warm")
			send("set_model", map[string]any{"provider": "fixture", "modelId": "cached"})
			wait("set_model")
			prompt("expired")
			waitTick(tick(time.Minute))
			select {
			case <-warm:
				t.Fatal("late timer refreshed an expired cache")
			default:
			}
			prompt("closing")
			inFlight = tick(50 * time.Second)
			select {
			case <-warm:
			case <-ctx.Done():
				t.Fatal("refresh did not start before shutdown")
			}
			if err := input.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("CLI did not close")
			}
			waitTick(inFlight)
			select {
			case <-canceled:
			case <-ctx.Done():
				t.Fatal("provider did not observe shutdown")
			}
		})
	}
}

func TestCacheWarmingFixture(t *testing.T) {
	index := slices.Index(os.Args, "cache-warming-fixture")
	if index == -1 {
		t.Skip("extension process helper")
	}
	in, out := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	for {
		var request struct {
			ID     uint64
			Method string
			Params json.RawMessage
		}
		if err := in.Decode(&request); err != nil {
			if err == io.EOF {
				os.Exit(0)
			}
			t.Fatal(err)
		}
		var result any
		switch request.Method {
		case "initialize":
			result = map[string]any{"protocolVersion": 1, "hooks": []string{"cache_warming_decision"}}
		case "hook/cache_warming_decision":
			if err := os.WriteFile(os.Args[index+2], request.Params, 0600); err != nil {
				t.Fatal(err)
			}
			action, err := os.ReadFile(os.Args[index+1])
			if err != nil {
				t.Fatal(err)
			}
			result = map[string]string{"action": strings.TrimSpace(string(action))}
		case "$/cancelRequest":
			continue
		default:
			t.Fatalf("unexpected method %q", request.Method)
		}
		if err := out.Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result}); err != nil {
			t.Fatal(err)
		}
	}
}
