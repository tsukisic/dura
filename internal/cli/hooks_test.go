package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

type hookTestProvider func(context.Context, agent.Request) (agent.Reply, error)

func (p hookTestProvider) Stream(ctx context.Context, r agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	return p(ctx, r)
}

func hookToolReply(tool string, args json.RawMessage) agent.Reply {
	return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
		Type: "tool_call", ID: "hook-call", Name: tool, Arguments: args,
	}}}
}

func hookTextReply() agent.Reply {
	return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "done"}}}
}

func configureHookFixture(t *testing.T) (root, manifest, transcript string) {
	t.Helper()
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	root = t.TempDir()
	return root, filepath.Join(root, "hooks.json"), filepath.Join(root, "calls.log")
}

func writeHookManifest(t *testing.T, file, log, version string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(map[string]any{
		"command": exe, "args": []string{"-test.run=^TestCLIHookFixture$", "--", log, version},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func openHookWorkspace(t *testing.T, root, manifest, path, engine string, provider agent.Provider, tools string) (*workspace.Workspace, *toolHost) {
	t.Helper()
	w, err := workspace.Open(t.Context(), path, engine, session.Config{Model: "test", Provider: provider})
	if err != nil {
		t.Fatal(err)
	}
	commands := &commandSet{session: w}
	updateCtx, stopUpdates := context.WithCancel(t.Context())
	host := &toolHost{
		cwd: root, home: root, provider: provider, target: w, commands: commands, stderr: io.Discard,
		updateCtx: updateCtx, stopUpdates: stopUpdates,
		options: options{
			resourceOptions: resourceOptions{extensions: []string{manifest}, noBuiltins: true},
			tools:           tools, toolsExplicit: true, noMCP: true,
		},
	}
	t.Cleanup(func() {
		if err := errors.Join(w.Close(), host.close()); err != nil {
			t.Error(err)
		}
	})
	if err := host.reload(t.Context()); err != nil {
		t.Fatal(err)
	}
	return w, host
}

func readHookCalls(t *testing.T, log string) []string {
	t.Helper()
	data, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Fields(string(data))
}

func TestCLIHookGenerationReopensDurableWorkspace(t *testing.T) {
	t.Run("same", func(t *testing.T) { testCLIHookRecovery(t, false) })
	t.Run("changed", func(t *testing.T) { testCLIHookRecovery(t, true) })
}

func testCLIHookRecovery(t *testing.T, changeVersion bool) {
	root, manifest, log := configureHookFixture(t)
	writeHookManifest(t, manifest, log, "v1")
	path := filepath.Join(root, "session.sqlite")
	provider := hookTestProvider(func(_ context.Context, r agent.Request) (agent.Reply, error) {
		last := r.Messages[len(r.Messages)-1]
		if last.Role == "tool" {
			return hookTextReply(), nil
		}
		if r.System != "v1" || last.Content[0].Text != "v1:request" {
			return agent.Reply{}, errors.New("first request missed its input or request hook")
		}
		return hookToolReply("probe", nil), nil
	})
	w, host := openHookWorkspace(t, root, manifest, path, "durable", provider, "probe")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	detach := w.Subscribe(func(event agent.Event) {
		if event.Type == agent.EventMessageEnd && event.Message.Role == "assistant" {
			cancel()
		}
	})
	if err := w.Prompt(ctx, "request"); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted prompt = %v", err)
	}
	detach()
	if err := errors.Join(w.Close(), host.close()); err != nil {
		t.Fatal(err)
	}
	if changeVersion {
		writeHookManifest(t, manifest, log, "v2")
	}
	w, host = openHookWorkspace(t, root, manifest, path, "durable", provider, "probe")
	if !w.HasPending() {
		t.Fatal("reopen lost pending tool")
	}
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	detach = w.Subscribe(func(event agent.Event) {
		if event.Type == agent.EventMessageEnd && event.Message.Role == "tool" {
			cancel()
		}
	})
	if err := w.Resume(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted resume = %v", err)
	}
	detach()
	if err := errors.Join(w.Close(), host.close()); err != nil {
		t.Fatal(err)
	}
	w, _ = openHookWorkspace(t, root, manifest, path, "durable", provider, "probe")
	if err := w.Resume(t.Context()); err != nil {
		t.Fatal(err)
	}
	messages := w.Messages()
	if len(messages) != 4 {
		t.Fatalf("restored messages = %+v", messages)
	}
	msg := messages[2]
	calls := readHookCalls(t, log)
	if changeVersion {
		if !msg.IsError || !strings.Contains(msg.Content[0].Text, "unavailable") ||
			slices.Contains(calls, "v2:gate:probe") || slices.Contains(calls, "v1:execute:probe") {
			t.Fatalf("changed hook generation dispatched a tool: message=%+v calls=%v", msg, calls)
		}
	} else {
		if msg.IsError || msg.Content[0].Text != "v1:result:probe" {
			t.Fatalf("tool result = %+v", msg)
		}
		for _, call := range []string{"v1:input", "v1:gate:probe", "v1:execute:probe", "v1:result:probe"} {
			got := 0
			for _, recorded := range calls {
				if recorded == call {
					got++
				}
			}
			if got != 1 {
				t.Fatalf("%s called %d times: %v", call, got, calls)
			}
		}
	}
}

func TestCLIHookReloadKeepsCodemodeOnPinnedGeneration(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			root, manifest, log := configureHookFixture(t)
			writeHookManifest(t, manifest, log, "old")
			started, release := make(chan struct{}), make(chan struct{})
			var systems []string
			provider := hookTestProvider(func(ctx context.Context, r agent.Request) (agent.Reply, error) {
				systems = append(systems, r.System)
				if len(r.Messages) == 1 {
					close(started)
					select {
					case <-release:
					case <-ctx.Done():
						return agent.Reply{}, ctx.Err()
					}
					raw, _ := json.Marshal(map[string]string{"code": `
try {
    await tools.probe({deny: true});
} catch (error) {
    return await tools.probe({});
}
return "expected gate denial";
`})
					return hookToolReply("codemode", raw), nil
				}
				return hookTextReply(), nil
			})
			w, host := openHookWorkspace(t, root, manifest, filepath.Join(root, "session"), engine, provider, "probe,codemode")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- w.Prompt(ctx, "run") }()
			select {
			case <-started:
			case err := <-done:
				t.Fatalf("prompt ended before model request: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			writeHookManifest(t, manifest, log, "new")
			if err := host.reload(t.Context()); err != nil {
				t.Fatal(err)
			}
			close(release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			host.retired.Wait()
			calls := readHookCalls(t, log)
			if !slices.Equal(systems, []string{"old", "new"}) {
				t.Fatalf("provider generations = %v", systems)
			}
			for _, call := range []string{"old:gate:codemode", "old:gate:probe", "old:execute:probe", "old:result:probe", "old:result:codemode", "old:closed"} {
				if !slices.Contains(calls, call) {
					t.Fatalf("missing %s in %v, messages: %+v", call, calls, w.Messages())
				}
			}
			if !slices.Contains(calls, "old:denied:probe") || strings.Count(strings.Join(calls, "\n"), "old:execute:probe") != 1 {
				t.Fatalf("gate did not prevent nested execution: %v", calls)
			}
			if slices.Index(calls, "old:closed") < slices.Index(calls, "old:result:codemode") {
				t.Fatalf("old extension closed before script settled: %v", calls)
			}
		})
	}
}

func TestCLIHookFixture(t *testing.T) {
	index := slices.Index(os.Args, "--")
	if index == -1 || index+2 >= len(os.Args) {
		return
	}
	log, version := os.Args[index+1], os.Args[index+2]
	notify := func(event string) {
		file, err := os.OpenFile(log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			os.Exit(2)
		}
		if _, err := file.WriteString(version + ":" + event + "\n"); err != nil {
			os.Exit(2)
		}
		if file.Close() != nil {
			os.Exit(2)
		}
	}
	in, out := bufio.NewScanner(os.Stdin), json.NewEncoder(os.Stdout)
	for in.Scan() {
		var request struct {
			ID     uint64          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if json.Unmarshal(in.Bytes(), &request) != nil {
			os.Exit(2)
		}
		var result any
		switch request.Method {
		case "initialize":
			result = map[string]any{
				"protocolVersion": 1, "hookVersion": version,
				"hooks": []string{"before_request", "input", "tool_call", "tool_result"},
				"tools": []agent.ToolSpec{{Name: "probe"}},
			}
		case "hook/input":
			var params struct{ Message agent.Message }
			if json.Unmarshal(request.Params, &params) != nil {
				os.Exit(2)
			}
			params.Message.Content[0].Text = version + ":" + params.Message.Content[0].Text
			notify("input")
			result = params
		case "hook/before_request":
			notify("request")
			result = map[string]string{"system": version}
		case "hook/tool_call":
			var params extensions.ToolCall
			if json.Unmarshal(request.Params, &params) != nil || (params.Name == "codemode" && params.ID == "") {
				os.Exit(2)
			}
			notify("gate:" + params.Name)
			var args struct{ Deny bool }
			if json.Unmarshal(params.Arguments, &args) != nil {
				os.Exit(2)
			}
			if args.Deny {
				notify("denied:" + params.Name)
				result = map[string]string{"deny": "blocked by fixture"}
			} else {
				result = struct{}{}
			}
		case "tool/call":
			notify("execute:probe")
			result = map[string]any{"content": []agent.Block{{Type: "text", Text: "raw"}}}
		case "hook/tool_result":
			var params extensions.ToolResult
			if json.Unmarshal(request.Params, &params) != nil {
				os.Exit(2)
			}
			notify("result:" + params.Name)
			result = map[string]any{"content": []agent.Block{{Type: "text", Text: version + ":result:" + params.Name}}}
		default:
			continue
		}
		if out.Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": result}) != nil {
			os.Exit(2)
		}
	}
	notify("closed")
	os.Exit(0)
}
