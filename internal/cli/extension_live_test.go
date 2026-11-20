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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
)

func TestLiveExtensionCatalogAcrossEngines(t *testing.T) {
	for _, key := range []string{"GOPI_API_KEY", "GOPI_API", "GOPI_BASE_URL"} {
		t.Setenv(key, "")
	}
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	t.Setenv("GOPI_OFFLINE", "")
	server := mcp.NewServer(&mcp.Implementation{Name: "live-catalog", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "greet", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "old MCP tool"}}}, nil
		})
	mux := http.NewServeMux()
	mux.Handle("/mcp", mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	handshakes := make(chan context.Context, 1)
	mux.HandleFunc("/stall", func(w http.ResponseWriter, r *http.Request) {
		var message struct{ Method string }
		if err := json.NewDecoder(r.Body).Decode(&message); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		if message.Method != "initialize" && message.Method != "server/discover" {
			// Accept the SDK's best-effort notifications/cancelled request.
			w.WriteHeader(http.StatusAccepted)
			return
		}
		select {
		case handshakes <- r.Context():
		case <-r.Context().Done():
		}
		<-r.Context().Done()
	})
	endpoint := httptest.NewServer(mux)
	defer endpoint.Close()
	defer endpoint.CloseClientConnections()
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			root := t.TempDir()
			t.Setenv("GOPI_HOME", filepath.Join(root, "home"))
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			manifest := filepath.Join(root, "fixture.json")
			writeResourceJSON(t, manifest, map[string]any{"command": exe, "args": []string{"-test.run=^TestLiveExtensionFixture$", "--", "live-extension", endpoint.URL}})
			for name, content := range map[string]string{
				"old-prompt.md":  "Old prompt.\n",
				"new-prompt.md":  "New prompt.\n",
				"old-theme.json": `{"name":"old-theme","colors":{"accent":"#edeaff"}}`,
				"new-theme.json": `{"name":"new-theme","colors":{"accent":"#d5ffca"}}`,
				"old.md":         "---\nname: old-skill\ndescription: old skill\n---\nRead the old file.",
				"new.md":         "---\nname: new-skill\ndescription: new skill\n---\nRead the new file.",
			} {
				if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0600); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			in, input := extensionTestPipe(t)
			out, output := extensionTestPipe(t)
			stop := context.AfterFunc(ctx, func() { out.Close() })
			defer stop()
			done := make(chan error, 1)
			go func() {
				defer output.Close()
				done <- Run(ctx, []string{"--mode", "rpc", "--engine", engine, "--no-session", "--no-approve",
					"--no-builtin-tools", "--extension", manifest, "--model", "virtual-demo",
					"--demo-label", "explicit", "--demo-enabled=false"}, in, output, io.Discard)
			}()
			encoder, decoder := json.NewEncoder(input), json.NewDecoder(out)
			send := func(id, kind, message string) {
				t.Helper()
				if err := encoder.Encode(map[string]string{"id": id, "type": kind, "message": message}); err != nil {
					t.Fatal(err)
				}
			}
			type record struct {
				Type, ID, Error  string
				Success, Aborted bool
				Data             struct {
					Text     string
					Models   []provider.Model
					Commands []struct{ Name string }
				}
				AssistantMessageEvent struct{ Delta string }
			}
			wait := func(match func(record) bool) record {
				t.Helper()
				for {
					var got record
					if err := decoder.Decode(&got); err != nil {
						select {
						case runErr := <-done:
							t.Fatalf("CLI exited: %v", runErr)
						default:
							t.Fatalf("RPC read: %v", err)
						}
					}
					if match(got) {
						return got
					}
				}
			}
			respond := func(id, wantErr string) record {
				t.Helper()
				got := wait(func(r record) bool { return r.Type == "response" && r.ID == id })
				if got.Success != (wantErr == "") || !strings.Contains(got.Error, wantErr) {
					t.Fatalf("%s reply = %+v, want error %q", id, got, wantErr)
				}
				return got
			}
			command := func(id, kind, message, wantErr string) record {
				t.Helper()
				send(id, kind, message)
				return respond(id, wantErr)
			}
			commands := func(want, absent string) {
				t.Helper()
				var names []string
				for _, item := range command("commands", "get_commands", "", "").Data.Commands {
					names = append(names, item.Name)
				}
				if !slices.Contains(names, want) || slices.Contains(names, absent) {
					t.Fatalf("commands %v, want %q and omit %q", names, want, absent)
				}
			}
			models := func(wantExtra bool) {
				t.Helper()
				models := command("models", "get_available_models", "", "").Data.Models
				hasExtra := slices.ContainsFunc(models, func(m provider.Model) bool { return m.Provider == "virtual" && m.ID == "extra" })
				if hasExtra != wantExtra {
					t.Fatalf("extra model present = %t, want %t", hasExtra, wantExtra)
				}
			}
			settled := func(wantError string, aborted bool) {
				t.Helper()
				got := wait(func(r record) bool { return r.Type == "agent_settled" })
				if got.Aborted != aborted || (got.Error == "") != (wantError == "") || !strings.Contains(got.Error, wantError) {
					t.Fatalf("settled = %+v, want error %q, aborted %t", got, wantError, aborted)
				}
			}
			delta := func(text string) {
				t.Helper()
				wait(func(r record) bool { return r.Type == "message_update" && r.AssistantMessageEvent.Delta == text })
			}

			models(false)
			commands("skill:old-skill", "skill:new-skill")
			commands("old-prompt", "new-prompt")
			if got := command("themes", "prompt", "/theme", "").Data.Text; !strings.Contains(got, "old-theme") {
				t.Fatalf("startup theme list: %q", got)
			}
			command("held", "prompt", "hold", "")
			delta("old stream")
			command("conflict", "prompt", "/publish conflict", "already registered")
			models(false)
			command("broken", "prompt", "/publish broken", `server "new"`)
			commands("old-prompt", "new-prompt")
			if got := command("mcp-before", "mcp", "", "").Data.Text; got != "mcp__old__greet  direct" {
				t.Fatalf("MCP catalog after rollback: %q", got)
			}
			if got := command("mcp-event", "prompt", "/mcp-event", "").Data.Text; got != "" {
				t.Fatalf("failed update fired MCP hook: %q", got)
			}
			command("publish", "prompt", "/publish", "")
			if got := command("mcp-event", "prompt", "/mcp-event", "").Data.Text; got != "new" {
				t.Fatalf("MCP hook after publication: %q", got)
			}
			models(true)
			commands("skill:new-skill", "skill:old-skill")
			commands("new-prompt", "old-prompt")
			if got := command("themes", "prompt", "/theme", "").Data.Text; !strings.Contains(got, "new-theme") || strings.Contains(got, "old-theme") {
				t.Fatalf("published theme list: %q", got)
			}
			if got := command("mcp-after", "mcp", "", "").Data.Text; got != "mcp__new__greet  direct" {
				t.Fatalf("published MCP catalog: %q", got)
			}
			send("release", "prompt", "/release")
			// The command ACK and prompt settlement can arrive in either order.
			var released, finished bool
			for !released || !finished {
				got := wait(func(r record) bool { return r.ID == "release" || r.Type == "agent_settled" })
				switch got.Type {
				case "response":
					if !got.Success {
						t.Fatalf("release: %+v", got)
					}
					released = true
				case "agent_settled":
					if got.Error != "" {
						t.Fatalf("settle: %+v", got)
					}
					finished = true
				}
			}
			if got := command("answer", "get_last_assistant_text", "", "").Data.Text; got != "revision 3 received old tools" {
				t.Fatalf("after draining old tool: %q", got)
			}
			command("remove", "prompt", "/publish remove", "select another model")
			models(true)
			command("fail", "prompt", "fail", "")
			settled("fixture model failure", false)
			command("cancel-me", "prompt", "wait", "")
			delta("cancel stream")
			send("abort", "abort", "")
			var aborted, acknowledged bool
			for !aborted || !acknowledged {
				got := wait(func(r record) bool { return r.ID == "abort" || r.Type == "agent_settled" })
				aborted = aborted || (got.Type == "agent_settled" && got.Aborted)
				acknowledged = acknowledged || (got.ID == "abort" && got.Success)
			}
			if got := command("cancelled", "prompt", "/was-cancelled", "").Data.Text; got != "true" {
				t.Fatalf("process got cancel request = %q", got)
			}
			send("stall", "prompt", "/publish stall")
			var handshake context.Context
			select {
			case handshake = <-handshakes:
			case <-ctx.Done():
				t.Fatal("extension update did not reach the MCP handshake")
			}
			if err := input.Close(); err != nil {
				t.Fatal(err)
			}
			// An accepted command still writes its cancellation response.
			go func() { _, _ = io.Copy(io.Discard, out) }()
			shutdown, stopShutdown := context.WithTimeout(ctx, 5*time.Second)
			defer stopShutdown()
			select {
			case <-handshake.Done():
			case <-shutdown.Done():
				t.Fatal("RPC EOF did not cancel the MCP handshake")
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-shutdown.Done():
				t.Fatal("RPC did not exit after cancelling the MCP handshake")
			}
		})
	}
}

func extensionTestPipe(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reader.Close(); writer.Close() })
	return reader, writer
}

func TestLiveExtensionFixture(t *testing.T) {
	fixture := slices.Index(os.Args, "live-extension")
	if fixture == -1 {
		t.Skip("extension process helper")
	}
	endpoint := os.Args[fixture+1]
	in, out := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	send := func(fields map[string]any) {
		fields["jsonrpc"] = "2.0"
		if err := out.Encode(fields); err != nil {
			t.Fatal(err)
		}
	}
	result := func(id uint64, value any) { send(map[string]any{"id": id, "result": value}) }
	modelResult := func(id uint64, reason string, content ...agent.Block) {
		result(id, map[string]any{"stopReason": reason, "content": content})
	}
	delta := func(id uint64, text string) {
		send(map[string]any{"method": "model/delta", "params": map[string]any{"id": id, "block": agent.Block{Type: "text", Text: text}}})
	}
	declarations := func(next bool) map[string]any {
		callback, name, server := "original", "old_tool", "old"
		models := []map[string]any{{"id": "demo", "aliases": []string{"virtual-demo"}}}
		if next {
			callback, name, server = "replacement", "next_tool", "new"
			models = append(models, map[string]any{"id": "extra"})
		}
		return map[string]any{
			"providers":  map[string]any{"virtual": map[string]any{"stream": callback, "models": models}},
			"mcpServers": map[string]any{server: map[string]any{"url": endpoint + "/mcp", "exposure": "direct", "timeout": 1}},
			"tools":      []agent.ToolSpec{{Name: name}},
			"commands":   []map[string]string{{"name": "publish"}, {"name": "release"}, {"name": "was-cancelled"}, {"name": "mcp-event"}},
		}
	}
	var revision, held, waiting uint64
	var haveFlags bool
	cancelled := false
	var mcpEvent string
	pending := make(map[uint64]uint64)
	for {
		var request struct {
			ID     uint64
			Method string
			Error  any
			Params struct {
				ID, ResourceRevision         uint64
				Callback, Name, Args, System string
				Messages                     []agent.Message
				Tools                        []agent.ToolSpec
				Servers                      []string
				Values                       map[string]any
			}
		}
		if err := in.Decode(&request); err != nil {
			if err == io.EOF {
				os.Exit(0)
			}
			t.Fatal(err)
		}
		flags, id := request.Params, request.ID
		switch request.Method {
		case "initialize":
			initial := declarations(false)
			initial["protocolVersion"], initial["hooks"] = 1, []string{"resources_discover", "mcp_servers_change"}
			initial["flags"] = []map[string]any{
				{"name": "demo-label", "type": "string", "default": "fallback"},
				{"name": "demo-enabled", "type": "boolean", "default": true},
				{"name": "demo-default", "type": "bool"},
			}
			result(id, initial)
		case "flags/set":
			if flags.Values["demo-label"] != "explicit" || flags.Values["demo-enabled"] != false || flags.Values["demo-default"] != false {
				t.Fatalf("invocation values: %v", flags.Values)
			}
			haveFlags = true
			result(id, struct{}{})
		case "hook/resources_discover":
			if !haveFlags {
				t.Fatal("discovery began before flag values arrived")
			}
			result(id, map[string]any{"skillPaths": []string{"old.md"}, "promptPaths": []string{"old-prompt.md"}, "themePaths": []string{"old-theme.json"}})
		case "hook/mcp_servers_change":
			mcpEvent = strings.Join(flags.Servers, ",")
		case "command/run":
			switch flags.Name {
			case "publish":
				revision++
				update := declarations(true)
				update["skillPaths"] = []string{"new.md"}
				update["promptPaths"] = []string{"new-prompt.md"}
				update["themePaths"] = []string{"new-theme.json"}
				switch flags.Args {
				case "conflict":
					update["providers"].(map[string]any)["openai"] = map[string]any{"stream": "colliding", "models": []map[string]string{{"id": "bad"}}}
				case "broken":
					update["mcpServers"] = map[string]any{"new": map[string]any{"url": endpoint + "/missing", "timeout": 1}}
				case "stall":
					update["mcpServers"] = map[string]any{"new": map[string]any{"url": endpoint + "/stall", "timeout": 60}}
				case "remove":
					delete(update, "providers")
				}
				pending[revision] = id
				send(map[string]any{"id": revision, "method": "resources/update", "params": update})
			case "release":
				modelResult(held, "tool_use",
					agent.Block{Type: "tool_call", ID: "old-mcp", Name: "mcp__old__greet", Arguments: json.RawMessage("{}")},
					agent.Block{Type: "tool_call", ID: "old-call", Name: "old_tool", Arguments: json.RawMessage("{}")})
				result(id, map[string]string{"text": "released"})
			case "mcp-event":
				result(id, map[string]string{"text": mcpEvent})
			case "was-cancelled":
				text := "false"
				if cancelled {
					text = "true"
				}
				result(id, map[string]string{"text": text})
			}
		case "":
			if request.Error != nil {
				send(map[string]any{"id": pending[id], "error": request.Error})
			} else {
				result(pending[id], map[string]string{"text": "published"})
			}
			delete(pending, id)
		case "model/stream":
			last := flags.Messages[len(flags.Messages)-1]
			switch last.Content[0].Text {
			case "hold":
				if flags.Callback != "original" || flags.ResourceRevision != 0 || !strings.Contains(flags.System, "old skill") {
					t.Fatal("held request lost original catalog")
				}
				held = id
				delta(id, "old stream")
			case "old tool":
				if flags.Callback != "replacement" || flags.ResourceRevision != 3 || !strings.Contains(flags.System, "new skill") ||
					!slices.ContainsFunc(flags.Tools, func(tool agent.ToolSpec) bool { return tool.Name == "next_tool" }) {
					t.Fatal("next request did not receive the published catalog")
				}
				previous := flags.Messages[len(flags.Messages)-2]
				if previous.ToolCallID != "old-mcp" || previous.IsError || !strings.Contains(previous.Content[0].Text, "old MCP tool") {
					t.Fatal("in-flight request lost its old MCP connection")
				}
				modelResult(id, "stop", agent.Block{Type: "text", Text: "revision " + strconv.FormatUint(flags.ResourceRevision, 10) + " received old tools"})
			case "fail":
				send(map[string]any{"id": id, "error": map[string]any{"code": -32000, "message": "fixture model failure"}})
			case "wait":
				waiting = id
				delta(id, "cancel stream")
			default:
				t.Fatal("unexpected model input")
			}
		case "tool/call":
			if flags.Name != "old_tool" || flags.ResourceRevision != 0 {
				t.Fatal("in-flight request did not use the old tool registration")
			}
			result(id, map[string]any{"content": []agent.Block{{Type: "text", Text: "old tool"}}})
		case "$/cancelRequest":
			if flags.ID == waiting {
				cancelled = true
				// A late reply belongs only to the canceled request.
				modelResult(waiting, "stop", agent.Block{Type: "text", Text: "late"})
			}
		default:
			t.Fatalf("unexpected method %q", request.Method)
		}
	}
}
