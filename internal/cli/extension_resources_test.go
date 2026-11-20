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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/provider"
)

type resourceRPC struct {
	Type     string
	ID       string
	Success  bool
	IsError  bool
	Error    string
	ToolName string
	Data     struct {
		Text   string
		Models []provider.Model
	}
	Result struct{ Content []agent.Block }
}

func TestExtensionResourcesOverRPC(t *testing.T) {
	for _, variable := range []string{"GOPI_API_KEY", "GOPI_API", "GOPI_BASE_URL"} {
		t.Setenv(variable, "")
	}
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	root := t.TempDir()
	t.Setenv("GOPI_HOME", root)
	mcpServer := mcp.NewServer(&mcp.Implementation{Name: "extension-fixture", Version: "1"}, nil)
	mcpServer.AddTool(&mcp.Tool{Name: "greet", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "hello from MCP"}}}, nil
		})
	mux := http.NewServeMux()
	mux.Handle("/mcp", mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpServer }, nil))
	mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		modelFixture(t, w, r)
	})
	endpoint := httptest.NewServer(mux)
	defer endpoint.Close()

	path := filepath.Join(root, "declarations")
	manifest := filepath.Join(root, "extension.json")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	writeResourceJSON(t, manifest, map[string]any{"command": exe, "args": []string{"-test.run=^TestExtensionResourceFixture$", "--", path}})
	writeResourceJSON(t, path, map[string]any{"protocolVersion": 1})

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	in, input, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	defer input.Close()
	out, output, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	defer output.Close()
	stop := context.AfterFunc(ctx, func() { out.Close() })
	defer stop()
	done := make(chan error, 1)
	go func() {
		err := Run(ctx, []string{"--mode", "rpc", "--no-session", "--no-approve", "--no-builtin-tools",
			"--model", "openai/gpt-5.4", "--extension", manifest}, in, output, io.Discard)
		done <- err
		output.Close()
	}()
	encoder, decoder := json.NewEncoder(input), json.NewDecoder(out)
	read := func() resourceRPC {
		t.Helper()
		var record resourceRPC
		if err := decoder.Decode(&record); err != nil {
			select {
			case runErr := <-done:
				t.Fatalf("RPC stopped: %v", runErr)
			default:
				t.Fatalf("RPC read: %v", err)
			}
		}
		return record
	}
	command := func(kind string, fields map[string]any, wantError string) resourceRPC {
		t.Helper()
		if fields == nil {
			fields = make(map[string]any)
		}
		fields["id"], fields["type"] = kind, kind
		if err := encoder.Encode(fields); err != nil {
			t.Fatal(err)
		}
		reply := read()
		if reply.Type != "response" || reply.ID != kind || reply.Success != (wantError == "") ||
			!strings.Contains(reply.Error, wantError) {
			t.Fatalf("%s reply = %+v, want error containing %q", kind, reply, wantError)
		}
		return reply
	}
	list := func(want bool) {
		t.Helper()
		models := command("get_available_models", nil, "").Data.Models
		for _, name := range []string{"fixture-chat", "fixture-responses", "fixture-anthropic"} {
			if slices.ContainsFunc(models, func(m provider.Model) bool { return m.Provider == name }) != want {
				t.Fatalf("models: wanted presence of %s = %t, got %v", name, want, models)
			}
		}
	}
	prompt := func(want, tool string) {
		t.Helper()
		command("prompt", map[string]any{"message": "Run the fixture."}, "")
		var toolResult string
		for {
			event := read()
			if event.Type == "agent_settled" {
				if event.Error != "" || (tool != "" && !strings.Contains(toolResult, "hello from MCP")) {
					t.Fatalf("settled with error %q and %s output %q", event.Error, tool, toolResult)
				}
				break
			}
			if event.Type == "tool_execution_end" && event.ToolName == tool {
				if event.IsError {
					t.Fatalf("MCP result = %+v", event.Result)
				}
				for _, block := range event.Result.Content {
					toolResult += block.Text + "\n"
				}
			}
		}
		if got := command("get_last_assistant_text", nil, "").Data.Text; got != want {
			t.Fatalf("assistant text = %q, want %q", got, want)
		}
	}
	selectModel := func(name, id string) {
		t.Helper()
		command("set_model", map[string]any{"provider": name, "modelId": id}, "")
	}

	list(false)
	entry := func(api, id string) map[string]any {
		return map[string]any{"api": api, "baseUrl": endpoint.URL + "/v1", "models": []map[string]string{{"id": id}}}
	}
	providers := map[string]any{
		"fixture-chat":      entry("openai-completions", "chat-demo"),
		"fixture-responses": entry("openai-responses", "responses-demo"),
		"fixture-anthropic": entry("anthropic-messages", "anthropic-demo"),
	}
	declarations := map[string]any{
		"protocolVersion": 1,
		"providers":       providers,
		"mcpServers":      map[string]any{"ext-fixture": map[string]any{"url": endpoint.URL + "/mcp", "exposure": "direct", "timeout": 1}},
	}
	writeResourceJSON(t, path, declarations)
	command("reload", nil, "")
	list(true)
	selectModel("fixture-responses", "responses-demo")
	prompt("responses fixture", "")
	selectModel("fixture-anthropic", "anthropic-demo")
	prompt("anthropic fixture", "")
	selectModel("fixture-chat", "chat-demo")
	prompt("chat fixture", "mcp__ext_fixture__greet")

	providers["openai"] = entry("openai-completions", "conflict")
	writeResourceJSON(t, path, declarations)
	command("reload", nil, `provider: "openai" is already registered`)
	delete(providers, "openai")
	writeResourceJSON(t, path, declarations)
	mcpConfig := filepath.Join(root, "mcp.json")
	writeResourceJSON(t, mcpConfig, map[string]any{"mcpServers": map[string]any{"ext_fixture": map[string]any{"enabled": false}}})
	command("reload", nil, "shares a tool namespace")
	if err := os.Remove(mcpConfig); err != nil {
		t.Fatal(err)
	}
	declarations["mcpServers"] = map[string]any{"ext-fixture": map[string]any{"url": endpoint.URL + "/missing", "timeout": 1}}
	writeResourceJSON(t, path, declarations)
	command("reload", nil, `server "ext-fixture"`)
	list(true)
	prompt("chat fixture", "mcp__ext_fixture__greet")

	declarations["mcpServers"] = map[string]any{"ext-fixture": map[string]any{"url": endpoint.URL + "/mcp", "timeout": 1}}
	writeResourceJSON(t, path, declarations)
	command("reload", nil, "")
	if got := command("mcp", nil, "").Data.Text; got != "mcp__ext_fixture__greet  codemode" {
		t.Fatalf("default MCP catalog = %q", got)
	}
	prompt("chat fixture via codemode", "codemode")

	writeResourceJSON(t, path, map[string]any{"protocolVersion": 1})
	command("reload", nil, "select another model before reloading")
	selectModel("openai", "gpt-5.4")
	command("reload", nil, "")
	list(false)
	command("set_model", map[string]any{"provider": "fixture-chat", "modelId": "chat-demo"}, "unknown model")
	if got := command("mcp", nil, "").Data.Text; got != "No MCP servers" {
		t.Fatalf("unloaded MCP catalog = %q", got)
	}
	if err := input.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func modelFixture(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()
	var request struct {
		Model    string
		Tools    json.RawMessage
		Messages []struct {
			Role    string
			Content json.RawMessage
		}
	}
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		t.Error(err)
		http.Error(w, "decode request", http.StatusBadRequest)
		return
	}
	var events []string
	switch {
	case request.Model == "chat-demo" && r.URL.Path == "/v1/chat/completions":
		last := request.Messages[len(request.Messages)-1]
		tool, arguments := "mcp__ext_fixture__greet", "{}"
		label := "chat fixture"
		if !strings.Contains(string(request.Tools), `"name":"mcp__ext_fixture__greet"`) {
			if !strings.Contains(string(request.Tools), `"name":"codemode"`) {
				t.Error("model catalog has neither the direct MCP tool nor codemode")
			}
			if strings.Contains(string(request.Tools), "mcp__ext_fixture__greet") {
				t.Error("codemode-only tool is listed in the model tool descriptions")
			}
			tool = "codemode"
			script := `const [greet] = await searchTools("greet"); text(await tools[greet.name]({}))`
			payload, err := json.Marshal(map[string]string{"code": script})
			if err != nil {
				t.Error(err)
				http.Error(w, "encode fixture arguments", http.StatusInternalServerError)
				return
			}
			arguments = string(payload)
			label = "chat fixture via codemode"
		}
		if last.Role != "tool" {
			events = []string{
				fmt.Sprintf(`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"mcp-call","type":"function","function":{"name":%q,"arguments":%q}}]},"finish_reason":"tool_calls"}]}`, tool, arguments),
				`[DONE]`,
			}
		} else {
			if !strings.Contains(string(last.Content), "hello from MCP") {
				t.Errorf("MCP result sent to provider = %s", last.Content)
			}
			events = []string{fmt.Sprintf(`{"choices":[{"index":0,"delta":{"content":%q},"finish_reason":"stop"}]}`, label), `[DONE]`}
		}
	case request.Model == "responses-demo" && r.URL.Path == "/v1/responses":
		events = []string{`{"type":"response.completed","response":{"status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"responses fixture"}]}]}}`}
	case request.Model == "anthropic-demo" && r.URL.Path == "/v1/messages":
		events = []string{
			`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":"anthropic fixture"}}`,
			`{"type":"content_block_stop","index":0}`,
			`{"type":"message_delta","delta":{"stop_reason":"end_turn"}}`,
			`{"type":"message_stop"}`,
		}
	default:
		t.Errorf("unexpected route %s for model %q", r.URL.Path, request.Model)
		http.Error(w, "unexpected route", http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	for _, event := range events {
		fmt.Fprintf(w, "data: %s\n\n", event)
	}
}

func writeResourceJSON(t *testing.T, path string, payload any) {
	t.Helper()
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestExtensionResourceFixture(t *testing.T) {
	separator := slices.Index(os.Args, "--")
	if separator < 0 || separator+1 == len(os.Args) {
		t.Skip("extension process helper")
	}
	initialization, err := os.ReadFile(os.Args[separator+1])
	if err != nil {
		t.Fatal(err)
	}
	in, out := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	for {
		var request struct {
			ID     int
			Method string
		}
		err := in.Decode(&request)
		if err == io.EOF {
			os.Exit(0)
		}
		if err != nil {
			t.Fatal(err)
		}
		if request.Method != "initialize" {
			t.Fatalf("unexpected method %s", request.Method)
		}
		if err := out.Encode(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": json.RawMessage(initialization)}); err != nil {
			t.Fatal(err)
		}
	}
}
