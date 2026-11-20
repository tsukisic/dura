package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const mcpWirePNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aWioAAAAASUVORK5CYII="

func mcpWireLongText() string {
	return "long start\n" + strings.Repeat("界", 4000) + "\nsecret middle\n" + strings.Repeat("好", 4000) + "\nlong end\n"
}

func TestMCPWireStdioFixture(t *testing.T) {
	if os.Getenv("GOPI_MCP_WIRE_STDIO") != "1" {
		t.Skip("stdio subprocess fixture")
	}
	png, err := base64.StdEncoding.DecodeString(mcpWirePNG)
	if err != nil {
		t.Fatal(err)
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "wire-fixture", Version: "1"}, nil)
	for _, kind := range []string{"success", "failure", "unavailable"} {
		server.AddTool(&mcp.Tool{
			Name: kind, Description: "Fixture " + kind,
			InputSchema:  json.RawMessage(`{"type":"object","properties":{"marker":{"type":"string","description":"equinox"}}}`),
			OutputSchema: json.RawMessage(`{"type":"object","properties":{"status":{"type":"string"},"count":{"$ref":"#/$defs/Quantity"}},"required":["status","count"],"$defs":{"Quantity":{"type":"integer"}}}`),
		}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if kind == "unavailable" {
				return nil, errors.New("fixture protocol error")
			}
			detail := "detail"
			if kind == "failure" {
				detail = mcpWireLongText()
			}
			return &mcp.CallToolResult{
				Meta: mcp.Meta{"fixture": kind},
				Content: []mcp.Content{
					&mcp.TextContent{Text: kind},
					&mcp.ImageContent{MIMEType: "image/png", Data: png},
					&mcp.TextContent{Text: detail},
				},
				StructuredContent: map[string]any{"status": kind, "count": 42},
				IsError:           kind == "failure",
			}, nil
		})
	}
	if err := server.Run(t.Context(), &mcp.StdioTransport{}); err != nil {
		t.Fatal(err)
	}
}

func TestCLICodemodeResponsesWireAndMCP(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "gopi")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binary, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v\n%s", err, output)
	}

	fixture, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	const script = `// @options: {"max_output_tokens": 128}
const found = await searchTools("equinox failure", {namespace: "fixture", limit: 1});
const declaration = await describeTool("mcp__fixture__failure");
if (found[0]?.name !== "mcp__fixture__failure" || found[0].description !== declaration ||
    !declaration.includes("mcp__fixture__failure(args: { marker?: string; })") ||
    !declaration.includes("structuredContent?: { count: number; status: string; }") ||
    !declaration.includes("isError?: boolean") ||
    !ALL_TOOLS.some(tool => tool.description === declaration) ||
    (await searchTools("failure", {namespace: "missing"})).length ||
    await describeTool("missing") !== undefined) {
  throw new Error("MCP discovery mismatch: " + declaration);
}
const [ok, failed, unavailable] = await Promise.allSettled([
  tools.mcp__fixture__success({}),
  tools.mcp__fixture__failure({}),
  tools.mcp__fixture__unavailable({}),
]);
if (ok.status !== "fulfilled" || failed.status !== "fulfilled" || unavailable.status !== "rejected") {
  throw new Error("MCP settlement mismatch: " + [ok.status, failed.status, unavailable.status]);
}
const longText = failed.value.content[2].text;
return [ok.value.content[0].text, ok.value.content[1].data === "` + mcpWirePNG + `" && failed.value.content[1].data === ok.value.content[1].data, ok.value.structuredContent.count,
        !("_meta" in ok.value) && !("_meta" in failed.value), failed.value.isError, failed.value.structuredContent.status,
        longText === "long start\n" + "界".repeat(4000) + "\nsecret middle\n" + "好".repeat(4000) + "\nlong end\n"];`
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/responses", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Model string
			Tools []map[string]any
			Input []map[string]any
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode Responses request: %v", err)
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		native := request.Model == "native"
		direct := request.Model == "direct"
		wantType := "function"
		if native {
			wantType = "custom"
		}
		wantTool := "codemode"
		if direct {
			wantTool = "mcp__fixture__failure"
		}
		if len(request.Tools) != 1 || request.Tools[0]["name"] != wantTool || request.Tools[0]["type"] != wantType {
			t.Errorf("tool declarations = %v, expected a %s %s tool", request.Tools, wantType, wantTool)
			http.Error(w, "unexpected declaration", http.StatusBadRequest)
			return
		}
		tool := request.Tools[0]
		if native {
			format, _ := tool["format"].(map[string]any)
			definition, _ := format["definition"].(string)
			if format["type"] != "grammar" || format["syntax"] != "lark" ||
				!strings.Contains(definition, "OPTIONS_LINE NEWLINE SOURCE") || tool["parameters"] != nil {
				t.Errorf("native grammar = %v", tool)
			}
		} else if !direct {
			parameters, _ := tool["parameters"].(map[string]any)
			property, _ := parameters["properties"].(map[string]any)
			if property["code"] == nil || property["timeout_ms"] == nil || tool["format"] != nil {
				t.Errorf("legacy tool declaration = %v", tool)
			}
		}
		if !direct {
			description, _ := tool["description"].(string)
			if strings.Contains(description, "mcp__fixture__") {
				t.Errorf("codemode-only MCP tool was inlined: %s", description)
			}
		}

		w.Header().Set("Content-Type", "text/event-stream")
		emit := func(event string, fields map[string]any) {
			fields["type"] = event
			encoded, _ := json.Marshal(fields)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, encoded)
		}
		last := request.Input[len(request.Input)-1]
		if last["role"] == "user" {
			if native {
				item := map[string]any{"type": "custom_tool_call", "id": "ctc_fixture",
					"call_id": "call_fixture", "name": "codemode", "status": "in_progress", "input": ""}
				emit("response.output_item.added", map[string]any{"output_index": 0, "item": item})
				middle := len(script) / 2
				emit("response.custom_tool_call_input.delta", map[string]any{"output_index": 0, "delta": script[:middle]})
				emit("response.custom_tool_call_input.delta", map[string]any{"output_index": 0, "delta": script[middle:]})
				emit("response.custom_tool_call_input.done", map[string]any{"output_index": 0, "input": script})
				item["input"], item["status"] = script, "completed"
				emit("response.output_item.done", map[string]any{"output_index": 0, "item": item})
				emit("response.completed", map[string]any{"response": map[string]any{"status": "completed"}})
			} else {
				args := json.RawMessage("{}")
				if !direct {
					args, _ = json.Marshal(map[string]any{"code": script, "timeout_ms": 10_000})
				}
				emit("response.completed", map[string]any{"response": map[string]any{"status": "completed", "output": []any{
					map[string]any{"type": "function_call", "id": "fc_fixture", "call_id": "call_fixture", "name": wantTool, "arguments": string(args)},
				}}})
			}
			return
		}
		call := request.Input[len(request.Input)-2]
		callType, outputType, itemID := "function_call", "function_call_output", "fc_fixture"
		if native {
			callType, outputType, itemID = "custom_tool_call", "custom_tool_call_output", "ctc_fixture"
			if call["input"] != script || call["arguments"] != nil {
				t.Errorf("native replay = %v", call)
			}
		} else if !direct {
			var args struct {
				Code    string
				Timeout int `json:"timeout_ms"`
			}
			encoded, _ := call["arguments"].(string)
			if err := json.Unmarshal([]byte(encoded), &args); err != nil || args.Code != script || args.Timeout != 10_000 {
				t.Errorf("legacy replay = %v", call)
			}
		}
		if call["type"] != callType || call["id"] != itemID || last["type"] != outputType ||
			call["call_id"] != "call_fixture" || last["call_id"] != call["call_id"] {
			t.Errorf("Responses replay %v, output %v", call, last)
		}
		if direct {
			checkMCPDirectWireOutput(t, last["output"])
		} else if output, _ := last["output"].(string); !strings.Contains(output, `["success",true,42,true,true,"failure",true]`) {
			t.Errorf("Codemode output = %q", output)
		}
		emit("response.completed", map[string]any{"response": map[string]any{"status": "completed", "output": []any{
			map[string]any{"type": "message", "content": []any{map[string]any{"type": "output_text", "text": "wire verified"}}},
		}}})
	})
	endpoint := httptest.NewServer(mux)
	defer endpoint.Close()

	for _, engine := range []string{"session", "durable"} {
		for _, mode := range []string{"native", "legacy", "direct"} {
			t.Run(engine+"/"+mode, func(t *testing.T) {
				project, agentHome := t.TempDir(), t.TempDir()
				exposure, tool := "codemode", "codemode"
				overrides := map[string]string{}
				if mode == "direct" {
					exposure, tool = "direct", "mcp__fixture__failure"
					overrides = map[string]string{"success": "hidden", "unavailable": "hidden"}
				}
				config, err := json.Marshal(map[string]any{"mcpServers": map[string]any{"fixture": map[string]any{
					"command": fixture, "args": []string{"-test.run=^TestMCPWireStdioFixture$"},
					// Let a race-instrumented fixture exit within the stdio close grace period.
					"env": map[string]string{"GOPI_MCP_WIRE_STDIO": "1", "GORACE": "atexit_sleep_ms=0"}, "exposure": exposure,
					"toolExposure": overrides,
				}}})
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(agentHome, "mcp.json"), config, 0600); err != nil {
					t.Fatal(err)
				}
				args := []string{"--engine", engine, "--no-extensions", "--extension", "builtin:mcp",
					"--no-session", "--no-approve", "--tools", tool, "--print"}
				if engine == "durable" && mode == "native" {
					config := fmt.Sprintf(`{"providers":{"fixture":{"api":"openai-responses","baseUrl":%q,"models":[{"id":"native","supportsOpenAIGrammarTools":true}]}}}`, endpoint.URL+"/v1")
					if err := os.WriteFile(filepath.Join(agentHome, "models.json"), []byte(config), 0600); err != nil {
						t.Fatal(err)
					}
					args = append(args, "--model", "fixture/native")
				} else {
					args = append(args, "--api", "openai-responses", "--base-url", endpoint.URL+"/v1", "--model", mode)
					if mode == "native" {
						args = append(args, "--openai-grammar-tools")
					}
				}
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, binary, append(args, "exercise wire fixture")...)
				cmd.Dir = project
				cmd.Env = append(cliEnvironment(agentHome), "GOPI_API_KEY=", "GOPI_API=", "GOPI_BASE_URL=", "GOPI_OFFLINE=", "TMPDIR="+t.TempDir())
				output, err := cmd.CombinedOutput()
				if err != nil || strings.TrimSpace(string(output)) != "wire verified" {
					t.Fatalf("CLI output %q, error %v", output, err)
				}
			})
		}
	}
}

func checkMCPDirectWireOutput(t *testing.T, output any) {
	t.Helper()
	parts, _ := output.([]any)
	if len(parts) != 3 {
		t.Errorf("expected error, text and image parts, got %T with %d parts", output, len(parts))
		return
	}
	marker, _ := parts[0].(map[string]any)
	text, _ := parts[1].(map[string]any)
	image, _ := parts[2].(map[string]any)
	preview, _ := text["text"].(string)
	if marker["text"] != "Error:" || image["image_url"] != "data:image/png;base64,"+mcpWirePNG ||
		!strings.Contains(preview, "failure\nlong start\n") || !strings.Contains(preview, "\nlong end\n") ||
		!strings.Contains(preview, "chars truncated") || strings.Contains(preview, "secret middle") ||
		len(preview) >= len(mcpWireLongText()) || strings.ContainsRune(preview, '�') {
		t.Errorf("direct result did not preserve the error, UTF-8 preview and image")
	}
	_, link, _ := strings.Cut(preview, "[Full output: ")
	path, _, _ := strings.Cut(link, " (read it with offset/limit)]")
	full, err := os.ReadFile(path)
	if err != nil || string(full) != "failure\n"+mcpWireLongText() {
		t.Errorf("full output file %q was unreadable or incomplete: %v", path, err)
	}
}
