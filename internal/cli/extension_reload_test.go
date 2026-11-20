package cli

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
)

func TestReloadKeepsActiveExtensionDialogAndTurn(t *testing.T) {
	for _, key := range []string{"GOPI_API_KEY", "GOPI_API", "GOPI_BASE_URL", "GOPI_OFFLINE"} {
		t.Setenv(key, "")
	}
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			root := t.TempDir()
			t.Setenv("GOPI_HOME", filepath.Join(root, "home"))
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			manifest := filepath.Join(root, "extension.json")
			writeManifest := func(generation string) {
				t.Helper()
				writeResourceJSON(t, manifest, map[string]any{"command": exe, "args": []string{
					"-test.run=^TestReloadExtensionFixture$", "--", "reload-extension", filepath.Join(root, generation+".log"),
				}})
			}
			writeManifest("old")

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			in, input := extensionTestPipe(t)
			out, output := extensionTestPipe(t)
			stop := context.AfterFunc(ctx, func() { out.Close() })
			defer stop()
			done := make(chan error, 1)
			go func() {
				defer output.Close()
				done <- Run(ctx, []string{"--mode", "rpc", "--engine", engine, "--no-session", "--no-approve",
					"--no-builtin-tools", "--extension", manifest, "--model", "reload-fixture"}, in, output, io.Discard)
			}()

			encoder, decoder := json.NewEncoder(input), json.NewDecoder(out)
			send := func(record any) {
				t.Helper()
				if err := encoder.Encode(record); err != nil {
					t.Fatal(err)
				}
			}
			type record struct {
				Type, ID, Error string
				Method          sdk.UIMethod
				Success         bool
				Data            struct{ Text string }
			}
			wait := func(match func(record) bool) record {
				t.Helper()
				for {
					var current record
					if err := decoder.Decode(&current); err != nil {
						t.Fatal(err)
					}
					if match(current) {
						return current
					}
				}
			}
			send(map[string]string{"id": "run", "type": "prompt", "message": "confirm"})
			dialog := wait(func(r record) bool { return r.Type == sdk.UIRequestType && r.Method == sdk.UIConfirm })
			writeManifest("new")
			send(map[string]string{"id": "reload", "type": "prompt", "message": "/reload"})
			reloaded := wait(func(r record) bool { return r.Type == "response" && r.ID == "reload" })
			if !reloaded.Success {
				t.Fatalf("reload failed: %s", reloaded.Error)
			}

			confirmed := true
			send(sdk.UIResponse{Type: sdk.UIResponseType, ID: dialog.ID, Confirmed: &confirmed})
			if settled := wait(func(r record) bool { return r.Type == "agent_settled" }); settled.Error != "" {
				t.Fatalf("prompt settlement failed: %s", settled.Error)
			}
			send(map[string]string{"id": "last", "type": "get_last_assistant_text"})
			last := wait(func(r record) bool { return r.Type == "response" && r.ID == "last" })
			if !last.Success || last.Data.Text != "confirmed" {
				t.Fatalf("old tool result after reload: %+v", last)
			}
			if err := input.Close(); err != nil {
				t.Fatal(err)
			}
			// Leave stdout draining while Run closes both generations.
			if _, err := io.Copy(io.Discard, out); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			for _, generation := range []string{"old", "new"} {
				log, err := os.ReadFile(filepath.Join(root, generation+".log"))
				if err != nil {
					t.Fatal(err)
				}
				if got := strings.Fields(string(log)); !slices.Equal(got, []string{"turn_start", "turn_end"}) {
					t.Fatalf("%s generation events = %v", generation, got)
				}
			}
		})
	}
}

func TestReloadExtensionFixture(t *testing.T) {
	index := slices.Index(os.Args, "reload-extension")
	if index == -1 {
		t.Skip("extension process helper")
	}
	in, out := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	log, err := os.OpenFile(os.Args[index+1], os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	send := func(fields map[string]any) {
		fields["jsonrpc"] = "2.0"
		if err := out.Encode(fields); err != nil {
			t.Fatal(err)
		}
	}
	reply := func(id uint64, result any) { send(map[string]any{"id": id, "result": result}) }
	const dialogID = 1000
	var toolCall uint64
	for {
		var message struct {
			ID     uint64
			Method string
			Result sdk.UIResponse
			Params struct {
				Type     agent.EventType
				Messages []agent.Message
			}
		}
		if err := in.Decode(&message); err != nil {
			if err == io.EOF {
				if err := log.Close(); err != nil {
					t.Fatal(err)
				}
				os.Exit(0)
			}
			t.Fatal(err)
		}
		switch message.Method {
		case "initialize":
			reply(message.ID, map[string]any{
				"protocolVersion": 1,
				"events":          []agent.EventType{agent.EventTurnStart, agent.EventTurnEnd},
				"tools":           []agent.ToolSpec{{Name: "ask"}},
				"providers": map[string]any{"fixture": map[string]any{
					"stream": "run", "models": []map[string]any{{"id": "demo", "aliases": []string{"reload-fixture"}}},
				}},
			})
		case "event":
			if _, err := log.WriteString(string(message.Params.Type) + "\n"); err != nil {
				t.Fatal(err)
			}
		case "model/stream":
			last := message.Params.Messages[len(message.Params.Messages)-1]
			stop, block := "stop", agent.Block{Type: "text", Text: last.Content[0].Text}
			if last.Role == "user" {
				stop = "tool_use"
				block = agent.Block{Type: "tool_call", ID: "ask-1", Name: "ask", Arguments: json.RawMessage("{}")}
			}
			reply(message.ID, map[string]any{"stopReason": stop, "content": []agent.Block{block}})
		case "tool/call":
			toolCall = message.ID
			send(map[string]any{"id": dialogID, "method": "ui/request", "params": map[string]any{
				"requestId": message.ID, "method": "confirm", "title": "Continue the old tool?",
			}})
		case "":
			if message.ID != dialogID || toolCall == 0 {
				t.Fatalf("unexpected response %d", message.ID)
			}
			text := "cancelled"
			if message.Result.Confirmed != nil && *message.Result.Confirmed {
				text = "confirmed"
			}
			reply(toolCall, map[string]any{"content": []agent.Block{{Type: "text", Text: text}}})
		default:
			t.Fatalf("unexpected extension method %q", message.Method)
		}
	}
}
