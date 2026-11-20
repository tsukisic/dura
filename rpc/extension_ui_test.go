package rpc_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/rpc"
	"github.com/tsukisic/gopi/sdk"
)

func TestNativeExtensionUIRPC(t *testing.T) {
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	root := t.TempDir()
	path := filepath.Join(root, "dialogs.json")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	writeJSON(t, path, map[string]any{"command": exe, "args": []string{"-test.run=^TestNativeExtensionUIFixture$", "--", "extension-ui"}})
	ui := sdk.NewUI()
	host, err := extensions.OpenWithUI(ctx, root, []string{path}, ui)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()

	clientIn, serverIn := io.Pipe()
	clientOut, serverOut := io.Pipe()
	defer clientIn.Close()
	defer serverIn.Close()
	defer clientOut.Close()
	defer serverOut.Close()
	done := make(chan error, 1)
	go func() {
		err := rpc.RunWithUI(ctx, idleConversation{}, clientIn, serverOut, ui, host)
		serverOut.CloseWithError(err)
		done <- err
	}()
	stopIO := context.AfterFunc(ctx, func() { serverIn.Close(); clientOut.Close() })
	defer stopIO()
	send, read := json.NewEncoder(serverIn), json.NewDecoder(clientOut)
	sendLine := func(record any) {
		t.Helper()
		if err := send.Encode(record); err != nil {
			t.Fatal(err)
		}
	}
	nextLine := func() json.RawMessage {
		t.Helper()
		var raw json.RawMessage
		if err := read.Decode(&raw); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	request := func(want sdk.UIMethod) sdk.UIRequest {
		t.Helper()
		var msg sdk.UIRequest
		if err := json.Unmarshal(nextLine(), &msg); err != nil {
			t.Fatal(err)
		}
		if msg.Type != sdk.UIRequestType || msg.Method != want || msg.ID == "" {
			t.Fatalf("UI request: %+v", msg)
		}
		return msg
	}
	sendLine(map[string]any{"id": "initial-state", "type": "get_state"})
	if raw := nextLine(); !strings.Contains(string(raw), `"id":"initial-state"`) {
		t.Fatalf("legacy extension emitted an unsolicited initialize record: %s", raw)
	}
	sendLine(map[string]any{"id": "dialogs", "type": "dialogs"})
	if status := request(sdk.UIStatus); status.StatusText == nil || *status.StatusText != "Ready" {
		t.Fatalf("status: %+v", status)
	}
	if widget := request(sdk.UIWidget); len(widget.WidgetLines) != 1 || widget.WidgetLines[0] != "Widget content" {
		t.Fatalf("widget: %+v", widget)
	}
	if notice := request(sdk.UINotify); notice.Message != "Notice" {
		t.Fatalf("notify: %+v", notice)
	}
	confirm := request(sdk.UIConfirm)
	// A different host command is answered while the plugin waits for input.
	sendLine(map[string]any{"id": "state", "type": "get_state"})
	if raw := nextLine(); !strings.Contains(string(raw), `"id":"state"`) {
		t.Fatalf("RPC dispatch stalled while confirming: %s", raw)
	}
	confirmed := false
	sendLine(sdk.UIResponse{Type: sdk.UIResponseType, ID: confirm.ID, Confirmed: &confirmed})
	selected := request(sdk.UISelect)
	value := "B"
	sendLine(sdk.UIResponse{Type: sdk.UIResponseType, ID: selected.ID, Value: &value})
	input := request(sdk.UIInput)
	empty := ""
	sendLine(sdk.UIResponse{Type: sdk.UIResponseType, ID: input.ID, Value: &empty})
	editor := request(sdk.UIEditor)
	edited := "updated\ncontent"
	sendLine(sdk.UIResponse{Type: sdk.UIResponseType, ID: editor.ID, Value: &edited})
	var result struct {
		ID      string                `json:"id"`
		Success bool                  `json:"success"`
		Data    struct{ Text string } `json:"data"`
	}
	if err := json.Unmarshal(nextLine(), &result); err != nil || !result.Success || result.ID != "dialogs" ||
		result.Data.Text != `[{"confirmed":false},{"value":"B"},{"value":""},{"value":"updated\ncontent"}]` {
		t.Fatalf("plugin results: %+v, %v", result, err)
	}

	sendLine(map[string]any{"id": "abort-me", "type": "wait-ui"})
	request(sdk.UIConfirm)
	sendLine(map[string]any{"id": "abort", "type": "abort"})
	for range 2 {
		nextLine()
	}
	sendLine(map[string]any{"id": "close-me", "type": "wait-ui"})
	request(sdk.UIConfirm)
	serverIn.Close()
	if err := json.Unmarshal(nextLine(), &result); err != nil || !result.Success || result.Data.Text != `[{"cancelled":true}]` {
		t.Fatalf("EOF cancellation: %+v, %v", result, err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("RPC did not close")
	}
}

func writeJSON(t *testing.T, path string, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestNativeExtensionUIFixture(t *testing.T) {
	if !slices.Contains(os.Args, "extension-ui") {
		return
	}
	scanner, writer := bufio.NewScanner(os.Stdin), json.NewEncoder(os.Stdout)
	var parent uint64
	var dialogs []sdk.UIRequest
	var results []json.RawMessage
	var current uint64 = 100
	send := func(message map[string]any) {
		message["jsonrpc"] = "2.0"
		if writer.Encode(message) != nil {
			os.Exit(2)
		}
	}
	ask := func() {
		if len(dialogs) == 0 {
			raw, _ := json.Marshal(results)
			send(map[string]any{"id": parent, "result": map[string]string{"text": string(raw)}})
			return
		}
		current++
		send(map[string]any{"id": current, "method": "ui/request", "params": struct {
			sdk.UIRequest
			RequestID uint64 `json:"requestId"`
		}{dialogs[0], parent}})
		dialogs = dialogs[1:]
	}
	for scanner.Scan() {
		var request struct {
			ID     uint64
			Method string
			Params struct{ Name string }
			Result json.RawMessage
		}
		if json.Unmarshal(scanner.Bytes(), &request) != nil {
			os.Exit(3)
		}
		switch request.Method {
		case "initialize":
			send(map[string]any{"id": request.ID, "result": map[string]any{
				"protocolVersion": 1, "commands": []map[string]string{{"name": "dialogs"}, {"name": "wait-ui"}},
			}})
		case "command/run":
			parent, results = request.ID, nil
			dialogs = []sdk.UIRequest{{Method: sdk.UIConfirm, Title: "Confirm"}}
			if request.Params.Name == "dialogs" {
				text := "Ready"
				for _, update := range []sdk.UIRequest{
					{Method: sdk.UIStatus, StatusKey: "run", StatusText: &text},
					{Method: sdk.UIWidget, WidgetKey: "widget", WidgetLines: []string{"Widget content"}},
					{Method: sdk.UINotify, Message: "Notice"},
				} {
					send(map[string]any{"method": "ui/request", "params": update})
				}
				dialogs = append(dialogs, sdk.UIRequest{Method: sdk.UISelect, Options: []string{"A", "B"}},
					sdk.UIRequest{Method: sdk.UIInput, Title: "Input"}, sdk.UIRequest{Method: sdk.UIEditor, Prefill: "old"})
			}
			ask()
		case "":
			if request.ID == current {
				results = append(results, request.Result)
				ask()
			}
		}
	}
	os.Exit(0)
}
