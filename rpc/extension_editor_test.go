package rpc_test

import (
	"context"
	"encoding/json"
	"io"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/gopi/extensions"
	"github.com/tsukisic/gopi/rpc"
	"github.com/tsukisic/gopi/sdk"
)

func TestRuntimeEditorConfigRPC(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("Node.js is required by the editor and renderer fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	path, err := filepath.Abs("../extensions/testdata/editor-render.mjs")
	if err != nil {
		t.Fatal(err)
	}
	ui := sdk.NewUI()
	host, err := extensions.OpenWithUI(ctx, t.TempDir(), []string{path}, ui)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	serverIn, clientIn := io.Pipe()
	clientOut, serverOut := io.Pipe()
	defer clientIn.Close()
	defer clientOut.Close()
	stopIO := context.AfterFunc(ctx, func() { clientIn.Close(); clientOut.Close() })
	defer stopIO()
	done := make(chan error, 1)
	go func() {
		err := rpc.RunWithUI(ctx, idleConversation{}, serverIn, serverOut, ui, host)
		serverOut.CloseWithError(err)
		serverIn.Close()
		done <- err
	}()
	decoder, encoder := json.NewDecoder(clientOut), json.NewEncoder(clientIn)
	type record struct {
		sdk.UIRequest
		Success bool               `json:"success"`
		Data    sdk.UIActionResult `json:"data"`
	}
	receive := func() record {
		t.Helper()
		var msg record
		if err := decoder.Decode(&msg); err != nil {
			t.Fatal(err)
		}
		return msg
	}
	send := func(msg any) {
		t.Helper()
		if err := encoder.Encode(msg); err != nil {
			t.Fatal(err)
		}
	}
	initial := receive()
	if initial.Method != sdk.UIConfigure || initial.Config == nil || initial.Config.Editor != nil {
		t.Fatalf("initial config: %+v", initial)
	}
	configure := func(command string) sdk.UIRequest {
		t.Helper()
		send(map[string]string{"id": command, "type": command})
		var config sdk.UIRequest
		for range 2 {
			msg := receive()
			switch {
			case msg.Method == sdk.UIConfigure && msg.Scope == initial.Scope && msg.Config != nil:
				config = msg.UIRequest
			case msg.Type == "response" && msg.ID == command && msg.Success:
			default:
				t.Fatalf("unexpected result of %s: %+v", command, msg)
			}
		}
		if config.ID == "" {
			t.Fatalf("%s did not publish a new configuration", command)
		}
		return config
	}
	invoke := func(config sdk.UIRequest, action sdk.UIAction) record {
		t.Helper()
		send(map[string]any{"id": "action", "type": sdk.UIActionType, "scope": config.Scope, "action": action})
		msg := receive()
		if msg.Type != "response" || msg.ID != "action" {
			t.Fatalf("unexpected action reply: %+v", msg)
		}
		return msg
	}
	editorAction := func(config sdk.UIRequest, key string) record {
		return invoke(config, sdk.UIAction{Kind: "editor", ConfigID: config.ID, Key: key, Draft: "draft"})
	}
	installed := configure("editor-install")
	if installed.Config.Editor == nil {
		t.Fatal("editor was not installed")
	}
	if pass := editorAction(installed, "+"); !pass.Success || !pass.Data.PassThrough {
		t.Fatalf("printable key pass-through: %+v", pass)
	}
	replaced := configure("editor-replace")
	if editorAction(installed, "x").Success {
		t.Fatal("prior configuration accepted a key")
	}
	if restore := editorAction(replaced, "f8"); !restore.Success || !restore.Data.Restore {
		t.Fatalf("editor release: %+v", restore)
	}
	if editorAction(replaced, "x").Success {
		t.Fatal("released editor accepted a key")
	}
	reinstalled := configure("editor-install")
	if edit := editorAction(reinstalled, "x"); !edit.Success || edit.Data.Draft == nil || *edit.Data.Draft != "draft[x]" {
		t.Fatalf("reinstalled editor: %+v", edit)
	}
	released := configure("editor-release")
	view := invoke(released, sdk.UIAction{
		Kind: "toolResult", Name: "editor_render_tool", ToolCallID: "rpc-tool", Output: "running",
		UIRenderContext: &sdk.UIRenderContext{
			Width: 77, Theme: sdk.UITheme{Name: "rpc-theme"}, Expanded: true, IsPartial: true,
		},
	})
	if !view.Success || view.Data.Presentation == nil || view.Data.Presentation.Title != "toolResult partial open 77 rpc-theme" {
		t.Fatalf("renderer context: %+v", view)
	}
	clientIn.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
