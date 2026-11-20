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

func TestNativeExtensionSurfacesRPC(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("Node.js is required by the advanced UI extension example")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	path, err := filepath.Abs("../extensions/examples/advanced-ui.mts")
	if err != nil {
		t.Fatal(err)
	}
	ui := sdk.NewUI()
	host, err := extensions.OpenWithStagedUI(ctx, t.TempDir(), []string{path}, ui)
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
	encoder, decoder := json.NewEncoder(clientIn), json.NewDecoder(clientOut)
	send := func(record any) {
		t.Helper()
		if err := encoder.Encode(record); err != nil {
			t.Fatal(err)
		}
	}
	type record struct {
		sdk.UIRequest
		Success bool               `json:"success"`
		Data    sdk.UIActionResult `json:"data"`
	}
	next := func() record {
		t.Helper()
		var msg record
		if err := decoder.Decode(&msg); err != nil {
			t.Fatal(err)
		}
		return msg
	}
	expect := func(method sdk.UIMethod, scope string) record {
		t.Helper()
		msg := next()
		if msg.Type != sdk.UIRequestType || msg.Method != method || msg.Scope != scope {
			t.Fatalf("expected %s from %s, received %+v", method, scope, msg)
		}
		return msg
	}
	action := func(id, scope string, action sdk.UIAction) {
		t.Helper()
		send(map[string]any{"id": id, "type": sdk.UIActionType, "scope": scope, "action": action})
	}

	send(map[string]string{"id": "staged", "type": "get_state"})
	if state := next(); state.ID != "staged" || !state.Success {
		t.Fatalf("staged UI leaked before publication: %+v", state)
	}
	host.PublishUI()
	config := next()
	scope := config.Scope
	if config.Type != sdk.UIRequestType || config.Method != sdk.UIConfigure || scope == "" ||
		config.Config == nil || len(config.Config.Shortcuts) != 1 || len(config.Config.Renderers) != 4 ||
		config.Config.Editor == nil || config.Config.Footer == nil {
		t.Fatalf("configuration: %+v", config)
	}
	action("editor", scope, sdk.UIAction{Kind: "editor", Key: "F7", Draft: "review notes"})
	if result := next(); result.ID != "editor" || !result.Success || result.Data.Draft == nil || *result.Data.Draft != "REVIEW NOTES" {
		t.Fatalf("editor result: %+v", result)
	}
	action("invalid", scope, sdk.UIAction{Kind: "editor", Key: "f12"})
	if result := next(); result.ID != "invalid" || result.Success {
		t.Fatalf("undeclared key was accepted: %+v", result)
	}

	action("shortcut", scope, sdk.UIAction{Kind: "shortcut", Key: "f6"})
	dialog := expect(sdk.UIComponent, scope)
	if dialog.Presentation == nil || len(dialog.Choices) != 2 {
		t.Fatalf("component: %+v", dialog)
	}
	send(map[string]string{"id": "state", "type": "get_state"})
	if state := next(); state.ID != "state" || !state.Success {
		t.Fatalf("component blocked RPC dispatch: %+v", state)
	}
	choice := dialog.Choices[1].ID
	send(sdk.UIResponse{Type: sdk.UIResponseType, ID: dialog.ID, Value: &choice})
	var entry *sdk.UITranscriptEntry
	var footer, shortcutDone bool
	for range 3 {
		msg := next()
		switch {
		case msg.Type == sdk.UIRequestType && msg.Scope == scope && msg.Method == sdk.UIEntry:
			entry = msg.Entry
		case msg.Type == sdk.UIRequestType && msg.Scope == scope && msg.Method == sdk.UIFooter:
			footer = msg.Presentation != nil
		case msg.Type == "response" && msg.ID == "shortcut":
			shortcutDone = msg.Success
		}
	}
	if entry == nil || !footer || !shortcutDone {
		t.Fatalf("choice did not show an entry, update the footer and settle the shortcut: entry %v, footer %v, shortcut %v",
			entry != nil, footer, shortcutDone)
	}
	action("render", scope, sdk.UIAction{Kind: "entry", Name: "review-choice", Entry: entry})
	if result := next(); result.ID != "render" || !result.Success || result.Data.Presentation == nil ||
		len(result.Data.Presentation.Lines) != 1 || result.Data.Presentation.Lines[0] != choice {
		t.Fatalf("entry renderer result: %+v", result)
	}

	action("cancel", scope, sdk.UIAction{Kind: "shortcut", Key: "f6"})
	dialog = expect(sdk.UIComponent, scope)
	send(map[string]string{"id": "abort", "type": "abort"})
	if dismissed := expect(sdk.UIDismiss, scope); dismissed.ID != dialog.ID {
		t.Fatalf("dismissed the wrong component: %+v", dismissed)
	}
	for range 2 {
		msg := next()
		if msg.Type != "response" || (msg.ID != "cancel" && msg.ID != "abort") {
			t.Fatalf("unexpected cancellation result: %+v", msg)
		}
	}
	action("before-crash", scope, sdk.UIAction{Kind: "shortcut", Key: "f6"})
	expect(sdk.UIComponent, scope)
	send(map[string]string{"id": "crash", "type": "review-crash"})
	seenReset, seenFailure, seenActionFailure := false, false, false
	for range 3 {
		msg := next()
		seenReset = seenReset || msg.Type == sdk.UIRequestType && msg.Method == sdk.UIReset && msg.Scope == scope
		seenFailure = seenFailure || msg.Type == "response" && msg.ID == "crash" && !msg.Success
		seenActionFailure = seenActionFailure || msg.Type == "response" && msg.ID == "before-crash" && !msg.Success
	}
	if !seenReset || !seenFailure || !seenActionFailure {
		t.Fatalf("crash did not retire the scope and fail the command and pending action: reset %v, command %v, action %v",
			seenReset, seenFailure, seenActionFailure)
	}
	action("retired", scope, sdk.UIAction{Kind: "shortcut", Key: "f6"})
	if result := next(); result.ID != "retired" || result.Success {
		t.Fatalf("retired scope accepted a shortcut: %+v", result)
	}
	clientIn.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
