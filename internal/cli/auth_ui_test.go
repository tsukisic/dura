package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/session"
)

func TestAuthSlashOverRPCUsesPasswordDialog(t *testing.T) {
	home := t.TempDir()
	t.Setenv("GOPI_HOME", home)
	t.Setenv("GOPI_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	in, input, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	out, output, err := os.Pipe()
	if err != nil {
		in.Close()
		input.Close()
		t.Fatal(err)
	}
	defer in.Close()
	defer input.Close()
	defer out.Close()
	defer output.Close()
	protect := context.AfterFunc(ctx, func() {
		input.Close()
		out.Close()
	})
	defer protect()

	sessionPath := filepath.Join(home, "session.jsonl")
	done := make(chan error, 1)
	stderr := new(bytes.Buffer)
	go func() {
		err := Run(ctx, []string{"--mode", "rpc", "--session", sessionPath, "--api", "openai-responses",
			"--base-url", "http://127.0.0.1:1", "--model", "fixture-model", "--no-tools", "--no-extensions"}, in, output, stderr)
		output.Close()
		done <- err
	}()
	encoder, decoder := json.NewEncoder(input), json.NewDecoder(out)
	const secret = "fixture-ui-api-key"
	send := func(record any) {
		t.Helper()
		if err := encoder.Encode(record); err != nil {
			t.Fatal(err)
		}
	}
	read := func() json.RawMessage {
		t.Helper()
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			if err == io.EOF {
				t.Fatalf("RPC exited early: %v, stderr: %s", <-done, stderr)
			}
			t.Fatal(err)
		}
		if bytes.Contains(raw, []byte(secret)) {
			t.Fatal("API key leaked into RPC output")
		}
		return raw
	}
	command := func(id, text string) {
		send(map[string]any{"type": "prompt", "id": id, "message": text})
	}
	expect := func(wantID, text string) {
		t.Helper()
		var response struct {
			ID      string
			Success bool
			Data    struct{ Text string }
		}
		if err := json.Unmarshal(read(), &response); err != nil || !response.Success || response.ID != wantID || response.Data.Text != text {
			t.Fatalf("command response %+v, %v", response, err)
		}
	}
	for _, name := range []string{"/login openai", "/login"} {
		command("login", name)
		var prompt sdk.UIRequest
		if err := json.Unmarshal(read(), &prompt); err != nil || prompt.Type != sdk.UIRequestType ||
			prompt.Method != sdk.UIInput || !prompt.Password || prompt.ID == "" || prompt.Prefill != "" {
			t.Fatalf("credential dialog %+v, %v", prompt, err)
		}
		value := secret
		send(sdk.UIResponse{Type: sdk.UIResponseType, ID: prompt.ID, Value: &value})
		expect("login", "Saved API key for openai")
	}
	command("retired", "/auth login openai --api-key "+secret)
	var retired struct {
		ID      string
		Success bool
		Error   string
	}
	if err := json.Unmarshal(read(), &retired); err != nil || retired.ID != "retired" || retired.Success || !strings.Contains(retired.Error, "/login") {
		t.Fatalf("retired command response %+v, %v", retired, err)
	}
	command("logout", "/logout openai")
	expect("logout", "Removed saved API key for openai")
	input.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(sessionPath)
	if err != nil || bytes.Contains(raw, []byte(secret)) {
		t.Fatalf("credential appeared in session file or file was unreadable: %v", err)
	}
	entries, err := session.ReadEntries(ctx, sessionPath)
	if err != nil || len(entries) != 0 || strings.Contains(stderr.String(), secret) {
		t.Fatalf("credential command changed the transcript or diagnostics: transcript entries = %d, err = %v", len(entries), err)
	}
}
