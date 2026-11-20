package codemode_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/gopi/internal/cli"
)

func TestCLIStoreAcrossReloadSwitchAndReopen(t *testing.T) {
	t.Setenv("GOPI_HOME", t.TempDir())
	var callID atomic.Int64
	results := make(chan string, 16)
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Messages []struct {
				Role    string
				Content json.RawMessage
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || len(request.Messages) == 0 {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		last := request.Messages[len(request.Messages)-1]
		w.Header().Set("Content-Type", "text/event-stream")
		delta := map[string]any{}
		finish := "stop"
		if last.Role == "tool" {
			var result string
			_ = json.Unmarshal(last.Content, &result)
			results <- result
			delta["content"] = "done"
		} else {
			var prompt string
			_ = json.Unmarshal(last.Content, &prompt)
			code := `return load("value") ?? "absent"`
			if valueText, ok := strings.CutPrefix(prompt, "save "); ok {
				value, _ := json.Marshal(valueText)
				code = `store("value", ` + string(value) + `); return load("value")`
			}
			args, _ := json.Marshal(map[string]string{"code": code})
			delta["tool_calls"] = []any{map[string]any{
				"index": 0, "id": fmt.Sprintf("call_%d", callID.Add(1)),
				"function": map[string]any{"name": "codemode", "arguments": string(args)},
			}}
			finish = "tool_calls"
		}
		data, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"delta": delta, "finish_reason": finish}}})
		fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", data)
	}))
	defer model.Close()

	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			dir := t.TempDir()
			suffix := ".jsonl"
			if engine == "durable" {
				suffix = ".sqlite"
			}
			a, b := filepath.Join(dir, "a"+suffix), filepath.Join(dir, "b"+suffix)
			clone := filepath.Join(dir, "clone"+suffix)
			t.Setenv("GOPI_HOME", dir)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			run := startCLI(t, ctx, model.URL, engine, a)
			check := func(run *cliRPC, message, want string) {
				t.Helper()
				run.command(t, "prompt", message, true)
				select {
				case result := <-results:
					if !strings.HasPrefix(result, "Script completed") || !strings.HasSuffix(result, want) {
						t.Fatalf("prompt %q: result %q, want %q", message, result, want)
					}
				case <-ctx.Done():
					t.Fatal("model received no tool result")
				}
			}
			check(run, "save alpha", "alpha")
			run.command(t, "prompt", "/reload", false)
			check(run, "load", "alpha")
			run.command(t, "clone", clone, false)
			check(run, "load", "alpha")
			check(run, "save only-in-clone", "only-in-clone")
			run.command(t, "new", b, false)
			check(run, "load", "absent")
			check(run, "save beta", "beta")
			run.command(t, "open", a, false)
			check(run, "load", "alpha")
			check(run, "save newer-source", "newer-source")
			forkMessages := run.command(t, "get_fork_messages", "", false)
			var data struct {
				Messages []struct{ EntryID, Text string }
			}
			if err := json.Unmarshal(forkMessages.Data, &data); err != nil {
				t.Fatal(err)
			}
			last := data.Messages[len(data.Messages)-1]
			if last.Text != "save newer-source" {
				t.Fatalf("unexpected fork point: %+v", last)
			}
			run.command(t, "fork", last.EntryID, false)
			check(run, "load", "alpha")
			check(run, "save only-in-fork", "only-in-fork")
			run.command(t, "open", a, false)
			check(run, "load", "newer-source")
			run.close(t)

			run = startCLI(t, ctx, model.URL, engine, b)
			check(run, "load", "beta")
			run.close(t)

			run = startCLI(t, ctx, model.URL, engine, clone)
			check(run, "load", "only-in-clone")
			run.close(t)

			run = startCLI(t, ctx, model.URL, engine, "")
			check(run, "save memory", "memory")
			fresh := run.command(t, "new_session", "", false)
			if strings.Contains(string(fresh.Data), `"path"`) {
				t.Fatalf("new memory session acquired a path: %s", fresh.Data)
			}
			check(run, "load", "absent")
			run.close(t)
		})
	}
}

type cliRPC struct {
	in      *os.File
	ctx     context.Context
	records chan rpcRecord
	done    chan error
}

type rpcRecord struct {
	ID      string
	Type    string
	Error   string
	Success bool
	Data    json.RawMessage
}

func startCLI(t *testing.T, ctx context.Context, endpoint, engine, path string) *cliRPC {
	t.Helper()
	return startCLIWithTools(t, ctx, endpoint, engine, path, "codemode")
}

func startCLIWithTools(t *testing.T, ctx context.Context, endpoint, engine, path, selection string) *cliRPC {
	t.Helper()
	input, in, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	out, output, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	rpc := &cliRPC{in: in, ctx: ctx, records: make(chan rpcRecord, 32), done: make(chan error, 1)}
	t.Cleanup(func() {
		in.Close()
		out.Close()
	})
	go func() {
		defer input.Close()
		var stderr bytes.Buffer
		args := []string{"--mode", "rpc", "--engine", engine, "--api", "openai-completions",
			"--base-url", endpoint, "--model", "test", "--tools", selection, "--no-mcp", "--no-extensions"}
		if path == "" {
			args = append(args, "--no-session")
		} else {
			args = append(args, "--session", path)
		}
		err := cli.Run(ctx, args, input, output, &stderr)
		output.Close()
		if err != nil {
			err = fmt.Errorf("%w: %s", err, stderr.String())
		}
		rpc.done <- err
	}()
	go func() {
		defer close(rpc.records)
		lines := bufio.NewScanner(out)
		for lines.Scan() {
			var record rpcRecord
			if json.Unmarshal(lines.Bytes(), &record) == nil {
				select {
				case rpc.records <- record:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return rpc
}

func (r *cliRPC) command(t *testing.T, kind, value string, settle bool) rpcRecord {
	t.Helper()
	if err := json.NewEncoder(r.in).Encode(map[string]string{"id": "request", "type": kind, "message": value, "args": value, "entryId": value}); err != nil {
		t.Fatal(err)
	}
	ack := false
	for {
		select {
		case record, ok := <-r.records:
			if !ok {
				t.Fatal("CLI RPC output closed")
			}
			if record.Type == "response" && record.ID == "request" {
				if !record.Success {
					t.Fatalf("%s %q: %s", kind, value, record.Error)
				}
				if !settle {
					return record
				}
				ack = true
			}
			if ack && record.Type == "agent_settled" {
				if record.Error != "" {
					t.Fatal(record.Error)
				}
				return record
			}
		case <-r.ctx.Done():
			t.Fatalf("waiting for %s %q: %v", kind, value, r.ctx.Err())
		}
	}
}

func (r *cliRPC) close(t *testing.T) {
	t.Helper()
	r.in.Close()
	select {
	case err := <-r.done:
		if err != nil {
			t.Fatal(err)
		}
	case <-r.ctx.Done():
		t.Fatal(r.ctx.Err())
	}
}
