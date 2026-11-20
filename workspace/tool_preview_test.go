package workspace_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/pisession"
	"github.com/tsukisic/gopi/session"
	"github.com/tsukisic/gopi/workspace"
)

func TestToolPreviewStaysInTranscriptAcrossEnginesAndPi(t *testing.T) {
	for _, engine := range []string{"session", "durable"} {
		t.Run(engine, func(t *testing.T) {
			ctx, dir := t.Context(), t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "input"), []byte("before\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			tools, err := codingtools.New(dir, []string{"edit"})
			if err != nil {
				t.Fatal(err)
			}
			call := agent.Block{Type: "tool_call", ID: "call-edit", Name: "edit", Arguments: json.RawMessage(
				`{"path":"input","edits":[{"oldText":"before","newText":"after"}]}`,
			)}
			want := agent.Block{Type: "text", Text: "Successfully replaced 1 block(s) in input."}
			provider := providerFunc(func(_ context.Context, req agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
				for _, message := range req.Messages {
					if message.Role == "tool" {
						if len(message.Content) != 1 || message.Content[0].Text != want.Text ||
							len(message.Content[0].ToolPreview) != 0 || message.Content[0].Signature != "" {
							return agent.Reply{}, fmt.Errorf("unexpected model result: %+v", message)
						}
						text := agent.Block{Type: "text", Text: "done"}
						return agent.Reply{Content: []agent.Block{text}, StopReason: "stop"}, emit(text)
					}
				}
				return agent.Reply{Content: []agent.Block{call}, StopReason: "tool_calls"}, emit(call)
			})
			cfg := session.Config{Model: "mock", Provider: provider, Tools: tools}
			path := filepath.Join(dir, "transcript")
			open := func(path string) *workspace.Workspace {
				t.Helper()
				w, err := workspace.Open(ctx, path, engine, cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = w.Close() })
				return w
			}
			assertPreview := func(raw json.RawMessage) {
				t.Helper()
				preview, ok := codingtools.DecodeToolPreview(raw, "edit")
				if !ok || preview.Diff != "- 1 before\n+ 1 after" {
					t.Fatalf("unexpected preview: %s", raw)
				}
			}
			assertEntries := func(entries []session.Entry) {
				t.Helper()
				for _, entry := range entries {
					if entry.Message != nil && entry.Message.Role == "tool" {
						assertPreview(entry.ToolPreview)
						if len(entry.Message.Content) != 1 || len(entry.Message.Content[0].ToolPreview) != 0 {
							t.Fatalf("tool entry message carries preview: %+v", entry.Message)
						}
						return
					}
				}
				t.Fatal("tool result missing from transcript")
			}

			w := open(path)
			ends := make(chan agent.Event, 1)
			unsubscribe := w.Subscribe(func(event agent.Event) {
				if event.Type == agent.EventToolExecutionEnd {
					ends <- event
				}
			})
			if err := w.Prompt(ctx, "edit input"); err != nil {
				t.Fatal(err)
			}
			unsubscribe()
			select {
			case ev := <-ends:
				assertPreview(ev.ToolPreview)
				wire, err := json.Marshal(ev)
				if err != nil || bytes.Contains(wire, []byte("toolPreview")) {
					t.Fatalf("live preview reached event JSON: %s, %v", wire, err)
				}
			default:
				t.Fatal("live tool end missing")
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			reopened := open(path)
			assertEntries(reopened.Entries())

			piPath := filepath.Join(dir, "pi.jsonl")
			var archive bytes.Buffer
			if err := pisession.Encode(&archive, pisession.Archive{
				ID: "preview", CWD: dir, Timestamp: time.Now(), Entries: reopened.Entries(),
			}); err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(archive.Bytes(), []byte(`"gopiToolPreview":{`)) || bytes.Contains(archive.Bytes(), []byte(`"textSignature"`)) {
				t.Fatalf("Pi archive did not isolate preview at the entry level")
			}
			if err := os.WriteFile(piPath, archive.Bytes(), 0o600); err != nil {
				t.Fatal(err)
			}
			importPath := filepath.Join(dir, "imported")
			if err := workspace.ImportTranscript(ctx, piPath, importPath, engine, cfg); err != nil {
				t.Fatal(err)
			}
			imported := open(importPath)
			assertEntries(imported.Entries())
			if err := imported.Prompt(ctx, "continue"); err != nil {
				t.Fatal(err)
			}
		})
	}
}
