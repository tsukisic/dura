package pisession_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/pisession"
	"github.com/tsukisic/gopi/session"
)

const transcript = `{"type":"session","id":"fixture","version":3,"timestamp":"2025-07-01T00:00:00Z","cwd":"/work","parentSession":"parent.jsonl"}
{"type":"message","id":"root","parentId":null,"timestamp":"2025-07-01T00:00:00Z","message":{"role":"user","content":"root prompt","timestamp":1751328000000}}
{"type":"message","id":"left","parentId":"root","timestamp":"2025-07-01T00:00:01Z","message":{"role":"assistant","api":"openai-responses","provider":"openai","model":"fixture","responseId":"resp_42","content":[{"type":"thinking","thinking":"think","thinkingSignature":"signed"},{"type":"toolCall","id":"call","name":"read","arguments":{"number":1}}],"usage":{"input":13,"output":7},"stopReason":"toolUse","timestamp":1751328001000}}
{"type":"message","id":"result","parentId":"left","timestamp":"2025-07-01T00:00:02Z","message":{"role":"toolResult","toolCallId":"call","toolName":"read","content":[{"type":"text","text":"tool reply"}],"details":{"path":"file"},"isError":false,"timestamp":1751328002000}}
{"type":"label","id":"label","parentId":"root","timestamp":"2025-07-01T00:00:03Z","targetId":"root","label":"checkpoint"}
{"type":"message","id":"right","parentId":"label","timestamp":"2025-07-01T00:00:04Z","message":{"role":"user","content":"right branch","timestamp":1751328004000}}
{"type":"compaction","id":"compact","parentId":"right","timestamp":"2025-07-01T00:00:05Z","summary":"summarized root","firstKeptEntryId":"label","tokensBefore":80,"details":{"files":["a"]}}
{"type":"message","id":"head","parentId":"compact","timestamp":"2025-07-01T00:00:06Z","message":{"role":"user","content":"after compact","timestamp":1751328006000}}`

func TestPiV3RoundTripAndBothEngines(t *testing.T) {
	archive, err := pisession.Decode(strings.NewReader(transcript))
	if err != nil {
		t.Fatal(err)
	}
	if archive.ID != "fixture" || archive.CWD != "/work" || string(archive.Metadata["parentSession"]) != `"parent.jsonl"` {
		t.Fatalf("metadata: %+v", archive.Metadata)
	}
	if archive.Entries[1].Message.Content[1].Type != "tool_call" || archive.Entries[2].Message.Role != "tool" {
		t.Fatal("tool exchange conversion failed")
	}
	if anchor := archive.Entries[5].Compaction.FirstKeptID; anchor != "right" {
		t.Fatalf("GoPi anchor = %q", anchor)
	}
	var out bytes.Buffer
	if err := pisession.Encode(&out, archive); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"responseId":"resp_42"`, `"firstKeptEntryId":"label"`, `"toolName":"read"`, `"parentId":"root"`} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("round trip lost %s", want)
		}
	}
	archive, err = pisession.Decode(&out)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	cfg := session.Config{Provider: testProvider{}, Model: "fixture"}
	dir := t.TempDir()
	jsonl := filepath.Join(dir, "go.jsonl")
	f, err := os.Create(jsonl)
	if err != nil {
		t.Fatal(err)
	}
	enc := json.NewEncoder(f)
	for _, entry := range archive.Entries {
		if err := enc.Encode(entry); err != nil {
			f.Close()
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	plain, err := session.Open(ctx, jsonl, cfg)
	if err != nil {
		t.Fatal(err)
	}
	sqlite := filepath.Join(dir, "go.sqlite")
	if err := durablesession.SeedTranscript(ctx, sqlite, cfg, archive.Entries); err != nil {
		t.Fatal(err)
	}
	persisted, err := durablesession.Open(ctx, sqlite, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer persisted.Close()
	for _, history := range []interface {
		Messages() []agent.Message
		Fork(context.Context, string) error
	}{plain, persisted} {
		messages := history.Messages()
		if len(messages) != 3 || messages[1].Content[0].Text != "right branch" || messages[2].Content[0].Text != "after compact" {
			t.Fatalf("compacted branch: %+v", messages)
		}
		if err := history.Fork(ctx, "result"); err != nil {
			t.Fatal(err)
		}
		messages = history.Messages()
		if len(messages) != 3 || messages[2].ToolCallID != "call" || messages[2].Content[0].Text != "tool reply" {
			t.Fatalf("original branch: %+v", messages)
		}
	}
}

func TestEncodeGoEntries(t *testing.T) {
	stamp := time.Date(2025, 7, 1, 0, 0, 0, 0, time.UTC)
	a := pisession.Archive{ID: "native", CWD: "/", Timestamp: stamp, Entries: []session.Entry{
		{ID: "call", Time: stamp, Type: session.EntryMessage, StopReason: "tool_calls", Message: &agent.Message{
			Role: "assistant", Content: []agent.Block{{Type: "tool_call", ID: "c", Name: "read"}},
		}},
		{ID: "result", ParentID: "call", Time: stamp, Type: session.EntryMessage, Message: &agent.Message{
			Role: "tool", ToolCallID: "c", Content: []agent.Block{{Type: "text", Text: "reply"}},
		}},
		{ID: "compact", ParentID: "result", Time: stamp, Type: session.EntryCompaction, Compaction: &session.Compaction{Summary: "done"}},
	}}
	var out bytes.Buffer
	if err := pisession.Encode(&out, a); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"version":3`, `"stopReason":"toolUse"`, `"toolName":"read"`, `"firstKeptEntryId":"compact"`} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %s", want)
		}
	}
	again, err := pisession.Decode(&out)
	if err != nil || again.Entries[2].Compaction.FirstKeptID != "" {
		t.Fatalf("retain none: %+v, %v", again.Entries, err)
	}
}

func TestUpstreamFixtures(t *testing.T) {
	dir := os.Getenv("GOPI_PI_FIXTURE_DIR")
	if dir == "" {
		t.Skip("set GOPI_PI_FIXTURE_DIR to Pi's packages/coding-agent/test/fixtures")
	}
	for _, name := range []string{"before-compaction.jsonl", "large-session.jsonl"} {
		t.Run(name, func(t *testing.T) {
			f, err := os.Open(filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			archive, err := pisession.Decode(f)
			if err != nil {
				t.Fatal(err)
			}
			if len(archive.Entries) < 900 {
				t.Fatalf("decoded %d entries", len(archive.Entries))
			}
			if _, err := session.OpenStore(context.Background(), fixtureStore{archive.Entries}, session.Config{Provider: testProvider{}, Model: "fixture"}); err != nil {
				t.Fatal(err)
			}
			if err := pisession.Encode(io.Discard, archive); err != nil {
				t.Fatal(err)
			}
		})
	}
}

type testProvider struct{}

func (testProvider) Stream(context.Context, agent.Request, func(agent.Block) error) (agent.Reply, error) {
	return agent.Reply{}, errors.New("test provider does not stream")
}

type fixtureStore struct{ entries []session.Entry }

func (s fixtureStore) Load(context.Context) ([]session.Entry, error) { return s.entries, nil }
func (fixtureStore) Append(context.Context, string, session.Entry) error {
	return errors.New("test store is read-only")
}
