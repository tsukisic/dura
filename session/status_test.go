package session_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/session"
)

func TestResumeSelection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pending.jsonl")
	entry := session.Entry{
		ID: "prompt", Time: time.Now(), Type: session.EntryMessage,
		Message: &agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "Resume me"}}},
	}
	line, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(line, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	model := textProvider()
	s, err := session.Open(t.Context(), path, sdk.Config{Provider: model, Model: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ResumeSelection(t.Context(), 2); !errors.Is(err, sdk.ErrSelectionChanged) {
		t.Fatalf("resume with wrong selection: %v", err)
	}
	if !s.HasPending() || len(model.Requests()) != 0 {
		t.Fatal("resume with wrong selection changed pending work")
	}
	if err := s.ResumeSelection(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if s.HasPending() || !messagesContain(s.Messages(), "answer:Resume me") {
		t.Fatalf("resumed history: %+v", s.Messages())
	}
}
