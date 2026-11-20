package tui

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/sdk"
)

type fileCompletionHost struct{ dir string }

func (h fileCompletionHost) Names() []string { return nil }
func (h fileCompletionHost) Run(context.Context, string, string) (string, error) {
	return "", nil
}
func (h fileCompletionHost) WorkingDirectory() string { return h.dir }
func (h fileCompletionHost) LoadAttachment(path string) (agent.Block, error) {
	data, err := os.ReadFile(filepath.Join(h.dir, path))
	return agent.Block{Type: "text", Text: string(data)}, err
}

func TestCompleteQuotedDirectoryAndAttachFile(t *testing.T) {
	dir := t.TempDir()
	folder := filepath.Join(dir, "sample folder")
	if err := os.Mkdir(folder, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, "notes.txt"), []byte("attachment contents"), 0600); err != nil {
		t.Fatal(err)
	}
	m := newModel(t.Context(), idleConversation{}, nil, nil, []sdk.Commands{fileCompletionHost{dir}})
	m.editor.SetValue("Read @sam")
	m.suggest(false)
	if m.completion == nil {
		t.Fatal("missing folder completion")
	}
	m.applyCompletion(m.completion, false)
	m.editor.InsertString("not")
	m.suggest(false)
	if m.completion == nil {
		t.Fatalf("missing file completion after %q", m.editor.Value())
	}
	m.applyCompletion(m.completion, false)
	message, err := m.userMessage(m.editor.Value())
	if err != nil {
		t.Fatal(err)
	}
	if len(message.Content) != 2 || message.Content[0].Text != "Read" || message.Content[1].Text != "attachment contents" {
		t.Fatalf("unexpected attached message: %+v", message)
	}
}
