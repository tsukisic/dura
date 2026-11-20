package tui

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

type recordingCompactor struct {
	idleConversation
	focus string
	keep  int
}

func (c *recordingCompactor) Compact(_ context.Context, keep int) error {
	c.keep = keep
	return nil
}

func (c *recordingCompactor) CompactWithInstructions(_ context.Context, keep int, focus string) error {
	c.focus, c.keep = focus, keep
	return nil
}

func TestSubmitCompactWithFreeText(t *testing.T) {
	for _, focus := range []string{"保留失败原因和已排除方案", "2", ""} {
		c := &recordingCompactor{}
		box := &inbox{}
		m := newModel(t.Context(), c, box, nil, nil)
		m.editor.SetValue("/compact " + focus)
		cmd := m.submit(false)
		if cmd == nil {
			t.Fatalf("missing compaction for %q: %s", focus, m.notice)
		}
		cmd()
		m.Update(inboxBatch(box.queue))
		if c.keep != 4 || c.focus != focus {
			t.Errorf("compact %q: kept %d with instructions %q", focus, c.keep, c.focus)
		}
	}
}

func TestDebugSavesViewportWithoutDraft(t *testing.T) {
	box := &inbox{}
	m := newModel(t.Context(), idleConversation{}, box, nil, nil)
	m.editor.SetValue("unsent private draft")
	m.resize(72, 24)
	m.viewport.SetContent("visible terminal line")
	cmd, handled := m.command("debug", "")
	if !handled || cmd == nil {
		t.Fatal("debug unavailable")
	}
	cmd()
	result := box.queue[0].(hostDone)
	m.hostResult(result)
	if result.err != nil {
		t.Fatal(result.err)
	}
	defer os.Remove(result.output)
	info, err := os.Stat(result.output)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatal(info.Mode())
	}
	data, err := os.ReadFile(result.output)
	if err != nil {
		t.Fatal(err)
	}
	var snapshot terminalDiagnostics
	if err := json.Unmarshal(data, &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Width != 72 || snapshot.Height != 24 || snapshot.Mode != "fullscreen" || !strings.Contains(string(data), "visible terminal line") || strings.Contains(string(data), "unsent private draft") {
		t.Fatalf("unexpected debug snapshot: %s", data)
	}
}
