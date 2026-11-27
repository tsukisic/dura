package codingtools

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRestrictedBackendBlocksPathAndSymlinkEscapes(t *testing.T) {
	base := t.TempDir()
	work := filepath.Join(base, "work")
	outside := filepath.Join(base, "secret.txt")
	if err := os.MkdirAll(work, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outside, []byte("TOP_SECRET"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(work, "hello.txt"), []byte("hello world\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Create symlink inside work pointing outside, and a dangling symlink pointing outside.
	if err := os.Symlink(outside, filepath.Join(work, "escape_link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(base, "new_outside.txt"), filepath.Join(work, "dangling_escape")); err != nil {
		t.Fatal(err)
	}

	b, err := NewRestrictedHostBackend(work, false)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := NewWithBackend(b, nil)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]backendTool{}
	for _, tl := range tools {
		byName[tl.Spec().Name] = tl.(backendTool)
	}

	escapePaths := []string{
		outside,
		"/etc/passwd",
		"~/secret",
		"../secret.txt",
		"sub/../../secret.txt",
		"escape_link",
		"dangling_escape",
	}
	for _, p := range escapePaths {
		raw, _ := json.Marshal(map[string]string{"path": p})
		if _, err := byName["read"].Execute(context.Background(), raw, nil); err == nil {
			t.Errorf("read should reject escape path %q", p)
		}
		wraw, _ := json.Marshal(map[string]string{"path": p, "content": "pwn"})
		if _, err := byName["write"].Execute(context.Background(), wraw, nil); err == nil {
			t.Errorf("write should reject escape path %q", p)
		}
		lsraw, _ := json.Marshal(map[string]string{"path": p})
		if _, err := byName["ls"].Execute(context.Background(), lsraw, nil); err == nil {
			t.Errorf("ls should reject escape path %q", p)
		}
	}

	// Legitimate relative read/write/edit succeed inside work.
	blocks, err := byName["read"].Execute(context.Background(), json.RawMessage(`{"path":"hello.txt"}`), nil)
	if err != nil || len(blocks) == 0 || !strings.Contains(blocks[0].Text, "hello world") {
		t.Fatalf("legitimate read failed: %+v err=%v", blocks, err)
	}
	if _, err := byName["write"].Execute(context.Background(), json.RawMessage(`{"path":"sub/new.txt","content":"abc\n"}`), nil); err != nil {
		t.Fatalf("legitimate write failed: %v", err)
	}
	if _, err := byName["edit"].Execute(context.Background(), json.RawMessage(`{"path":"sub/new.txt","oldText":"abc","newText":"xyz"}`), nil); err != nil {
		t.Fatalf("legitimate edit failed: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(work, "sub/new.txt"))
	if err != nil || string(got) != "xyz\n" {
		t.Fatalf("unexpected edited content: %q err=%v", string(got), err)
	}
}

func TestTwoStageCapabilityConvergence(t *testing.T) {
	dir := t.TempDir()
	roNames, err := ToolNames(ModeReadOnly)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range roNames {
		if n == "write" || n == "edit" || n == "bash" {
			t.Fatalf("ModeReadOnly must not include %q", n)
		}
	}

	roBackend, err := NewRestrictedHostBackend(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewWithBackend(roBackend, []string{"read", "bash"}); err == nil {
		t.Fatal("read-only backend must reject bash tool")
	}
	roTools, err := NewWithBackend(roBackend, roNames)
	if err != nil || len(roTools) != 4 {
		t.Fatalf("expected 4 read-only tools, got %d err=%v", len(roTools), err)
	}
}
