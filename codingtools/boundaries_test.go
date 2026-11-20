package codingtools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
)

func executeTool(t *testing.T, tool agent.Tool, input any) (string, error) {
	t.Helper()
	raw, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	blocks, err := tool.Execute(context.Background(), raw, nil)
	if err != nil {
		return "", err
	}
	return blocks[0].Text, nil
}

func writeFixture(t *testing.T, path, text string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestEditsShareQueueAcrossSymlinkAndCatalogs(t *testing.T) {
	dir := t.TempDir()
	real := filepath.Join(dir, "real")
	link := filepath.Join(dir, "alias")
	if err := os.Symlink("real", link); err != nil {
		t.Fatal(err)
	}
	key, err := mutationKey(real, 0)
	if err != nil {
		t.Fatal(err)
	}
	if alias, err := mutationKey(link, 0); err != nil || alias != key {
		t.Fatalf("dangling link key %q, target key %q, err %v", alias, key, err)
	}
	const count = 16
	var source strings.Builder
	for i := range count {
		fmt.Fprintf(&source, "old(%02d)\r\n", i)
	}
	writeFixture(t, real, source.String())
	first, err := New(dir, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(dir, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}
	tools := []agent.Tool{first[0], second[0]}
	paths := []string{"real", "alias"}
	results := make(chan error, count)
	var group sync.WaitGroup
	start := make(chan struct{})
	for i := range count {
		group.Go(func() {
			<-start
			raw := fmt.Sprintf(`{"path":%q,"edits":[{"oldText":"old(%02d)","newText":"new(%02d)"}]}`, paths[i%2], i, i)
			_, err := tools[i%2].Execute(context.Background(), json.RawMessage(raw), nil)
			results <- err
		})
	}
	close(start)
	group.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(real)
	want := strings.ReplaceAll(source.String(), "old", "new")
	if err != nil || string(data) != want {
		t.Fatalf("final content %q, want %q, error %v", data, want, err)
	}
	info, err := os.Lstat(link)
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("edit replaced symlink: %v, %v", info, err)
	}
}

func TestEditReportsPermissionBeforeMatching(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "locked")
	writeFixture(t, file, "actual")
	if err := os.Chmod(file, 0o400); err != nil {
		t.Fatal(err)
	}
	if os.Geteuid() == 0 {
		t.Skip("root can write a mode 0400 file")
	}
	tools, err := New(dir, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = executeTool(t, tools[0], map[string]any{"path": "locked", "oldText": "absent", "newText": "replacement"})
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("edit error = %v, want permission error", err)
	}
	data, err := os.ReadFile(file)
	if err != nil || string(data) != "actual" {
		t.Fatalf("read-only content %q, error %v", data, err)
	}
}

func TestBashTimeoutKillsBackgroundProcessAfterShellExit(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("requires bash")
	}
	dir := t.TempDir()
	tools, err := New(dir, []string{"bash"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = executeTool(t, tools[0], map[string]any{
		"command": "(sleep 0.5; printf leaked > survived) & exit 7",
		"timeout": 0.1,
	})
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "shell exited with code 7") {
		t.Fatalf("bash timeout: %v", err)
	}
	time.Sleep(550 * time.Millisecond)
	if _, err := os.Stat(filepath.Join(dir, "survived")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("background process created its marker: %v", err)
	}
}

func TestReadLargeFileAndContinue(t *testing.T) {
	dir := t.TempDir()
	writeFixture(t, filepath.Join(dir, "large"), strings.Repeat("short\n", 4000)+strings.Repeat("é", 2*1024*1024)+"\nafter")
	tools, err := New(dir, []string{"read"})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		args map[string]any
		want string
	}{
		{map[string]any{"path": "large"}, "Showing lines 1-2000 of 4002. Use offset=2001"},
		{map[string]any{"path": "large", "offset": 4001}, "Line 4001 is 4.0MB, exceeds 50.0KB"},
		{map[string]any{"path": "large", "offset": 4002}, "after"},
	} {
		got, err := executeTool(t, tools[0], test.args)
		if err != nil || !strings.Contains(got, test.want) {
			t.Errorf("read result has %d bytes, want %q, error %v", len(got), test.want, err)
		}
	}
}

func TestSearchWithRealExecutables(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "src"), 0o700); err != nil {
		t.Fatal(err)
	}
	writeFixture(t, filepath.Join(dir, ".gitignore"), "skipped.txt\n")
	writeFixture(t, filepath.Join(dir, "skipped.txt"), "needle")
	writeFixture(t, filepath.Join(dir, "src", ".hidden.txt"), "before\nneedle\nafter\n")
	tools, err := New(dir, []string{"grep", "find"})
	if err != nil {
		t.Fatal(err)
	}
	t.Run("ripgrep", func(t *testing.T) {
		if _, err := exec.LookPath("rg"); err != nil {
			t.Skip("requires rg")
		}
		got, err := executeTool(t, tools[0], map[string]any{"pattern": "needle", "glob": "./src/*.txt", "context": 1, "limit": 1})
		want := "src/.hidden.txt-1- before\nsrc/.hidden.txt:2: needle\nsrc/.hidden.txt-3- after"
		if err != nil || got != want {
			t.Fatalf("grep output %q, error %v", got, err)
		}
	})
	t.Run("fd", func(t *testing.T) {
		available := false
		for _, candidate := range []string{"fd", "fdfind"} {
			if exec.Command(candidate, "--version").Run() == nil {
				available = true
				break
			}
		}
		if !available {
			t.Skip("requires working fd or fdfind")
		}
		got, err := executeTool(t, tools[1], map[string]any{"pattern": "*.txt", "limit": 1})
		if err != nil || got != "src/.hidden.txt" {
			t.Fatalf("find output %q, error %v", got, err)
		}
	})
}
