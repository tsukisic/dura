package codingtools

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
)

func TestWriteAndEditSharePathQueue(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dir := t.TempDir()
	same := filepath.Join(dir, "same")
	other := filepath.Join(dir, "other")
	writeFixture(t, same, "original")
	writeFixture(t, other, "independent")
	tools, err := New(dir, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}
	key, err := mutationKey(same, 0)
	if err != nil {
		t.Fatal(err)
	}
	locked, release := make(chan struct{}), make(chan struct{})
	lockDone := make(chan error, 1)
	go func() {
		lockDone <- mutateFile(ctx, same, func() error {
			close(locked)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-locked:
	case <-ctx.Done():
		t.Fatal("could not hold the path queue")
	}
	run := func(tool agent.Tool, args map[string]any) <-chan error {
		t.Helper()
		raw, err := json.Marshal(args)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := tool.Execute(ctx, raw, nil)
			done <- err
		}()
		return done
	}
	waitQueued := func(count int) {
		t.Helper()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			mutations.Lock()
			queue := mutations.queues[key]
			ready := queue != nil && queue.Len() == count
			mutations.Unlock()
			if ready {
				return
			}
			select {
			case <-ticker.C:
			case <-ctx.Done():
				t.Fatalf("path queue never reached %d entries", count)
			}
		}
	}
	requireDone := func(done <-chan error) {
		t.Helper()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("tool did not complete")
		}
	}
	requireContent := func(path, want string) {
		t.Helper()
		got, err := os.ReadFile(path)
		if err != nil || string(got) != want {
			t.Fatalf("%s content = %q, error = %v", filepath.Base(path), got, err)
		}
	}

	longText := strings.Repeat("long text\n", 1024)
	writeDone := run(tools[0], map[string]any{"path": "same", "content": fmt.Sprintf("start\n%s", longText)})
	waitQueued(2)
	editDone := run(tools[0], map[string]any{"path": "./same", "edits": []map[string]string{{"oldText": longText, "newText": "end\n"}}})
	waitQueued(3)
	requireDone(run(tools[0], map[string]any{"path": "other", "edits": []map[string]string{{"oldText": "independent", "newText": "done"}}}))
	requireContent(other, "done")
	requireContent(same, "original")

	close(release)
	requireDone(lockDone)
	requireDone(writeDone)
	requireDone(editDone)
	requireContent(same, "start\nend\n")
}

func mutateFile(ctx context.Context, path string, run func() error) error {
	key, err := CanonicalMutationKey(path)
	if err != nil {
		return err
	}
	return mutateFileWithKey(ctx, key, run)
}
