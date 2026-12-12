package orchestrate

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestBuildChildToolsDockerSandboxContextCancellation verifies that canceling
// the caller's context interrupts Docker sandbox initialization (`docker image inspect`)
// promptly for both `sandbox` and `worker` subagent modes instead of hanging up
// to the 15s inspect timeout on context.Background().
func TestBuildChildToolsDockerSandboxContextCancellation(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	workDir := t.TempDir()
	canonWork, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}

	for _, mode := range []string{"sandbox", "worker"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			binDir := t.TempDir()
			startedPath := filepath.Join(t.TempDir(), "docker-inspect-started")
			fakeDocker := filepath.Join(binDir, "docker")
			script := fmt.Sprintf("#!/bin/sh\n: > %q\nexec sleep 30\n", startedPath)
			if err := os.WriteFile(fakeDocker, []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

			mgr := NewTreeManager(TreeConfig{
				WorkDir:              canonWork,
				StateDir:             t.TempDir(),
				SessionDB:            filepath.Join(t.TempDir(), "session.sqlite"),
				ParentMode:           "workspace-write",
				ParentSandboxMode:    "workspace-write",
				ParentSandboxBackend: "docker",
				ParentSandboxImage:   "alpine:3.21",
				EnableV3Roles:        true,
				SchemaVersion:        3,
			})
			rec := SubagentRecord{
				ID:      "child-" + mode,
				Depth:   1,
				Mode:    mode,
				WorkDir: canonWork,
			}

			cancelCtx, cancel := context.WithCancel(t.Context())
			defer cancel()

			errCh := make(chan error, 1)
			go func() {
				_, closer, buildErr := mgr.buildChildToolsWithCloser(cancelCtx, nil, rec, mgr.config())
				if closer != nil {
					buildErr = errors.Join(buildErr, closer())
				}
				errCh <- buildErr
			}()

			// Wait until fake docker has actually started running.
			deadline := time.After(3 * time.Second)
			poll := time.NewTicker(10 * time.Millisecond)
			defer poll.Stop()
			for {
				if _, err := os.Stat(startedPath); err == nil {
					break
				}
				select {
				case err := <-errCh:
					t.Fatalf("builder exited before docker inspect: %v", err)
				case <-deadline:
					t.Fatal("fake docker inspect did not start within 3s")
				case <-poll.C:
				}
			}

			startCancel := time.Now()
			cancel()

			select {
			case buildErr := <-errCh:
				if !errors.Is(buildErr, context.Canceled) {
					t.Fatalf("expected context.Canceled, got %v", buildErr)
				}
				if elapsed := time.Since(startCancel); elapsed > 3*time.Second {
					t.Fatalf("cancellation took too long (%v), docker inspect may not have received runCtx", elapsed)
				}
			case <-time.After(4 * time.Second):
				t.Fatal("buildChildToolsWithCloser hung after context cancellation")
			}
		})
	}
}
