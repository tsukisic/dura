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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/sdk"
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
		if _, err := byName["edit"].Execute(context.Background(), wraw, nil); err == nil {
			t.Errorf("write should reject escape path %q", p)
		}

	}

	// Legitimate relative read/edit succeed inside work.
	blocks, err := byName["read"].Execute(context.Background(), json.RawMessage(`{"path":"hello.txt"}`), nil)
	if err != nil || len(blocks) == 0 || !strings.Contains(blocks[0].Text, "hello world") {
		t.Fatalf("legitimate read failed: %+v err=%v", blocks, err)
	}
	if _, err := byName["edit"].Execute(context.Background(), json.RawMessage(`{"path":"sub/new.txt","content":"abc\n"}`), nil); err != nil {
		t.Fatalf("legitimate write failed: %v", err)
	}
	if _, err := byName["edit"].Execute(context.Background(), json.RawMessage(`{"path":"sub/new.txt","edits":[{"oldText":"abc","newText":"xyz"}]}`), nil); err != nil {
		t.Fatalf("legitimate edit failed: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(work, "sub/new.txt"))
	if err != nil || string(got) != "xyz\n" {
		t.Fatalf("unexpected edited content: %q err=%v", string(got), err)
	}
}

func TestTwoStageCapabilityConvergence(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	roNames, err := ToolNames(ModeReadOnly)
	if err != nil || !slices.Equal(roNames, []string{"read", "bash"}) {
		t.Fatalf("read-only tool names = %v, err = %v", roNames, err)
	}
	roBackend, err := NewRestrictedHostBackend(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewWithBackend(roBackend, roNames); err == nil {
		t.Fatal("read-only backend without a runner must reject explicit bash")
	}
	if _, err := roBackend.RunCommand(t.Context(), "true", 0, nil); !errors.Is(err, ErrSandboxUnavailable) {
		t.Fatalf("read-only RunCommand without sandbox = %v", err)
	}
	tools, err := NewWithBackend(roBackend, nil)
	if err != nil || len(tools) != 1 || tools[0].Spec().Name != "read" {
		t.Fatalf("expected read-only fallback, got %v, err = %v", tools, err)
	}
}

func TestLocalAndBackendDifferentialSemantics(t *testing.T) {
	dir := t.TempDir()
	// nil selects defaults, empty non-nil selects no tools
	localNil, err := New(dir, nil)
	if err != nil || len(localNil) != 3 {
		t.Fatalf("New(nil) = %d, err=%v; want 3", len(localNil), err)
	}
	localEmpty, err := New(dir, []string{})
	if err != nil || len(localEmpty) != 0 {
		t.Fatalf("New(empty) = %d, err=%v; want 0", len(localEmpty), err)
	}
	rwBackend, err := NewRestrictedHostBackend(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	backendNil, err := NewWithBackend(rwBackend, nil)
	if err != nil || len(backendNil) != 3 {
		t.Fatalf("NewWithBackend(rw, nil) = %d, err=%v; want 3", len(backendNil), err)
	}
	backendEmpty, err := NewWithBackend(rwBackend, []string{})
	if err != nil || len(backendEmpty) != 0 {
		t.Fatalf("NewWithBackend(rw, empty) = %d, err=%v; want 0", len(backendEmpty), err)
	}

	// Host local read supports absolute outside paths and PNG image attachments; backend rejects outside paths.
	outside := filepath.Join(t.TempDir(), "dot.png")
	// Minimal valid 1x1 PNG header + body
	pngBytes := []byte{
		0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
		0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
		0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
		0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
		0xde, 0x00, 0x00, 0x00, 0x0c, 0x49, 0x44, 0x41,
		0x54, 0x08, 0xd7, 0x63, 0xf8, 0xcf, 0xc0, 0x00,
		0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xdd, 0x8d,
		0xb0, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e,
		0x44, 0xae, 0x42, 0x60, 0x82,
	}
	if err := os.WriteFile(outside, pngBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	rawOutside, _ := json.Marshal(map[string]string{"path": outside})
	blocks, err := localNil[0].Execute(context.Background(), rawOutside, nil)
	if err != nil {
		t.Fatalf("local read of outside PNG failed: %v", err)
	}
	foundImage := false
	for _, b := range blocks {
		if b.Type == "image" && b.MIMEType == "image/png" {
			foundImage = true
		}
	}
	if !foundImage {
		t.Fatalf("expected image/png block from local read, got %+v", blocks)
	}
	if _, err := backendNil[0].Execute(context.Background(), rawOutside, nil); err == nil {
		t.Fatalf("restricted backend read must reject outside path %q", outside)
	}

	// Verify shared BOM-preserving edit semantics produce identical output on local vs backend.
	bomText := "\ufeffalpha\r\nbeta\r\n"
	if err := os.WriteFile(filepath.Join(dir, "local.txt"), []byte(bomText), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "backend.txt"), []byte(bomText), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := localNil[1].Execute(context.Background(), json.RawMessage(`{"path":"local.txt","edits":[{"oldText":"beta","newText":"BETA"}]}`), nil); err != nil {
		t.Fatalf("local edit failed: %v", err)
	}
	if _, err := backendNil[1].Execute(context.Background(), json.RawMessage(`{"path":"backend.txt","edits":[{"oldText":"beta","newText":"BETA"}]}`), nil); err != nil {
		t.Fatalf("backend edit failed: %v", err)
	}
	gotLocal, _ := os.ReadFile(filepath.Join(dir, "local.txt"))
	gotBackend, _ := os.ReadFile(filepath.Join(dir, "backend.txt"))
	if string(gotLocal) != "\ufeffalpha\r\nBETA\r\n" || string(gotBackend) != string(gotLocal) {
		t.Fatalf("BOM/CRLF edit mismatch: local=%q backend=%q", string(gotLocal), string(gotBackend))
	}
}

func TestConcurrentBackendEditSerializedNoLostUpdates(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	const workers = 16
	var initial strings.Builder
	for i := range workers {
		fmt.Fprintf(&initial, "line-%02d=old\n", i)
	}
	target := filepath.Join(dir, "shared.txt")
	if err := os.WriteFile(target, []byte(initial.String()), 0o644); err != nil {
		t.Fatal(err)
	}

	b, err := NewRestrictedHostBackend(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := NewWithBackend(b, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}
	editTool := tools[0]

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			args, _ := json.Marshal(map[string]any{
				"path": "shared.txt",
				"edits": []map[string]string{{
					"oldText": fmt.Sprintf("line-%02d=old", idx),
					"newText": fmt.Sprintf("line-%02d=new", idx),
				}},
			})
			_, execErr := editTool.Execute(context.Background(), args, nil)
			errs <- execErr
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent backendEdit failed: %v", err)
		}
	}

	gotBytes, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	got := string(gotBytes)
	for i := range workers {
		want := fmt.Sprintf("line-%02d=new", i)
		if !strings.Contains(got, want) {
			t.Fatalf("lost concurrent edit %q in final content:\n%s", want, got)
		}
	}
}

func TestRestrictedHostBackendAtomicWriteAndPreview(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	b, err := NewRestrictedHostBackend(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := NewWithBackend(b, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}

	// Preserve existing permissions on atomic overwrite and create nested parent dirs.
	if _, err := executeTool(t, tools[0], map[string]string{"path": "nested/sub/script.sh", "content": "#!/bin/sh\necho v1\n"}); err != nil {
		t.Fatalf("initial content edit: %v", err)
	}
	scriptPath := filepath.Join(dir, "nested", "sub", "script.sh")
	if err := os.Chmod(scriptPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := executeTool(t, tools[0], map[string]string{"path": "nested/sub/script.sh", "content": "#!/bin/sh\necho v2\n"}); err != nil {
		t.Fatalf("overwrite content edit: %v", err)
	}
	info, err := os.Stat(scriptPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o755 {
		t.Fatalf("overwritten mode = %o, want 0755", info.Mode().Perm())
	}
	data, err := os.ReadFile(scriptPath)
	if err != nil || string(data) != "#!/bin/sh\necho v2\n" {
		t.Fatalf("overwritten content = %q, %v", string(data), err)
	}
	entries, err := os.ReadDir(filepath.Dir(scriptPath))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".dura-write-") {
			t.Fatalf("leftover temp file %q after atomic write", e.Name())
		}
	}

	// Large content edits still expose a bounded diff.
	var longContent strings.Builder
	for i := range maxLines + 20 {
		fmt.Fprintf(&longContent, "row-%d\n", i)
	}
	args, _ := json.Marshal(map[string]string{"path": "preview.txt", "content": longContent.String()})
	blocks, err := tools[0].Execute(context.Background(), args, nil)
	if err != nil {
		t.Fatalf("content edit: %v", err)
	}
	preview, ok := DecodeToolPreview(blocks[0].ToolPreview, "edit")
	if !ok {
		t.Fatalf("content edit missing ToolPreview in blocks: %+v", blocks)
	}
	if preview.Name != "edit" || preview.Path != "preview.txt" || !strings.Contains(preview.Diff, "Diff truncated") {
		t.Fatalf("unexpected content edit preview: %+v", preview)
	}
}

func TestRestrictedHostBackendPreservesExactPermsAndSymlinkBinding(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	b, err := NewRestrictedHostBackend(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := NewWithBackend(b, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}

	// Verify explicit Chmod restores exact existing mode bypassing process umask (e.g. 0666 and 0000).
	widePath := filepath.Join(dir, "wide.txt")
	if err := os.WriteFile(widePath, []byte("v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(widePath, 0o666); err != nil {
		t.Fatal(err)
	}
	if _, err := executeTool(t, tools[0], map[string]string{"path": "wide.txt", "content": "v2\n"}); err != nil {
		t.Fatalf("content edit 0666: %v", err)
	}
	if info, err := os.Stat(widePath); err != nil || info.Mode().Perm() != 0o666 {
		t.Fatalf("overwritten mode = %o, want 0666 (err=%v)", info.Mode().Perm(), err)
	}

	if _, err := tools[0].Execute(t.Context(), json.RawMessage(`{"path":"wide.txt","edits":[{"oldText":"v2","newText":"v3"}]}`), nil); err != nil {
		t.Fatalf("targeted edit 0666: %v", err)
	}
	if info, err := os.Stat(widePath); err != nil || info.Mode().Perm() != 0o666 {
		t.Fatalf("edited mode = %o, want 0666 (err=%v)", info.Mode().Perm(), err)
	}

	// Preserve 0000 permissions on atomic overwrite (not silently promoted to 0644).
	zeroPath := filepath.Join(dir, "zero.txt")
	if err := os.WriteFile(zeroPath, []byte("z1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(zeroPath, 0o000); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(zeroPath, 0o600) }()
	if _, err := executeTool(t, tools[0], map[string]string{"path": "zero.txt", "content": "z2"}); err != nil {
		t.Fatalf("content edit 0000: %v", err)
	}
	if info, err := os.Stat(zeroPath); err != nil || info.Mode().Perm() != 0o000 {
		t.Fatalf("overwritten 0000 mode = %o, want 0000 (err=%v)", info.Mode().Perm(), err)
	}

	// Verify backendEdit binds read+write to the resolved target even when a symlink is
	// retargeted while waiting in the mutation queue for the original target.
	fileA := filepath.Join(dir, "a.txt")
	fileB := filepath.Join(dir, "b.txt")
	linkPath := filepath.Join(dir, "link.txt")
	if err := os.WriteFile(fileA, []byte("hello world\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fileB, []byte("hello world\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(fileA, linkPath); err != nil {
		t.Fatal(err)
	}

	editTool := tools[0]

	lockHeld := make(chan struct{})
	releaseLock := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseLock) }) }
	defer release()

	holdDone := make(chan error, 1)
	go func() {
		holdDone <- mutateFile(context.Background(), fileA, func() error {
			close(lockHeld)
			<-releaseLock
			return nil
		})
	}()
	<-lockHeld

	editDone := make(chan error, 1)
	go func() {
		_, err := editTool.Execute(context.Background(), json.RawMessage(`{"path":"link.txt","edits":[{"oldText":"world","newText":"A"}]}`), nil)
		editDone <- err
	}()

	keyA, err := sdk.CanonicalMutationKey(fileA)
	if err != nil {
		t.Fatal(err)
	}
	waitMutationQueueLen(t, keyA, 2, editDone)
	if err := os.Remove(linkPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(fileB, linkPath); err != nil {
		t.Fatal(err)
	}
	release()

	if err := <-holdDone; err != nil {
		t.Fatal(err)
	}
	if err := <-editDone; err != nil {
		t.Fatalf("backendEdit on retargeted symlink: %v", err)
	}
	gotA, _ := os.ReadFile(fileA)
	gotB, _ := os.ReadFile(fileB)
	if string(gotA) != "hello A\n" || string(gotB) != "hello world\n" {
		t.Fatalf("symlink retarget escaped lock binding: a.txt=%q b.txt=%q", string(gotA), string(gotB))
	}
}

func waitMutationQueueLen(t *testing.T, key string, want int, earlyDone <-chan error) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		queued := sdk.MutationQueueLen(key) >= want
		if queued {
			return
		}
		select {
		case err := <-earlyDone:
			t.Fatalf("operation exited before entering mutation queue %q: %v", key, err)
		case <-deadline:
			t.Fatalf("timed out waiting for mutation queue %q to reach len >= %d", key, want)
		case <-ticker.C:
		}
	}
}

func TestBackendWriteAndEditRejectInPlaceSymlinkSwapAfterLock(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, op := range []string{"content", "edits"} {
		t.Run(op, func(t *testing.T) {
			dir := t.TempDir()
			b, err := NewRestrictedHostBackend(dir, false)
			if err != nil {
				t.Fatal(err)
			}
			tools, err := NewWithBackend(b, []string{"edit"})
			if err != nil {
				t.Fatal(err)
			}
			tl := tools[0]

			fileA := filepath.Join(dir, "a.txt")
			fileB := filepath.Join(dir, "b.txt")
			if err := os.WriteFile(fileA, []byte("hello world\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(fileB, []byte("hello world\n"), 0o644); err != nil {
				t.Fatal(err)
			}

			lockHeld := make(chan struct{})
			releaseLock := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseLock) }) }
			defer release()

			holdDone := make(chan error, 1)
			go func() {
				holdDone <- mutateFile(context.Background(), fileA, func() error {
					close(lockHeld)
					<-releaseLock
					return nil
				})
			}()
			<-lockHeld

			opDone := make(chan error, 1)
			go func() {
				var raw json.RawMessage
				if op == "content" {
					raw = json.RawMessage(`{"path":"a.txt","content":"overwritten\n"}`)
				} else {
					raw = json.RawMessage(`{"path":"a.txt","edits":[{"oldText":"world","newText":"B"}]}`)
				}
				_, err := tl.Execute(context.Background(), raw, nil)
				opDone <- err
			}()

			keyA, err := sdk.CanonicalMutationKey(fileA)
			if err != nil {
				t.Fatal(err)
			}
			waitMutationQueueLen(t, keyA, 2, opDone)

			// Swap a.txt itself into a symlink pointing to b.txt while op waits on a.txt's lock.
			if err := os.Remove(fileA); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(fileB, fileA); err != nil {
				t.Fatal(err)
			}
			release()

			if err := <-holdDone; err != nil {
				t.Fatal(err)
			}
			if err := <-opDone; err == nil {
				t.Fatalf("%s unexpectedly succeeded after in-place symlink swap of locked target", op)
			}
			gotB, err := os.ReadFile(fileB)
			if err != nil || string(gotB) != "hello world\n" {
				t.Fatalf("%s mutated swapped symlink destination b.txt: %q (err=%v)", op, string(gotB), err)
			}
		})
	}
}

func TestRestrictedHostBackendRejectsReplacedWorkspaceRootIdentity(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	parent := t.TempDir()
	work := filepath.Join(parent, "work")
	other := filepath.Join(parent, "other")
	if err := os.MkdirAll(work, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(other, 0o755); err != nil {
		t.Fatal(err)
	}
	b, err := NewRestrictedHostBackend(work, false)
	if err != nil {
		t.Fatal(err)
	}

	// Replace workspace root directory with a symlink to other after authorization.
	if err := os.Remove(work); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(other, work); err != nil {
		t.Fatal(err)
	}
	if _, err := b.OverwriteLockedRel(t.Context(), "pwn.txt", "pwn.txt", "nope"); err == nil || !strings.Contains(err.Error(), "identity changed") {
		t.Fatalf("OverwriteLockedRel after root replacement = %v, want identity changed error", err)
	}
	if _, err := os.Stat(filepath.Join(other, "pwn.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("replaced root was unexpectedly written: stat err = %v", err)
	}
}

func TestRestrictedHostBackendTimeoutExitObserved(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("requires bash")
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_SSH_COMMAND", "ssh")

	assertTimeoutBehavior := func(t *testing.T, backend Backend, dir string, pidNamespaced bool) {
		t.Helper()

		t.Run("shell exits nonzero while background process holds output open", func(t *testing.T) {
			raw := json.RawMessage(`{"command":"echo hi; (sleep 0.8; printf leaked > survived_tool) & exit 7","timeout":0.25}`)
			_, err := backendBash(t.Context(), backend, raw, nil)
			if err == nil {
				t.Fatal("expected error from backendBash")
			}
			if !strings.Contains(err.Error(), "hi") {
				t.Fatalf("backendBash err = %q, want captured stdout", err.Error())
			}
			if pidNamespaced {
				// Under Linux bwrap --unshare-pid, exiting PID 1 reaps all children in the
				// PID namespace immediately so stdout/stderr close without timing out.
				if errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("bwrap PID-namespaced shell should exit without timeout, got %v", err)
				}
				if !strings.Contains(err.Error(), "Command exited with code 7") {
					t.Fatalf("backendBash err = %q, want exit code 7", err.Error())
				}
			} else {
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("backendBash err = %v, want context.DeadlineExceeded", err)
				}
				if !strings.Contains(err.Error(), "Command timed out after 0.25 seconds") {
					t.Fatalf("backendBash err = %q, want timeout prefix", err.Error())
				}
				const wantDiag = "The shell exited with code 7, but background processes it started kept the output open until the timeout."
				if !strings.Contains(err.Error(), wantDiag) {
					t.Fatalf("backendBash err = %q, want %q", err.Error(), wantDiag)
				}
			}

			res, runErr := backend.RunCommand(t.Context(), "echo hi; (sleep 0.8; printf leaked > survived_direct) & exit 7", 250*time.Millisecond, nil)
			if runErr != nil {
				t.Fatalf("RunCommand returned unexpected error: %v", runErr)
			}
			if pidNamespaced {
				if res.TimedOut || res.Canceled || res.Interrupted != nil {
					t.Fatalf("bwrap PID-namespaced RunCommand flags = %+v, want clean exit without timeout", res)
				}
			} else {
				if !res.TimedOut || res.Canceled || !errors.Is(res.Interrupted, context.DeadlineExceeded) {
					t.Fatalf("RunCommand timeout flags = %+v, want TimedOut=true Canceled=false DeadlineExceeded", res)
				}
			}
			if !res.ExitObserved || res.ExitCode != 7 {
				t.Fatalf("RunCommand exit = (observed=%v, code=%d), want (true, 7)", res.ExitObserved, res.ExitCode)
			}
			if !strings.Contains(res.Output, "hi") {
				t.Fatalf("RunCommand output = %q, want hi", res.Output)
			}

			// Wait past the 0.8s background sleep to confirm both background process groups were killed.
			time.Sleep(700 * time.Millisecond)
			for _, marker := range []string{"survived_tool", "survived_direct"} {
				if _, statErr := os.Stat(filepath.Join(dir, marker)); !errors.Is(statErr, fs.ErrNotExist) {
					t.Fatalf("background process leaked and created %s (stat err=%v)", marker, statErr)
				}
			}
		})

		t.Run("shell exits zero while background process holds output open", func(t *testing.T) {
			raw := json.RawMessage(`{"command":"echo ok; (sleep 0.8; printf leaked > survived_zero) & exit 0","timeout":0.25}`)
			out, err := backendBash(t.Context(), backend, raw, nil)
			if pidNamespaced {
				if err != nil {
					t.Fatalf("bwrap PID-namespaced backendBash(exit 0) err = %v, want nil", err)
				}
				if len(out) == 0 || !strings.Contains(out[0].Text, "ok") {
					t.Fatalf("bwrap PID-namespaced backendBash(exit 0) out = %+v, want ok", out)
				}
			} else {
				if err == nil {
					t.Fatal("expected timeout error from backendBash")
				}
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("backendBash err = %v, want context.DeadlineExceeded", err)
				}
				const wantDiag = "The shell exited with code 0, but background processes it started kept the output open until the timeout."
				if !strings.Contains(err.Error(), wantDiag) {
					t.Fatalf("backendBash err = %q, want %q", err.Error(), wantDiag)
				}
			}

			time.Sleep(700 * time.Millisecond)
			if _, statErr := os.Stat(filepath.Join(dir, "survived_zero")); !errors.Is(statErr, fs.ErrNotExist) {
				t.Fatalf("background process leaked and created survived_zero (stat err=%v)", statErr)
			}
		})

		t.Run("normal timeout when shell hangs without exiting", func(t *testing.T) {
			res, runErr := backend.RunCommand(t.Context(), "sleep 30", 200*time.Millisecond, nil)
			if runErr != nil {
				t.Fatalf("RunCommand returned unexpected error: %v", runErr)
			}
			if !res.TimedOut || res.Canceled || !errors.Is(res.Interrupted, context.DeadlineExceeded) {
				t.Fatalf("RunCommand timeout flags = %+v, want TimedOut=true Canceled=false DeadlineExceeded", res)
			}
			if res.ExitObserved || res.ExitCode != 0 {
				t.Fatalf("RunCommand exit = (observed=%v, code=%d), want (false, 0)", res.ExitObserved, res.ExitCode)
			}

			raw := json.RawMessage(`{"command":"sleep 30","timeout":0.2}`)
			_, err := backendBash(t.Context(), backend, raw, nil)
			if err == nil {
				t.Fatal("expected timeout error from backendBash")
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("backendBash err = %v, want context.DeadlineExceeded", err)
			}
			if !strings.Contains(err.Error(), "Command timed out after 0.2 seconds") {
				t.Fatalf("backendBash err = %q, want timeout message", err.Error())
			}
			if strings.Contains(err.Error(), "The shell exited with code") {
				t.Fatalf("backendBash err = %q, must not report shell exit when shell hung", err.Error())
			}
		})

		t.Run("normal exit sets ExitObserved", func(t *testing.T) {
			res, err := backend.RunCommand(t.Context(), "echo done; exit 0", 5*time.Second, nil)
			if err != nil {
				t.Fatalf("RunCommand(exit 0): %v", err)
			}
			if res.TimedOut || res.Canceled || res.Interrupted != nil || !res.ExitObserved || res.ExitCode != 0 {
				t.Fatalf("RunCommand(exit 0) = %+v, want ExitObserved=true ExitCode=0", res)
			}

			res, err = backend.RunCommand(t.Context(), "exit 7", 5*time.Second, nil)
			if err != nil {
				t.Fatalf("RunCommand(exit 7): %v", err)
			}
			if res.TimedOut || res.Canceled || res.Interrupted != nil || !res.ExitObserved || res.ExitCode != 7 {
				t.Fatalf("RunCommand(exit 7) = %+v, want ExitObserved=true ExitCode=7", res)
			}
		})
	}

	t.Run("direct host backend", func(t *testing.T) {
		dir := t.TempDir()
		backend, err := NewRestrictedHostBackend(dir, false)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if closeErr := backend.Close(); closeErr != nil {
				t.Errorf("close backend: %v", closeErr)
			}
		}()
		assertTimeoutBehavior(t, backend, dir, false)
	})

	t.Run("OS sandbox runner backend", func(t *testing.T) {
		dir := t.TempDir()
		canonDir, err := filepath.EvalSymlinks(dir)
		if err != nil {
			t.Fatal(err)
		}
		policy := SandboxPolicy{
			Root:          canonDir,
			WritableRoots: []string{canonDir, os.TempDir()},
			AllowNetwork:  false,
			AllowFallback: false,
		}
		norm, err := NormalizeSandboxPolicy(policy)
		if err != nil {
			t.Fatalf("NormalizeSandboxPolicy: %v", err)
		}
		runner, err := NewOSSandboxRunner(norm)
		if errors.Is(err, ErrSandboxUnavailable) {
			t.Skipf("OS sandbox runner unavailable on this host: %v", err)
		}
		if err != nil {
			t.Fatalf("NewOSSandboxRunner: %v", err)
		}
		backend, err := NewRestrictedHostBackendWithSandbox(canonDir, false, runner, policy)
		if err != nil {
			if closeErr := runner.Close(); closeErr != nil {
				t.Errorf("close runner: %v", closeErr)
			}
			t.Fatalf("NewRestrictedHostBackendWithSandbox: %v", err)
		}
		defer func() {
			if closeErr := backend.Close(); closeErr != nil {
				t.Errorf("close backend: %v", closeErr)
			}
		}()
		assertTimeoutBehavior(t, backend, canonDir, runner.Kind() == "bwrap")
	})
}
