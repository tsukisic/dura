package codingtools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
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

func TestFindFallbackWhenFDMissingOrBrokenShim(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "sub/deep"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(root, ".git/config"), []byte("ignored"), 0o644)
	_ = os.WriteFile(filepath.Join(root, "sub/deep/notes.md"), []byte("ok"), 0o644)
	_ = os.WriteFile(filepath.Join(root, "README.md"), []byte("ok"), 0o644)

	// 1. Broken fd shim on PATH (simulating unset mise fd shim).
	fakeBin := t.TempDir()
	brokenFD := filepath.Join(fakeBin, "fd")
	if err := os.WriteFile(brokenFD, []byte("#!/bin/sh\necho 'mise ERROR No version is set for shim: fd' >&2\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeBin)

	roBackend, err := NewRestrictedHostBackend(root, true)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := NewWithBackend(roBackend, []string{"find"})
	if err != nil {
		t.Fatal(err)
	}
	blocks, err := tools[0].Execute(context.Background(), json.RawMessage(`{"pattern":"*.md"}`), nil)
	if err != nil {
		t.Fatalf("find with broken fd shim failed: %v", err)
	}
	out := blocks[0].Text
	if !strings.Contains(out, "README.md") || !strings.Contains(out, "sub/deep/notes.md") {
		t.Fatalf("fallback find missed expected files: %q", out)
	}
	if strings.Contains(out, ".git") {
		t.Fatalf("fallback find should skip .git: %q", out)
	}

	// 2. Empty PATH (no fd at all) + nested ** glob.
	t.Setenv("PATH", t.TempDir())
	blocks, err = tools[0].Execute(context.Background(), json.RawMessage(`{"pattern":"sub/**/*.md"}`), nil)
	if err != nil {
		t.Fatalf("find with empty PATH failed: %v", err)
	}
	if strings.TrimSpace(blocks[0].Text) != "sub/deep/notes.md" {
		t.Fatalf("unexpected ** glob output: %q", blocks[0].Text)
	}
}

func TestLocalAndBackendDifferentialSemantics(t *testing.T) {
	dir := t.TempDir()
	// nil vs empty slice defaults: New(nil) -> 4, NewWithBackend(rw, nil) -> 7, empty non-nil -> 0
	localNil, err := New(dir, nil)
	if err != nil || len(localNil) != 4 {
		t.Fatalf("New(nil) = %d, err=%v; want 4", len(localNil), err)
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
	if err != nil || len(backendNil) != 7 {
		t.Fatalf("NewWithBackend(rw, nil) = %d, err=%v; want 7", len(backendNil), err)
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
	if _, err := localNil[2].Execute(context.Background(), json.RawMessage(`{"path":"local.txt","edits":[{"oldText":"beta","newText":"BETA"}]}`), nil); err != nil {
		t.Fatalf("local edit failed: %v", err)
	}
	if _, err := backendNil[2].Execute(context.Background(), json.RawMessage(`{"path":"backend.txt","edits":[{"oldText":"beta","newText":"BETA"}]}`), nil); err != nil {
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

	// Preserve existing permissions on atomic overwrite and create nested parent dirs.
	if err := b.WriteFile(context.Background(), "nested/sub/script.sh", []byte("#!/bin/sh\necho v1\n")); err != nil {
		t.Fatalf("initial WriteFile: %v", err)
	}
	scriptPath := filepath.Join(dir, "nested", "sub", "script.sh")
	if err := os.Chmod(scriptPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := b.WriteFile(context.Background(), "nested/sub/script.sh", []byte("#!/bin/sh\necho v2\n")); err != nil {
		t.Fatalf("overwrite WriteFile: %v", err)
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

	// Verify backendWrite emits the same ToolPreview (Content/Notice) as local writeTool.
	tools, err := NewWithBackend(b, []string{"write"})
	if err != nil {
		t.Fatal(err)
	}
	var longContent strings.Builder
	for i := range maxLines + 20 {
		fmt.Fprintf(&longContent, "row-%d\n", i)
	}
	args, _ := json.Marshal(map[string]string{"path": "preview.txt", "content": longContent.String()})
	blocks, err := tools[0].Execute(context.Background(), args, nil)
	if err != nil {
		t.Fatalf("backendWrite: %v", err)
	}
	preview, ok := DecodeToolPreview(blocks[0].ToolPreview, "write")
	if !ok {
		t.Fatalf("backendWrite missing ToolPreview in blocks: %+v", blocks)
	}
	if preview.Name != "write" || preview.Path != "preview.txt" || preview.Content == "" || !strings.Contains(preview.Notice, "Showing first") {
		t.Fatalf("unexpected backendWrite preview: %+v", preview)
	}
}

func TestRestrictedHostBackendPreservesExactPermsAndSymlinkBinding(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	b, err := NewRestrictedHostBackend(dir, false)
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
	if err := b.WriteFile(context.Background(), "wide.txt", []byte("v2\n")); err != nil {
		t.Fatalf("WriteFile 0666: %v", err)
	}
	if info, err := os.Stat(widePath); err != nil || info.Mode().Perm() != 0o666 {
		t.Fatalf("overwritten mode = %o, want 0666 (err=%v)", info.Mode().Perm(), err)
	}

	if err := b.EditFile(context.Background(), "wide.txt", func(in []byte) ([]byte, error) {
		return []byte(strings.ReplaceAll(string(in), "v2", "v3")), nil
	}); err != nil {
		t.Fatalf("EditFile 0666: %v", err)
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
	if err := b.WriteFile(context.Background(), "zero.txt", []byte("z2")); err != nil {
		t.Fatalf("WriteFile 0000: %v", err)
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

	tools, err := NewWithBackend(b, []string{"edit"})
	if err != nil {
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
		_, err := editTool.Execute(context.Background(), json.RawMessage(`{"path":"link.txt","oldText":"world","newText":"A"}`), nil)
		editDone <- err
	}()

	keyA, err := mutationKey(fileA, 0)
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
		mutations.Lock()
		q := mutations.queues[key]
		queued := q != nil && q.Len() >= want
		mutations.Unlock()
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
	for _, op := range []string{"write", "edit"} {
		t.Run(op, func(t *testing.T) {
			dir := t.TempDir()
			b, err := NewRestrictedHostBackend(dir, false)
			if err != nil {
				t.Fatal(err)
			}
			tools, err := NewWithBackend(b, []string{op})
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
				if op == "write" {
					raw = json.RawMessage(`{"path":"a.txt","content":"overwritten\n"}`)
				} else {
					raw = json.RawMessage(`{"path":"a.txt","oldText":"world","newText":"B"}`)
				}
				_, err := tl.Execute(context.Background(), raw, nil)
				opDone <- err
			}()

			keyA, err := mutationKey(fileA, 0)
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
	if err := b.WriteLockedRel(context.Background(), "pwn.txt", []byte("nope")); err == nil || !strings.Contains(err.Error(), "identity changed") {
		t.Fatalf("WriteLockedRel after root replacement = %v, want identity changed error", err)
	}
	if _, err := os.Stat(filepath.Join(other, "pwn.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("replaced root was unexpectedly written: stat err = %v", err)
	}
}
