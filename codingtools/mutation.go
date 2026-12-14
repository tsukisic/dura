package codingtools

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
)

// Separate tool catalogs share these queues. Each file's front entry owns the
// mutation until all filesystem operations for that entry have returned.
var mutations = struct {
	sync.Mutex
	queues map[string]*list.List
}{queues: make(map[string]*list.List)}

type mutationLockContextKey struct{}

// CanonicalMutationKey resolves the canonical path a mutation of path must
// serialize on, following symlinks where the target already exists.
func CanonicalMutationKey(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return mutationKey(absolute, 0)
}

// BoundMutationTarget returns the canonical path already locked in ctx.
func BoundMutationTarget(ctx context.Context) (string, bool) {
	key, ok := ctx.Value(mutationLockContextKey{}).(string)
	return key, ok
}

// LockMutationPath acquires the process-wide exclusive queue for key and binds
// it to the returned context. The release function must be called exactly once.
func LockMutationPath(ctx context.Context, key string) (context.Context, func(), error) {
	if err := ctx.Err(); err != nil {
		return ctx, nil, err
	}
	if key == "" {
		return ctx, nil, errors.New("codingtools: mutation key is empty")
	}
	mutations.Lock()
	queue := mutations.queues[key]
	if queue == nil {
		queue = list.New()
		mutations.queues[key] = queue
	}
	ready := make(chan struct{})
	entry := queue.PushBack(ready)
	if queue.Front() == entry {
		close(ready)
	}
	mutations.Unlock()

	release := func() {
		mutations.Lock()
		defer mutations.Unlock()
		ownsQueue := queue.Front() == entry
		queue.Remove(entry)
		if queue.Len() == 0 {
			delete(mutations.queues, key)
		} else if ownsQueue {
			close(queue.Front().Value.(chan struct{}))
		}
	}
	select {
	case <-ctx.Done():
	case <-ready:
	}
	if err := ctx.Err(); err != nil {
		release()
		return ctx, nil, err
	}
	return context.WithValue(ctx, mutationLockContextKey{}, key), release, nil
}

func mutateFileWithKey(ctx context.Context, key string, run func() error) error {
	if bound, ok := BoundMutationTarget(ctx); ok {
		if bound != key {
			return fmt.Errorf("codingtools: mutation of %q is bound to %q", key, bound)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return run()
	}
	_, release, err := LockMutationPath(ctx, key)
	if err != nil {
		return err
	}
	defer release()
	return run()
}

func mutationKey(path string, links int) (string, error) {
	key, err := filepath.EvalSymlinks(path)
	if err == nil {
		return key, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	// A dangling symlink and the not-yet-created destination must also
	// serialize once a write creates that destination.
	if destination, linkErr := os.Readlink(path); linkErr == nil {
		if links == 40 {
			return "", fmt.Errorf("too many symbolic links resolving %s", path)
		}
		if !filepath.IsAbs(destination) {
			destination = filepath.Join(filepath.Dir(path), destination)
		}
		return mutationKey(destination, links+1)
	}
	// Resolve the existing parent even before a write creates its target.
	parent := filepath.Dir(path)
	if parent == path {
		return path, nil
	}
	key, err = mutationKey(parent, links)
	if err != nil {
		return "", err
	}
	return filepath.Join(key, filepath.Base(path)), nil
}

// overwriteInParent captures a bounded preview and atomically replaces the file
// under the same pinned parent used for targeted edits.
func overwriteInParent(ctx context.Context, parent *os.Root, base, path, content string) ([]agent.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var before *string
	info, err := parent.Lstat(base)
	exists := err == nil
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, err
	case !info.Mode().IsRegular():
		return nil, fmt.Errorf("cannot overwrite %s: expected a regular file", path)
	case info.Size() <= maxPreviewDiffBytes:
		f, err := openFileNoFollow(parent, base, os.O_RDONLY)
		if errors.Is(err, os.ErrPermission) {
			break
		}
		if err != nil {
			return nil, err
		}
		raw, err := io.ReadAll(io.LimitReader(f, maxPreviewDiffBytes+1))
		if err := errors.Join(err, f.Close()); err != nil {
			return nil, err
		}
		if len(raw) <= maxPreviewDiffBytes && utf8.Valid(raw) {
			text := string(raw)
			before = &text
		}
	}
	var perm os.FileMode
	if exists {
		perm = info.Mode().Perm()
	}
	if err := atomicWriteInParentRoot(ctx, parent, base, []byte(content), perm, exists); err != nil {
		return nil, err
	}

	preview := ToolPreview{Name: "edit", Path: path, StartLine: 1}
	if !exists || before != nil {
		oldText := ""
		if before != nil {
			oldText = *before
		}
		if previewTextFits(oldText, content) {
			preview.OldText, preview.NewText = before, &content
		}
		preview.Diff = editDiff(oldText, content, []editSpan{{0, len(oldText), 0, len(content)}})
	}
	return previewResult("Successfully wrote to "+path, preview), nil
}
