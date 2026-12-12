package codingtools

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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

func mutateFile(ctx context.Context, path string, run func() error) error {
	key, err := CanonicalMutationKey(path)
	if err != nil {
		return err
	}
	return mutateFileWithKey(ctx, key, run)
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

func writeTool(ctx context.Context, cwd string, raw json.RawMessage, _ func(string)) ([]agent.Block, error) {
	path, content, err := decodeWriteArgs(raw)
	if err != nil {
		return nil, err
	}
	target := resolvePath(cwd, path)
	var pre filePreImage
	err = mutateFile(ctx, target, func() error {
		if err := os.MkdirAll(filepath.Dir(target), 0o777); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		var preErr error
		if pre, preErr = readPreImage(target); preErr != nil {
			return preErr
		}
		if err := os.WriteFile(target, []byte(content), 0o666); err != nil {
			return err
		}
		return ctx.Err()
	})
	if err != nil {
		return nil, err
	}
	return writeSuccessResult(path, content, pre), nil
}

// filePreImage is the pre-write state of a write target. Content stays nil when
// the target exists but is too large or not valid UTF-8 to embed in a preview.
type filePreImage struct {
	exists  bool
	content *string
}

// readPreImage captures the current regular file at target for preview purposes.
func readPreImage(target string) (filePreImage, error) {
	info, err := os.Stat(target)
	if errors.Is(err, os.ErrNotExist) {
		return filePreImage{}, nil
	}
	if err != nil {
		return filePreImage{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxPreviewDiffBytes {
		return filePreImage{exists: true}, nil
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		return filePreImage{}, err
	}
	return newPreImage(raw), nil
}

func newPreImage(raw []byte) filePreImage {
	if len(raw) > maxPreviewDiffBytes || !utf8.Valid(raw) {
		return filePreImage{exists: true}
	}
	content := strings.TrimPrefix(string(raw), "\ufeff")
	return filePreImage{exists: true, content: &content}
}

func writeSuccessResult(path, content string, pre filePreImage) []agent.Block {
	output := &headOutput{maxLines: maxLines}
	for line := range strings.SplitSeq(strings.TrimSuffix(content, "\n"), "\n") {
		output.add(line, len(line))
		if output.limitedBy != "" {
			break
		}
	}
	var notice string
	if output.limitedBy != "" {
		notice = fmt.Sprintf("[Showing first %d lines of the written file]", output.lineCount)
	}
	preview := ToolPreview{Name: "write", Path: path, Content: output.text.String(), Notice: notice}
	switch {
	case !pre.exists:
		// A new file has no pre-image; an empty NewText marks it explicitly.
		if len(content) <= maxPreviewDiffBytes && utf8.ValidString(content) {
			preview.NewText = &content
		}
	case pre.content != nil && previewTextFits(*pre.content, content):
		preview.OldText, preview.NewText = pre.content, &content
	}
	return previewResult("Successfully wrote to "+path, preview)
}
