package sdk

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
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
		return ctx, nil, errors.New("sdk: mutation key is empty")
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

// MutationQueueLen reports how many lock entries key currently has, including
// the active holder. Cross-package concurrency tests use it to observe queueing.
func MutationQueueLen(key string) int {
	mutations.Lock()
	defer mutations.Unlock()
	if queue := mutations.queues[key]; queue != nil {
		return queue.Len()
	}
	return 0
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
