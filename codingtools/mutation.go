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

	"github.com/tsukisic/gopi/agent"
)

// Separate tool catalogs share these queues. Each file's front entry owns the
// mutation until all filesystem operations for that entry have returned.
var mutations = struct {
	sync.Mutex
	queues map[string]*list.List
}{queues: make(map[string]*list.List)}

func mutateFile(ctx context.Context, path string, run func() error) error {
	mutations.Lock()
	key, err := mutationKey(path, 0)
	if err != nil {
		mutations.Unlock()
		return err
	}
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

	defer func() {
		mutations.Lock()
		defer mutations.Unlock()
		ownsQueue := queue.Front() == entry
		queue.Remove(entry)
		if queue.Len() == 0 {
			delete(mutations.queues, key)
		} else if ownsQueue {
			close(queue.Front().Value.(chan struct{}))
		}
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ready:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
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
	var args struct {
		Path    *string
		Content *string
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	path, err := requireString(args.Path, "path")
	if err != nil {
		return nil, err
	}
	content, err := requireString(args.Content, "content")
	if err != nil {
		return nil, err
	}
	target := resolvePath(cwd, path)
	err = mutateFile(ctx, target, func() error {
		if err := os.MkdirAll(filepath.Dir(target), 0o777); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := os.WriteFile(target, []byte(content), 0o666); err != nil {
			return err
		}
		return ctx.Err()
	})
	if err != nil {
		return nil, err
	}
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
	return previewResult("Successfully wrote to "+path, ToolPreview{
		Name: "write", Path: path, Content: output.text.String(), Notice: notice,
	}), nil
}
