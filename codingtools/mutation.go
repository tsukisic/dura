package codingtools

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"unicode/utf8"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/sdk"
)

// CanonicalMutationKey resolves the canonical path a mutation of path must
// serialize on, following symlinks where the target already exists.
func CanonicalMutationKey(path string) (string, error) {
	return sdk.CanonicalMutationKey(path)
}

// BoundMutationTarget returns the canonical path already locked in ctx.
func BoundMutationTarget(ctx context.Context) (string, bool) {
	return sdk.BoundMutationTarget(ctx)
}

// LockMutationPath acquires the process-wide exclusive queue for key and binds
// it to the returned context. The release function must be called exactly once.
func LockMutationPath(ctx context.Context, key string) (context.Context, func(), error) {
	return sdk.LockMutationPath(ctx, key)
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
