package codingtools_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/sdk"
)

func TestSDKAndCodingToolsShareMutationLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	key, err := sdk.CanonicalMutationKey(t.TempDir() + "/target")
	if err != nil {
		t.Fatal(err)
	}

	locked, release, err := sdk.LockMutationPath(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if bound, ok := codingtools.BoundMutationTarget(locked); !ok || bound != key {
		release()
		t.Fatalf("codingtools.BoundMutationTarget = %q, %v; want %q", bound, ok, key)
	}

	probe, stop := context.WithTimeout(ctx, 30*time.Millisecond)
	defer stop()
	if _, probeRelease, err := codingtools.LockMutationPath(probe, key); err == nil {
		probeRelease()
		release()
		t.Fatal("codingtools acquired path already locked through sdk")
	} else if !errors.Is(err, context.DeadlineExceeded) {
		release()
		t.Fatalf("probe error = %v, want deadline exceeded", err)
	}
	release()

	locked, release, err = codingtools.LockMutationPath(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if bound, ok := sdk.BoundMutationTarget(locked); !ok || bound != key {
		t.Fatalf("sdk.BoundMutationTarget = %q, %v; want %q", bound, ok, key)
	}
}
