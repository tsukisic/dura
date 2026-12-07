package daemon_test

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/acp"
	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/daemon"
)

type dirTestProvider struct{}

func (dirTestProvider) Stream(_ context.Context, _ agent.Request, emit func(agent.Block) error) (agent.Reply, error) {
	blk := agent.Block{Type: "text", Text: "ok"}
	if emit != nil {
		_ = emit(blk)
	}
	return agent.Reply{Content: []agent.Block{blk}, StopReason: "stop"}, nil
}

func TestSessionDirectoryNormalizationAndRegistryLookup(t *testing.T) {
	ctx := context.Background()
	root := shortTempDir(t)
	home := filepath.Join(root, "home")

	// 1. Same basename under different parents -> distinct <basename>-<10hex> buckets, never --cwd--.
	dirA := filepath.Join(root, "p1", "app")
	dirB := filepath.Join(root, "p2", "app")
	for _, d := range []string{dirA, dirB} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	bucketA := daemon.SessionDirectory(home, dirA)
	bucketB := daemon.SessionDirectory(home, dirB)
	if bucketA == bucketB {
		t.Fatalf("same basename different parent should produce distinct buckets: %s", bucketA)
	}
	pattern := regexp.MustCompile(`^app-[0-9a-f]{10}$`)
	for _, b := range []string{bucketA, bucketB} {
		base := filepath.Base(b)
		if !pattern.MatchString(base) {
			t.Fatalf("bucket %q does not match <basename>-<10hex>", base)
		}
		if strings.HasPrefix(base, "--") {
			t.Fatalf("deprecated --cwd-- format still used: %q", base)
		}
	}

	// 2. Symlink alias resolves to the exact same bucket as the real directory.
	linkToA := filepath.Join(root, "alias-to-app")
	if err := os.Symlink(dirA, linkToA); err != nil {
		t.Fatal(err)
	}
	bucketAlias := daemon.SessionDirectory(home, linkToA)
	if bucketAlias != bucketA {
		t.Fatalf("symlink alias bucket = %q, want %q", bucketAlias, bucketA)
	}

	// 3. Registry creates session under unified bucket, finds by ID without cwd,
	//    and ListSessions filters by metadata CWD (including symlink alias).
	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            filepath.Join(root, "data"),
		MemoryDir:          filepath.Join(root, "mem"),
		HomeDir:            home,
		DefaultCWD:         dirA,
		Model:              "test-model",
		SessionFactory:     daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{Provider: dirTestProvider{}, Model: "test-model", DefaultExecMode: "host"}),
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	backend := d.Registry().NewConnBackend()
	hA, err := backend.CreateSession(ctx, acp.CreateSessionRequest{CWD: dirA})
	if err != nil {
		t.Fatalf("CreateSession dirA: %v", err)
	}
	idA := hA.ID()
	expectedDB := filepath.Join(bucketA, idA+".sqlite")
	if _, err := os.Stat(expectedDB); err != nil {
		t.Fatalf("expected session DB at %s: %v", expectedDB, err)
	}
	if err := hA.Close(); err != nil {
		t.Fatal(err)
	}

	hB, err := backend.CreateSession(ctx, acp.CreateSessionRequest{CWD: dirB})
	if err != nil {
		t.Fatalf("CreateSession dirB: %v", err)
	}
	idB := hB.ID()
	if err := hB.Close(); err != nil {
		t.Fatal(err)
	}

	// ListSessions via symlink alias finds only dirA's session (metadata CWD match).
	listedAlias, err := backend.ListSessions(ctx, linkToA)
	if err != nil {
		t.Fatalf("ListSessions(linkToA): %v", err)
	}
	if len(listedAlias) != 1 || listedAlias[0].SessionID != idA {
		t.Fatalf("ListSessions(linkToA) = %+v, want only %s", listedAlias, idA)
	}

	// OpenSession with empty CWD finds idB across buckets by ID.
	reopenedB, err := backend.OpenSession(ctx, acp.OpenSessionRequest{SessionID: idB})
	if err != nil {
		t.Fatalf("OpenSession without cwd: %v", err)
	}
	if daemon.NormalizeSessionCWD(reopenedB.CWD()) != daemon.NormalizeSessionCWD(dirB) {
		t.Fatalf("reopened CWD = %q, want %q", reopenedB.CWD(), dirB)
	}
	_ = reopenedB.Close()

	// 4. Explicit SessionDir keeps flat layout (no per-CWD subdirectory).
	flatDir := filepath.Join(root, "flat-sessions")
	dFlat, err := daemon.Start(ctx, daemon.Config{
		DataDir:            filepath.Join(root, "data-flat"),
		MemoryDir:          filepath.Join(root, "mem-flat"),
		HomeDir:            filepath.Join(root, "home-flat"),
		SessionDir:         flatDir,
		DefaultCWD:         dirA,
		Model:              "test-model",
		SessionFactory:     daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{Provider: dirTestProvider{}, Model: "test-model", DefaultExecMode: "host"}),
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dFlat.Close()

	hFlat, err := dFlat.Registry().NewConnBackend().CreateSession(ctx, acp.CreateSessionRequest{CWD: dirA})
	if err != nil {
		t.Fatalf("CreateSession flat: %v", err)
	}
	flatDB := filepath.Join(flatDir, hFlat.ID()+".sqlite")
	if _, err := os.Stat(flatDB); err != nil {
		t.Fatalf("expected flat session DB at %s: %v", flatDB, err)
	}
	_ = hFlat.Close()
}

func TestDeleteSessionRemovesEmptyBucketDirAndPreservesNonEmptyDir(t *testing.T) {
	ctx := context.Background()
	root := shortTempDir(t)
	home := filepath.Join(root, "home")
	workSingle := filepath.Join(root, "work-single")
	workShared := filepath.Join(root, "work-shared")
	for _, dir := range []string{workSingle, workShared} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	d, err := daemon.Start(ctx, daemon.Config{
		DataDir:            filepath.Join(root, "data"),
		MemoryDir:          filepath.Join(root, "mem"),
		HomeDir:            home,
		DefaultCWD:         workSingle,
		Model:              "test-model",
		SessionFactory:     daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{Provider: dirTestProvider{}, Model: "test-model", DefaultExecMode: "host"}),
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	backend := d.Registry().NewConnBackend()

	// Case 1: Deleting the sole active session in a bucket removes the empty bucket directory.
	h1, err := backend.CreateSession(ctx, acp.CreateSessionRequest{CWD: workSingle})
	if err != nil {
		t.Fatalf("CreateSession workSingle: %v", err)
	}
	bucketSingle := daemon.SessionDirectory(home, workSingle)
	if _, err := os.Stat(bucketSingle); err != nil {
		t.Fatalf("expected bucket %s to exist: %v", bucketSingle, err)
	}
	if err := backend.DeleteSession(ctx, h1.ID()); err != nil {
		t.Fatalf("DeleteSession active sole session: %v", err)
	}
	if _, err := os.Stat(bucketSingle); !os.IsNotExist(err) {
		t.Fatalf("expected empty bucket %s to be removed after deleting sole session, stat err=%v", bucketSingle, err)
	}

	// Case 2: Deleting one session when another session shares the same bucket MUST keep the directory and sibling.
	hA, err := backend.CreateSession(ctx, acp.CreateSessionRequest{CWD: workShared})
	if err != nil {
		t.Fatalf("CreateSession workShared A: %v", err)
	}
	hB, err := backend.CreateSession(ctx, acp.CreateSessionRequest{CWD: workShared})
	if err != nil {
		t.Fatalf("CreateSession workShared B: %v", err)
	}
	idA, idB := hA.ID(), hB.ID()
	bucketShared := daemon.SessionDirectory(home, workShared)
	if err := hA.Close(); err != nil {
		t.Fatal(err)
	}
	if err := hB.Close(); err != nil {
		t.Fatal(err)
	}

	// Delete closed session A while closed session B remains.
	if err := backend.DeleteSession(ctx, idA); err != nil {
		t.Fatalf("DeleteSession closed A: %v", err)
	}
	if _, err := os.Stat(bucketShared); err != nil {
		t.Fatalf("expected non-empty bucket %s to remain: %v", bucketShared, err)
	}
	if _, err := os.Stat(filepath.Join(bucketShared, idB+".sqlite")); err != nil {
		t.Fatalf("expected sibling session B to remain: %v", err)
	}

	// Now delete the last remaining closed session B -> bucket MUST be removed.
	if err := backend.DeleteSession(ctx, idB); err != nil {
		t.Fatalf("DeleteSession closed B: %v", err)
	}
	if _, err := os.Stat(bucketShared); !os.IsNotExist(err) {
		t.Fatalf("expected bucket %s to be removed after deleting last session, stat err=%v", bucketShared, err)
	}

	// Case 3: Flat SessionDir root MUST NOT be removed even when empty.
	flatDir := filepath.Join(root, "flat-sessions")
	dFlat, err := daemon.Start(ctx, daemon.Config{
		DataDir:            filepath.Join(root, "data-flat"),
		MemoryDir:          filepath.Join(root, "mem-flat"),
		HomeDir:            filepath.Join(root, "home-flat"),
		SessionDir:         flatDir,
		DefaultCWD:         workSingle,
		Model:              "test-model",
		SessionFactory:     daemon.NewStandardSessionFactory(daemon.StandardFactoryConfig{Provider: dirTestProvider{}, Model: "test-model", DefaultExecMode: "host"}),
		DisableMemoryLoops: true,
		TickInterval:       25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dFlat.Close()

	flatBackend := dFlat.Registry().NewConnBackend()
	hFlat, err := flatBackend.CreateSession(ctx, acp.CreateSessionRequest{CWD: workSingle})
	if err != nil {
		t.Fatalf("CreateSession flat: %v", err)
	}
	if err := flatBackend.DeleteSession(ctx, hFlat.ID()); err != nil {
		t.Fatalf("DeleteSession flat: %v", err)
	}
	if _, err := os.Stat(flatDir); err != nil {
		t.Fatalf("expected flat SessionDir root %s to remain: %v", flatDir, err)
	}
}
