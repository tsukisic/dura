package filejournal

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/codingtools"
)

type stubRunner struct{}

func (stubRunner) Kind() string { return "stub" }
func (stubRunner) Run(_ context.Context, _, _ string, _ time.Duration, _ func(string)) (codingtools.CommandResult, error) {
	return codingtools.CommandResult{}, nil
}
func (stubRunner) Close() error { return nil }

func TestFileJournalSandboxRelativeReopenAndParentSymlinkSubstitution(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	canonRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()
	outsideDir := t.TempDir()
	outsideTarget := filepath.Join(outsideDir, "victim.txt")
	if err := os.WriteFile(outsideTarget, []byte("OUTSIDE_ORIGINAL\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	protDir := filepath.Join(canonRoot, "protected_state")
	if err := os.MkdirAll(protDir, 0o755); err != nil {
		t.Fatal(err)
	}
	protFile := filepath.Join(protDir, "victim.txt")
	if err := os.WriteFile(protFile, []byte("PROTECTED_ORIGINAL\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	policy := codingtools.DefaultSandboxPolicy(canonRoot)
	policy.ProtectedPaths = append(policy.ProtectedPaths, protDir)
	backend, err := codingtools.NewRestrictedHostBackendWithSandbox(canonRoot, false, stubRunner{}, policy)
	if err != nil {
		t.Fatalf("NewRestrictedHostBackendWithSandbox: %v", err)
	}
	defer backend.Close()

	// 1. PrepareFile rejects DenyWrite (.env, .dura, .git/hooks) and ProtectedPaths.
	j1, err := Open(canonRoot, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	j1.SetTargetValidator(backend.ResolveAuthorizedWriteTarget)
	for _, blocked := range []string{".env", ".dura/config.json", ".git/hooks/pre-commit", "protected_state/victim.txt"} {
		if _, err := j1.PrepareFile(ctx, blocked); !errors.Is(err, codingtools.ErrSandboxPolicyDenied) {
			t.Fatalf("PrepareFile(%q) expected ErrSandboxPolicyDenied, got %v", blocked, err)
		}
	}

	// 2. Relative PrepareFile -> dirty write -> reopened Journal RestoreFileForIntent recovers cleanly.
	subDir := filepath.Join(canonRoot, "sub", "nested")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	appFile := filepath.Join(subDir, "app.txt")
	if err := os.WriteFile(appFile, []byte("ORIGINAL_APP\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	snapGood, err := j1.PrepareFile(ctx, "sub/nested/app.txt")
	if err != nil {
		t.Fatalf("PrepareFile relative: %v", err)
	}
	if err := os.WriteFile(appFile, []byte("DIRTY_WRITE\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	jReopen, err := Open(canonRoot, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	jReopen.SetTargetValidator(backend.ResolveAuthorizedWriteTarget)
	if err := jReopen.RestoreFileForIntent(ctx, snapGood, "sub/nested/app.txt"); err != nil {
		t.Fatalf("reopened RestoreFileForIntent: %v", err)
	}
	gotApp, _ := os.ReadFile(appFile)
	if string(gotApp) != "ORIGINAL_APP\n" {
		t.Fatalf("restored app.txt = %q, want ORIGINAL_APP", gotApp)
	}
	jReopen.CleanupFile(snapGood)

	// 3. Parent-path symlink substitution attack AFTER validator passes, BEFORE restore writes:
	//    Case A: parent dir replaced with symlink pointing outside workspace root!
	attackSubA := filepath.Join(canonRoot, "attackA")
	if err := os.MkdirAll(attackSubA, 0o755); err != nil {
		t.Fatal(err)
	}
	attackFileA := filepath.Join(attackSubA, "victim.txt")
	if err := os.WriteFile(attackFileA, []byte("SAFE_PREIMAGE\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	snapA, err := jReopen.PrepareFile(ctx, "attackA/victim.txt")
	if err != nil {
		t.Fatal(err)
	}
	jAttackA, err := Open(canonRoot, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	jAttackA.SetTargetValidator(backend.ResolveAuthorizedWriteTarget)
	jAttackA.beforeRestoreParentOpen = func() {
		// Swap attackA with symlink to outsideDir right between validation and parent-handle open!
		_ = os.RemoveAll(attackSubA)
		_ = os.Symlink(outsideDir, attackSubA)
	}
	if err := jAttackA.RestoreFileForIntent(ctx, snapA, "attackA/victim.txt"); err == nil {
		t.Fatal("expected parent-path symlink substitution to outsideDir to be rejected")
	}
	outsideAfter, _ := os.ReadFile(outsideTarget)
	if string(outsideAfter) != "OUTSIDE_ORIGINAL\n" {
		t.Fatalf("outside target was overwritten through symlink substitution: %q", outsideAfter)
	}

	//    Case B: parent dir replaced with symlink pointing to ProtectedPaths dir inside root (unlink case)!
	attackSubB := filepath.Join(canonRoot, "attackB")
	if err := os.MkdirAll(attackSubB, 0o755); err != nil {
		t.Fatal(err)
	}
	// File did not exist at PrepareFile -> restore will try to unlink victim.txt!
	snapB, err := jReopen.PrepareFile(ctx, "attackB/victim.txt")
	if err != nil {
		t.Fatal(err)
	}
	jAttackB, err := Open(canonRoot, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	jAttackB.SetTargetValidator(backend.ResolveAuthorizedWriteTarget)
	jAttackB.beforeRestoreParentOpen = func() {
		_ = os.RemoveAll(attackSubB)
		_ = os.Symlink(protDir, attackSubB)
	}
	if err := jAttackB.RestoreFileForIntent(ctx, snapB, "attackB/victim.txt"); err == nil {
		t.Fatal("expected parent-path symlink substitution to protected_state to be rejected on unlink")
	}
	protAfter, err := os.ReadFile(protFile)
	if err != nil || string(protAfter) != "PROTECTED_ORIGINAL\n" {
		t.Fatalf("protected file was deleted/modified through symlink substitution: err=%v data=%q", err, protAfter)
	}
}
