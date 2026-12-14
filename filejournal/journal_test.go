package filejournal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
)

func TestJournalPrepareRestoreAndFreeze(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	stateDir := t.TempDir()

	existing := filepath.Join(cwd, "config.yaml")
	if err := os.WriteFile(existing, []byte("timeout: 5\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "abs.txt")
	if err := os.WriteFile(outsideFile, []byte("original-abs\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	j, err := Open(cwd, stateDir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// 1. Existing relative file: prepare -> dirty write -> restore recovers exact content & perm.
	snap1, err := j.PrepareFile(ctx, "config.yaml")
	if err != nil {
		t.Fatalf("PrepareFile existing: %v", err)
	}
	if err := os.WriteFile(existing, []byte("timeout: 999\nHALF_WRITTEN"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := j.RestoreFile(ctx, snap1); err != nil {
		t.Fatalf("RestoreFile existing: %v", err)
	}
	got, err := os.ReadFile(existing)
	if err != nil || string(got) != "timeout: 5\n" {
		t.Fatalf("restored content = %q, %v", got, err)
	}
	j.CleanupFile(snap1)

	// 2. Host absolute path outside cwd works identically to codingtools host edit.
	snapAbs, err := j.PrepareFile(ctx, outsideFile)
	if err != nil {
		t.Fatalf("PrepareFile abs: %v", err)
	}
	if err := os.WriteFile(outsideFile, []byte("corrupted"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := j.RestoreFile(ctx, snapAbs); err != nil {
		t.Fatalf("RestoreFile abs: %v", err)
	}
	gotAbs, err := os.ReadFile(outsideFile)
	if err != nil || string(gotAbs) != "original-abs\n" {
		t.Fatalf("restored abs content = %q, %v", gotAbs, err)
	}
	j.CleanupFile(snapAbs)

	// 3. Non-existent file: prepare -> create partial -> restore removes it.
	snap2, err := j.PrepareFile(ctx, "nested/newfile.txt")
	if err != nil {
		t.Fatalf("PrepareFile new: %v", err)
	}
	newPath := filepath.Join(cwd, "nested", "newfile.txt")
	if err := os.MkdirAll(filepath.Dir(newPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(newPath, []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := j.RestoreFile(ctx, snap2); err != nil {
		t.Fatalf("RestoreFile new: %v", err)
	}
	if _, err := os.Stat(newPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected newfile.txt removed after rollback, err=%v", err)
	}
	j.CleanupFile(snap2)

	// 4. Corrupted pre-image freezes journal instead of writing unverified bytes.
	snap3, err := j.PrepareFile(ctx, "config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "file-journal", snap3, "preimage"), []byte("TAMPERED"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := j.RestoreFile(ctx, snap3); !errors.Is(err, ErrJournalFrozen) {
		t.Fatalf("expected ErrJournalFrozen on corrupt preimage, got %v", err)
	}
	if !j.IsFrozen() {
		t.Fatal("journal should be frozen after checksum mismatch")
	}

	// Frozen journal must refuse subsequent wrapped tool writes.
	rawTools, err := codingtools.New(cwd, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}
	wrapped := Wrap(rawTools, j)
	if _, err := wrapped[0].Execute(ctx, json.RawMessage(`{"path":"config.yaml","content":"x"}`), nil); !errors.Is(err, ErrJournalFrozen) {
		t.Fatalf("expected ErrJournalFrozen on write after freeze, got %v", err)
	}
}

func TestWrapThreeTierReplayPolicies(t *testing.T) {
	cwd := t.TempDir()
	j, err := Open(cwd, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := codingtools.New(cwd, []string{"read", "edit", "bash"})
	if err != nil {
		t.Fatal(err)
	}
	tools := Wrap(raw, j)
	byName := make(map[string]agent.Tool, len(tools))
	for _, tl := range tools {
		byName[tl.Spec().Name] = tl
	}

	// Tier 1: read-only tools remain ReplaySafe.
	for _, name := range []string{"read"} {
		rp, ok := byName[name].(agent.ReplaySafeTool)
		if !ok || !rp.ReplaySafe() {
			t.Fatalf("%s must remain ReplaySafe", name)
		}
	}

	// Tier 2: single-file edit upgrade to ReplayContained + sequential execution.
	for _, name := range []string{"edit"} {
		tl := byName[name]
		rp, ok := tl.(durable.ToolReplayPolicy)
		if !ok || rp.ReplayPolicy() != durable.ReplayContained {
			t.Fatalf("%s must declare ReplayContained", name)
		}
		if tl.Spec().ExecutionMode != agent.ToolExecutionSequential {
			t.Fatalf("%s must enforce sequential execution", name)
		}
		recHolder, ok := tl.(interface{ ToolRecovery() *durable.ToolRecovery })
		if !ok || recHolder.ToolRecovery() == nil || recHolder.ToolRecovery().Prepare == nil || recHolder.ToolRecovery().Recover == nil {
			t.Fatalf("%s missing ToolRecovery hooks", name)
		}
	}

	// Tier 3: host bash stays ReplayUnsafe (External).
	bash := byName["bash"]
	if rp, ok := bash.(durable.ToolReplayPolicy); ok && rp.ReplayPolicy() != durable.ReplayUnsafe {
		t.Fatalf("bash must remain ReplayUnsafe, got %q", rp.ReplayPolicy())
	}
	if rs, ok := bash.(agent.ReplaySafeTool); ok && rs.ReplaySafe() {
		t.Fatal("bash must not be ReplaySafe")
	}
}

func TestSingleFileEditCrashRecoveryReplay(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	cwd := t.TempDir()
	stateDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "session.sqlite")

	target := filepath.Join(cwd, "app.conf")
	if err := os.WriteFile(target, []byte("retries = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	j1, err := Open(cwd, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	raw1, err := codingtools.New(cwd, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}
	editTool1 := Wrap(raw1, j1)[0]
	rec1 := editTool1.(interface{ ToolRecovery() *durable.ToolRecovery }).ToolRecovery()
	editArgs := json.RawMessage(`{"path":"app.conf","edits":[{"oldText":"retries = 1","newText":"retries = 3"}]}`)

	// Phase 1: Prepare a pre-image, record the intent, then mutate the file on
	// disk and abandon the process before any receipt exists.
	rt1, err := durable.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	var taskID durable.TaskID
	if err := rt1.Register(durable.TaskDefinition{
		Kind: "edit-job", Version: 1, InitialPhase: "run",
		Phases: map[string]durable.PhaseFunc{"run": func(context.Context, *durable.TaskContext) error { return nil }},
	}); err != nil {
		t.Fatal(err)
	}
	snapRef, err := rec1.Prepare(ctx, "edit/0", editArgs)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt1.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		taskID, err = tx.Submit(durable.Submission{Key: "k1", Kind: "edit-job", Version: 1})
		if err != nil {
			return err
		}
		_, err = tx.RecordToolIntent(durable.ToolIntent{
			TaskID: taskID, Key: "edit/0", Name: "edit", Arguments: editArgs,
			Replay: durable.ReplayContained, SnapshotRef: snapRef,
		})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := editTool1.Execute(ctx, editArgs, nil); err != nil {
		t.Fatal(err)
	}
	if err := rt1.Close(); err != nil {
		t.Fatal(err)
	}

	// File was already mutated to "retries = 3" on disk before the simulated SIGKILL.
	// Without Recover restoring "retries = 1", replaying edit(oldText="retries = 1") would fail.
	dirty, _ := os.ReadFile(target)
	if string(dirty) != "retries = 3\n" {
		t.Fatalf("expected dirty pre-crash write on disk, got %q", dirty)
	}

	// Phase 2: Reopen DB + same journal stateDir -> Recover restores "retries = 1" -> edit replays cleanly.
	j2, err := Open(cwd, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	raw2, err := codingtools.New(cwd, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}
	editTool2 := Wrap(raw2, j2)[0]
	rec2 := editTool2.(interface{ ToolRecovery() *durable.ToolRecovery }).ToolRecovery()

	rt2, err := durable.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rt2.Close(); err != nil {
			t.Error(err)
		}
	}()
	var recoveredRef string
	if err := rt2.Register(durable.TaskDefinition{
		Kind: "edit-job", Version: 1, InitialPhase: "run",
		Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
			var record durable.ToolRecord
			err := task.Commit(ctx, func(tx *durable.Tx) error {
				var err error
				record, err = tx.GetToolRecord(taskID, "edit/0")
				return err
			})
			if err != nil {
				return err
			}
			recoveredRef = record.Intent.SnapshotRef
			if err := rec2.Recover(ctx, record.Intent); err != nil {
				return err
			}
			if _, err := editTool2.Execute(ctx, editArgs, nil); err != nil {
				return err
			}
			if err := task.Commit(ctx, func(tx *durable.Tx) error {
				if err := tx.SettleToolIntent(taskID, "edit/0", durable.ToolCompleted, json.RawMessage(`"ok"`), ""); err != nil {
					return err
				}
				return tx.Complete("ok")
			}); err != nil {
				return err
			}
			rec2.Cleanup(ctx, record.Intent.SnapshotRef)
			return nil
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := rt2.RunUntilIdle(ctx); err != nil {
		t.Fatalf("recovery replay failed: %v", err)
	}
	if recoveredRef != snapRef {
		t.Fatalf("recovered snapshot = %q, want %q", recoveredRef, snapRef)
	}
	final, _ := os.ReadFile(target)
	if string(final) != "retries = 3\n" {
		t.Fatalf("final file = %q, want retries = 3", final)
	}
}

func TestFileJournalTamperedPreimageFreezesAndPropagatesFreezeError(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	cwd := t.TempDir()
	stateDir := t.TempDir()
	target := filepath.Join(cwd, "data.txt")
	if err := os.WriteFile(target, []byte("original-data"), 0o644); err != nil {
		t.Fatal(err)
	}

	j, err := Open(cwd, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	snapID, err := j.PrepareFile(ctx, "data.txt")
	if err != nil {
		t.Fatal(err)
	}

	// Tamper with preimage bytes on disk.
	preimagePath := filepath.Join(j.StateDir(), "file-journal", snapID, "preimage")
	if err := os.WriteFile(preimagePath, []byte("tampered-data"), 0o600); err != nil {
		t.Fatal(err)
	}

	err = j.RestoreFile(ctx, snapID)
	if !errors.Is(err, ErrJournalFrozen) {
		t.Fatalf("tampered RestoreFile err = %v, want ErrJournalFrozen", err)
	}
	if !j.IsFrozen() {
		t.Fatal("journal should be frozen after preimage tamper")
	}
	if _, err := j.PrepareFile(ctx, "data.txt"); !errors.Is(err, ErrJournalFrozen) {
		t.Fatalf("PrepareFile after freeze = %v, want ErrJournalFrozen", err)
	}

	// Also verify Freeze write failure is joined into the returned recovery error (never swallowed).
	if os.Geteuid() != 0 {
		roState := t.TempDir()
		j2, err := Open(cwd, roState)
		if err != nil {
			t.Fatal(err)
		}
		snap2, err := j2.PrepareFile(ctx, "data.txt")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(j2.StateDir(), "file-journal", snap2, "preimage"), []byte("corrupt"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(j2.StateDir(), 0o500); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = os.Chmod(j2.StateDir(), 0o700) }()

		restoreErr := j2.RestoreFile(ctx, snap2)
		if !errors.Is(restoreErr, ErrJournalFrozen) {
			t.Fatalf("expected ErrJournalFrozen, got %v", restoreErr)
		}
		if !strings.Contains(restoreErr.Error(), "persist freeze marker") {
			t.Fatalf("expected Freeze write error joined into RestoreFile error, got %v", restoreErr)
		}
	}
}

func TestFileJournalNonExistentTargetRollbackRemovesFile(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, validated := range []bool{false, true} {
		t.Run(fmt.Sprintf("validated=%t", validated), func(t *testing.T) {
			ctx := context.Background()
			cwd := t.TempDir()
			stateDir := t.TempDir()

			j, err := Open(cwd, stateDir)
			if err != nil {
				t.Fatal(err)
			}
			if validated {
				b, err := codingtools.NewRestrictedHostBackend(cwd, false)
				if err != nil {
					t.Fatal(err)
				}
				j.SetTargetValidator(b.ResolveAuthorizedWriteTarget)
			}

			snapID, err := j.PrepareFile(ctx, "sub/new-file.txt")
			if err != nil {
				t.Fatalf("PrepareFile for non-existent target: %v", err)
			}
			// Simulate partial creation of the new file.
			created := filepath.Join(cwd, "sub", "new-file.txt")
			if err := os.MkdirAll(filepath.Dir(created), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(created, []byte("partial"), 0o644); err != nil {
				t.Fatal(err)
			}

			if err := j.RestoreFileForIntent(ctx, snapID, "sub/new-file.txt"); err != nil {
				t.Fatalf("RestoreFileForIntent (!meta.Existed): %v", err)
			}
			if _, err := os.Stat(created); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected newly created file to be removed on rollback, stat err = %v", err)
			}
			// Idempotent retry after target is already removed must still succeed and sync parent dir.
			if err := j.RestoreFileForIntent(ctx, snapID, "sub/new-file.txt"); err != nil {
				t.Fatalf("idempotent retry RestoreFileForIntent (!meta.Existed): %v", err)
			}
		})
	}
}

func TestFileJournalMultiLevelOpenAndZeroModeRestore(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	cwd := t.TempDir()
	// Non-existent multi-level stateDir exercises mkdirAllSynced in Open.
	stateDir := filepath.Join(t.TempDir(), "nested", "state", "dir")
	j, err := Open(cwd, stateDir)
	if err != nil {
		t.Fatalf("Open multi-level stateDir: %v", err)
	}

	target := filepath.Join(cwd, "secret.txt")
	if err := os.WriteFile(target, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(target, 0o000); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(target, 0o600) }()

	// PrepareFile requires read access to capture preimage on non-root, so verify ModeSet=true
	// and legacy ModeSet=false behavior directly on restore.
	if err := os.Chmod(target, 0o600); err != nil {
		t.Fatal(err)
	}
	snapID, err := j.PrepareFile(ctx, "secret.txt")
	if err != nil {
		t.Fatalf("PrepareFile: %v", err)
	}
	// Rewrite meta.json with mode=0, modeSet=true to simulate a captured 0000 file.
	metaPath := filepath.Join(j.StateDir(), "file-journal", snapID, "meta.json")
	rawMeta, err := os.ReadFile(metaPath)
	if err != nil {
		t.Fatal(err)
	}
	var meta entryMeta
	if err := json.Unmarshal(rawMeta, &meta); err != nil {
		t.Fatal(err)
	}
	meta.Mode = 0
	meta.ModeSet = true
	updatedMeta, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, updatedMeta, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("mutated"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := j.RestoreFile(ctx, snapID); err != nil {
		t.Fatalf("RestoreFile 0000: %v", err)
	}
	if info, err := os.Stat(target); err != nil || info.Mode().Perm() != 0o000 {
		t.Fatalf("restored 0000 mode = %o, want 0000 (err=%v)", info.Mode().Perm(), err)
	}

	// Legacy meta without modeSet (mode=0, modeSet=false) still defaults to 0644.
	meta.ModeSet = false
	legacyMeta, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaPath, legacyMeta, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := j.RestoreFile(ctx, snapID); err != nil {
		t.Fatalf("RestoreFile legacy mode=0: %v", err)
	}
	if info, err := os.Stat(target); err != nil || info.Mode().Perm() != 0o644 {
		t.Fatalf("restored legacy mode = %o, want 0644 (err=%v)", info.Mode().Perm(), err)
	}
}

func TestFileJournalOpenRetryAfterSyncDirFailurePersistsAncestors(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	cwd := t.TempDir()
	base := t.TempDir()
	realBase, err := filepath.EvalSymlinks(base)
	if err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(realBase, "a", "b", "state")

	origSync := syncDirFunc
	defer func() { syncDirFunc = origSync }()

	// Case 1: first syncDir on the pre-existing ancestor fails during multi-level Open.
	failedOnce := false
	synced := map[string]int{}
	syncDirFunc = func(dir string) error {
		clean := filepath.Clean(dir)
		if !failedOnce && clean == filepath.Clean(realBase) {
			failedOnce = true
			return errors.New("injected ancestor sync failure")
		}
		if err := origSync(dir); err != nil {
			return err
		}
		synced[clean]++
		return nil
	}

	if _, err := Open(cwd, stateDir); err == nil || !strings.Contains(err.Error(), "injected ancestor sync failure") {
		t.Fatalf("first Open = %v, want injected ancestor sync failure", err)
	}
	if _, err := os.Stat(filepath.Join(realBase, "a")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unsynced dir 'a' should have been rolled back on sync failure, stat err = %v", err)
	}

	// Retry must succeed and sync the entire directory chain including realBase -> a -> b -> state -> file-journal.
	clear(synced)
	j, err := Open(cwd, stateDir)
	if err != nil {
		t.Fatalf("retry Open failed: %v", err)
	}
	for _, want := range []string{
		realBase,
		filepath.Join(realBase, "a"),
		filepath.Join(realBase, "a", "b"),
		stateDir,
		filepath.Join(stateDir, "file-journal"),
	} {
		if synced[filepath.Clean(want)] == 0 {
			t.Fatalf("retry Open missed syncDir on %q; synced=%v", want, synced)
		}
	}

	// Case 2: directories already exist on disk (e.g. crash between Mkdir and syncDir);
	// Open must still sync entriesDir, stateDir, and all accessible ancestors up through realBase.
	clear(synced)
	if _, err := Open(cwd, j.StateDir()); err != nil {
		t.Fatalf("re-Open existing stateDir failed: %v", err)
	}
	for _, want := range []string{
		realBase,
		filepath.Join(realBase, "a"),
		filepath.Join(realBase, "a", "b"),
		stateDir,
		filepath.Join(stateDir, "file-journal"),
	} {
		if synced[filepath.Clean(want)] == 0 {
			t.Fatalf("re-Open missed unconditional ancestor syncDir on %q; synced=%v", want, synced)
		}
	}

	// Case 3: simulate process crash AFTER creating higher-level dir "c" but BEFORE
	// syncing its parent realBase ("c" exists, "c/d/state" does not). Re-opening
	// must still sync realBase so "c"'s dirent in realBase is durable.
	crashBase := filepath.Join(realBase, "crash-parent")
	if err := os.MkdirAll(filepath.Join(crashBase, "c"), 0o700); err != nil {
		t.Fatal(err)
	}
	clear(synced)
	if _, err := Open(cwd, filepath.Join(crashBase, "c", "d", "state")); err != nil {
		t.Fatalf("Open after partial high-level crash failed: %v", err)
	}
	for _, want := range []string{
		realBase,
		crashBase,
		filepath.Join(crashBase, "c"),
		filepath.Join(crashBase, "c", "d"),
		filepath.Join(crashBase, "c", "d", "state"),
		filepath.Join(crashBase, "c", "d", "state", "file-journal"),
	} {
		if synced[filepath.Clean(want)] == 0 {
			t.Fatalf("Open after high-level crash missed syncDir on %q; synced=%v", want, synced)
		}
	}
}

func TestContentEditRollsBackUnreceiptedCreateAndOverwrite(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, exists := range []bool{true, false} {
		cwd, journalDir := t.TempDir(), t.TempDir()
		target := filepath.Join(cwd, "target.txt")
		if exists {
			if err := os.WriteFile(target, []byte("original"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		openEdit := func() agent.Tool {
			t.Helper()
			j, err := Open(cwd, journalDir)
			if err != nil {
				t.Fatal(err)
			}
			tools, err := codingtools.New(cwd, []string{"edit"})
			if err != nil {
				t.Fatal(err)
			}
			return Wrap(tools, j)[0]
		}
		recovery := func(tool agent.Tool) *durable.ToolRecovery {
			return tool.(interface{ ToolRecovery() *durable.ToolRecovery }).ToolRecovery()
		}
		edit := openEdit()
		raw := json.RawMessage(`{"path":"target.txt","content":"dirty"}`)
		snapshot, err := recovery(edit).Prepare(t.Context(), "edit/0", raw)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := edit.Execute(t.Context(), raw, nil); err != nil {
			t.Fatal(err)
		}
		if data, err := os.ReadFile(target); err != nil || string(data) != "dirty" {
			t.Fatalf("unreceipted content edit = %q, err = %v", data, err)
		}
		reopened := openEdit()
		intent := durable.ToolIntent{Key: "edit/0", Name: "edit", Arguments: raw, Replay: durable.ReplayContained, SnapshotRef: snapshot}
		if err := recovery(reopened).Recover(t.Context(), intent); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(target)
		if exists {
			if err != nil || string(data) != "original" {
				t.Fatalf("rollback restored %q, err = %v", data, err)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("rollback must remove newly created file: %v", err)
		}
	}
}
