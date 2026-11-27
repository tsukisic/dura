package filejournal

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/durable"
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

	// 2. Host absolute path outside cwd works identically to codingtools host write/edit.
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
	rawTools, err := codingtools.New(cwd, []string{"write"})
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
	raw, err := codingtools.New(cwd, []string{"read", "write", "edit", "bash", "grep", "find", "ls"})
	if err != nil {
		t.Fatal(err)
	}
	tools := Wrap(raw, j)
	byName := make(map[string]agent.Tool, len(tools))
	for _, tl := range tools {
		byName[tl.Spec().Name] = tl
	}

	// Tier 1: read-only tools remain ReplaySafe.
	for _, name := range []string{"read", "grep", "find", "ls"} {
		rp, ok := byName[name].(agent.ReplaySafeTool)
		if !ok || !rp.ReplaySafe() {
			t.Fatalf("%s must remain ReplaySafe", name)
		}
	}

	// Tier 2: single-file write/edit upgrade to ReplayContained + sequential execution.
	for _, name := range []string{"write", "edit"} {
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

	// Phase 1: Prepare + insert intent + write file on disk + crash before receipt commit.
	rt1, err := durable.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	cCtx, cancel := context.WithCancel(ctx)
	if err := rt1.Register(durable.TaskDefinition{
		Kind: "edit-job", Version: 1, InitialPhase: "run",
		Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
			_, err := task.Tool(ctx, durable.ToolCall{
				Key:       "edit/0",
				Name:      "edit",
				Arguments: editArgs,
				Replay:    durable.ReplayContained,
				Recovery: &durable.ToolRecovery{
					Prepare: rec1.Prepare,
					Recover: func(context.Context, durable.ToolIntent) error { return nil }, // simulate abrupt SIGKILL
				},
			}, func(ctx context.Context, _ durable.ToolIntent) (any, error) {
				if _, err := editTool1.Execute(ctx, editArgs, nil); err != nil {
					return nil, err
				}
				cancel()
				return nil, context.Canceled
			})
			return err
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt1.Submit(ctx, durable.Submission{Key: "k1", Kind: "edit-job", Version: 1}); err != nil {
		t.Fatal(err)
	}
	_ = rt1.RunUntilIdle(cCtx)
	_ = rt1.Close()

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
	defer rt2.Close()
	var recovered bool
	if err := rt2.Register(durable.TaskDefinition{
		Kind: "edit-job", Version: 1, InitialPhase: "run",
		Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
			out, err := task.Tool(ctx, durable.ToolCall{
				Key:       "edit/0",
				Name:      "edit",
				Arguments: editArgs,
				Replay:    durable.ReplayContained,
				Recovery:  rec2,
			}, func(ctx context.Context, _ durable.ToolIntent) (any, error) {
				return editTool2.Execute(ctx, editArgs, nil)
			})
			if err != nil {
				return err
			}
			recovered = out.Recovered
			return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete("ok") })
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := rt2.RunUntilIdle(ctx); err != nil {
		t.Fatalf("recovery replay failed: %v", err)
	}
	if !recovered {
		t.Fatal("expected out.Recovered=true on post-crash replay")
	}
	final, _ := os.ReadFile(target)
	if string(final) != "retries = 3\n" {
		t.Fatalf("final file = %q, want retries = 3", final)
	}
}

func TestSIGKILLSingleFileContainedFiveWindows(t *testing.T) {
	if os.Getenv("GOPI_FJ_FAULT_CHILD") == "1" {
		runFaultChild(t)
		return
	}
	windows := []string{
		"after_prepare",
		"mid_exec_partial",
		"after_write_before_receipt",
		"during_rollback",
		"after_receipt",
	}

	for _, win := range windows {
		t.Run(win, func(t *testing.T) {
			cwd := t.TempDir()
			stateDir := t.TempDir()
			dbPath := filepath.Join(t.TempDir(), "fault.sqlite")
			target := filepath.Join(cwd, "app.conf")
			if err := os.WriteFile(target, []byte("retries = 1\n"), 0o644); err != nil {
				t.Fatal(err)
			}

			// First crash in real child process via SIGKILL.
			runChild := func(window string) {
				cmd := exec.Command(os.Args[0], "-test.run=^TestSIGKILLSingleFileContainedFiveWindows$")
				cmd.Env = append(os.Environ(),
					"GOPI_FJ_FAULT_CHILD=1",
					"GOPI_FJ_FAULT_WINDOW="+window,
					"GOPI_FJ_FAULT_CWD="+cwd,
					"GOPI_FJ_FAULT_STATE="+stateDir,
					"GOPI_FJ_FAULT_DB="+dbPath,
				)
				out, err := cmd.CombinedOutput()
				if err == nil {
					t.Fatalf("child (%s) exited cleanly instead of being SIGKILLed; output:\n%s", window, out)
				}
			}

			if win == "during_rollback" {
				// First kill after writing dirty file so intent is pending;
				// then kill a second child right inside Recover before replay completes.
				runChild("after_write_before_receipt")
				runChild("during_rollback")
			} else {
				runChild(win)
			}

			// Reopen in parent process and recover cleanly.
			ctx := context.Background()
			j, err := Open(cwd, stateDir)
			if err != nil {
				t.Fatalf("reopen journal: %v", err)
			}
			raw, err := codingtools.New(cwd, []string{"edit"})
			if err != nil {
				t.Fatal(err)
			}
			editTool := Wrap(raw, j)[0]
			rec := editTool.(interface{ ToolRecovery() *durable.ToolRecovery }).ToolRecovery()
			editArgs := json.RawMessage(`{"path":"app.conf","edits":[{"oldText":"retries = 1","newText":"retries = 3"}]}`)

			rt, err := durable.Open(dbPath)
			if err != nil {
				t.Fatalf("reopen durable db: %v", err)
			}
			defer rt.Close()

			execCount := 0
			var finalOut durable.ToolOutcome
			if err := rt.Register(durable.TaskDefinition{
				Kind: "fault-edit", Version: 1, InitialPhase: "run",
				Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
					out, err := task.Tool(ctx, durable.ToolCall{
						Key:       "edit/0",
						Name:      "edit",
						Arguments: editArgs,
						Replay:    durable.ReplayContained,
						Recovery:  rec,
					}, func(ctx context.Context, _ durable.ToolIntent) (any, error) {
						execCount++
						return editTool.Execute(ctx, editArgs, nil)
					})
					if err != nil {
						return err
					}
					finalOut = out
					return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete("done") })
				}},
			}); err != nil {
				t.Fatal(err)
			}
			if err := rt.RunUntilIdle(ctx); err != nil {
				t.Fatalf("window=%s RunUntilIdle failed: %v", win, err)
			}

			got, err := os.ReadFile(target)
			if err != nil {
				t.Fatalf("read target after recovery: %v", err)
			}
			if string(got) != "retries = 3\n" {
				t.Fatalf("window=%s final content = %q, want %q (execCount=%d reused=%v recovered=%v)",
					win, string(got), "retries = 3\n", execCount, finalOut.Reused, finalOut.Recovered)
			}
			if win == "after_receipt" && execCount != 0 {
				t.Fatalf("after_receipt must reuse stored receipt without re-executing (execCount=%d)", execCount)
			}
			if win != "after_receipt" && execCount != 1 {
				t.Fatalf("window=%s expected clean single replay, got execCount=%d", win, execCount)
			}
		})
	}
}

func runFaultChild(t *testing.T) {
	win := os.Getenv("GOPI_FJ_FAULT_WINDOW")
	cwd := os.Getenv("GOPI_FJ_FAULT_CWD")
	stateDir := os.Getenv("GOPI_FJ_FAULT_STATE")
	dbPath := os.Getenv("GOPI_FJ_FAULT_DB")

	ctx := context.Background()
	j, err := Open(cwd, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := codingtools.New(cwd, []string{"edit"})
	if err != nil {
		t.Fatal(err)
	}
	editTool := Wrap(raw, j)[0]
	rec := editTool.(interface{ ToolRecovery() *durable.ToolRecovery }).ToolRecovery()
	editArgs := json.RawMessage(`{"path":"app.conf","edits":[{"oldText":"retries = 1","newText":"retries = 3"}]}`)

	rt, err := durable.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Register(durable.TaskDefinition{
		Kind: "fault-edit", Version: 1, InitialPhase: "run",
		Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
			_, err := task.Tool(ctx, durable.ToolCall{
				Key:       "edit/0",
				Name:      "edit",
				Arguments: editArgs,
				Replay:    durable.ReplayContained,
				Recovery: &durable.ToolRecovery{
					Prepare: func(ctx context.Context, key string, args json.RawMessage) (string, error) {
						ref, err := rec.Prepare(ctx, key, args)
						if err != nil {
							return "", err
						}
						if win == "after_prepare" {
							_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
						}
						return ref, nil
					},
					Recover: func(ctx context.Context, intent durable.ToolIntent) error {
						if err := rec.Recover(ctx, intent); err != nil {
							return err
						}
						if win == "during_rollback" {
							_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
						}
						return nil
					},
					Cleanup: func(ctx context.Context, ref string) {
						if win == "after_receipt" {
							_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
						}
						rec.Cleanup(ctx, ref)
					},
				},
			}, func(ctx context.Context, _ durable.ToolIntent) (any, error) {
				if win == "mid_exec_partial" {
					// Simulate torn/corrupted file mid-write before sudden SIGKILL.
					_ = os.WriteFile(filepath.Join(cwd, "app.conf"), []byte("retries = PARTIAL_TORN"), 0o644)
					_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
				}
				res, err := editTool.Execute(ctx, editArgs, nil)
				if err != nil {
					return nil, err
				}
				if win == "after_write_before_receipt" {
					_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
				}
				return res, nil
			})
			return err
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if win != "during_rollback" {
		if _, err := rt.Submit(ctx, durable.Submission{Key: "k1", Kind: "fault-edit", Version: 1}); err != nil {
			t.Fatal(err)
		}
	}
	_ = rt.RunUntilIdle(ctx)
}
