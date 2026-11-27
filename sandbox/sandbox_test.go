package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codingtools"
	"github.com/tsukisic/gopi/durable"
)

func TestSandboxToolsSequentialAndReadOnlyMode(t *testing.T) {
	base := t.TempDir()
	src := filepath.Join(base, "repo")
	state := filepath.Join(base, "state")
	_ = os.MkdirAll(src, 0o755)
	_ = os.WriteFile(filepath.Join(src, "f.txt"), []byte("alpha\n"), 0o644)

	ws, err := OpenPrivateCopy(src, state)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewDockerBackend(DockerConfig{Workspace: ws, Image: "alpine:3.20"})
	if err != nil {
		t.Fatal(err)
	}
	tools, err := NewTools(b, codingtools.ModeExecute)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]agent.Tool{}
	for _, tl := range tools {
		byName[tl.Spec().Name] = tl
	}
	for _, name := range []string{"bash", "write", "edit"} {
		tl := byName[name]
		if tl.Spec().ExecutionMode != agent.ToolExecutionSequential {
			t.Fatalf("%s must force ToolExecutionSequential", name)
		}
		if rp, ok := tl.(durable.ToolReplayPolicy); !ok || rp.ReplayPolicy() != durable.ReplayContained {
			t.Fatalf("%s must declare ReplayContained", name)
		}
	}
	// Verify write + edit execute through the confined private workspace.
	if _, err := byName["write"].Execute(context.Background(), json.RawMessage(`{"path":"f.txt","content":"beta\n"}`), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := byName["edit"].Execute(context.Background(), json.RawMessage(`{"path":"f.txt","oldText":"beta","newText":"gamma"}`), nil); err != nil {
		t.Fatal(err)
	}
	diff, err := ws.ExportDiff(context.Background())
	if err != nil || !strings.Contains(diff, "-alpha") || !strings.Contains(diff, "+gamma") {
		t.Fatalf("expected clean diff after write+edit, got %q err=%v", diff, err)
	}
	// Open-network backend downgrades new calls from Contained to ReplayUnsafe.
	bNet, err := NewDockerBackend(DockerConfig{Workspace: ws, Image: "alpine:3.20", AllowNetwork: true})
	if err != nil {
		t.Fatal(err)
	}
	netTools, err := NewTools(bNet, codingtools.ModeExecute)
	if err != nil {
		t.Fatal(err)
	}
	for _, tl := range netTools {
		if tl.Spec().Name == "bash" {
			if rp, ok := tl.(durable.ToolReplayPolicy); ok && rp.ReplayPolicy() == durable.ReplayContained {
				t.Fatal("open-network backend must not enable ReplayContained")
			}
		}
	}
}

func detectLocalDockerImage(t *testing.T) string {
	t.Helper()
	if err := exec.Command("docker", "info", "--format", "{{.ServerVersion}}").Run(); err != nil {
		t.Skipf("docker daemon unavailable: %v", err)
	}
	for _, candidate := range []string{"alpine:3.20", "nginx:1.27-alpine", "redis:7.4-alpine", "golang:1.27.1-bookworm"} {
		if err := exec.Command("docker", "image", "inspect", candidate).Run(); err == nil {
			return candidate
		}
	}
	t.Skip("no local lightweight docker image found")
	return ""
}

func TestWorkspaceSnapshotRestoreCorruptFreezeAndDiff(t *testing.T) {
	base := t.TempDir()
	src := filepath.Join(base, "repo")
	state := filepath.Join(base, "state")
	if err := os.MkdirAll(filepath.Join(src, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, ".git", "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "a.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	ws, err := OpenPrivateCopy(src, state)
	if err != nil {
		t.Fatal(err)
	}
	workDir, err := ws.WorkDir()
	if err != nil {
		t.Fatal(err)
	}
	// .git must be excluded from private copy.
	if _, err := os.Stat(filepath.Join(workDir, ".git")); !os.IsNotExist(err) {
		t.Fatal(".git should be excluded from private workspace")
	}

	snap1, err := ws.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "a.txt"), []byte("dirty\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Original checkout must stay completely untouched.
	srcBytes, _ := os.ReadFile(filepath.Join(src, "a.txt"))
	if string(srcBytes) != "v1\n" {
		t.Fatalf("source checkout polluted: %q", string(srcBytes))
	}

	// Restore brings live copy back to v1.
	if err := ws.Restore(context.Background(), snap1); err != nil {
		t.Fatal(err)
	}
	workDir2, _ := ws.WorkDir()
	got, _ := os.ReadFile(filepath.Join(workDir2, "a.txt"))
	if string(got) != "v1\n" {
		t.Fatalf("restore failed, got %q", string(got))
	}

	// Mutate live copy and export unified diff.
	if err := os.WriteFile(filepath.Join(workDir2, "a.txt"), []byte("v2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	diff, err := ws.ExportDiff(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(diff, "-v1") || !strings.Contains(diff, "+v2") {
		t.Fatalf("unexpected unified diff:\n%s", diff)
	}

	// Corrupt snapshot data -> Restore must freeze workspace.
	if err := os.WriteFile(filepath.Join(ws.snapshotsDir(), snap1, "data", "a.txt"), []byte("tampered\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ws.Restore(context.Background(), snap1); !errors.Is(err, ErrWorkspaceFrozen) {
		t.Fatalf("expected ErrWorkspaceFrozen on corrupt snapshot, got %v", err)
	}
	if !ws.IsFrozen() {
		t.Fatal("workspace must remain frozen after snapshot corruption")
	}
}

func TestDockerDaemonUnreachableFreezesWorkspace(t *testing.T) {
	base := t.TempDir()
	src := filepath.Join(base, "repo")
	state := filepath.Join(base, "state")
	_ = os.MkdirAll(src, 0o755)
	ws, err := OpenPrivateCopy(src, state)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewDockerBackend(DockerConfig{
		Workspace: ws,
		Image:     "alpine:3.20",
		ExecDocker: func(context.Context, []string) (string, string, int, error) {
			return "", "Cannot connect to the Docker daemon", 1, errors.New("exit 1")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.EnsureStopped(context.Background(), "intent-x"); !errors.Is(err, ErrWorkspaceFrozen) {
		t.Fatalf("expected ErrWorkspaceFrozen when daemon unreachable, got %v", err)
	}
	if !ws.IsFrozen() {
		t.Fatal("workspace should be frozen")
	}
}

func TestRealDockerNetworkNoneReadOnlyAndOrphanKill(t *testing.T) {
	image := detectLocalDockerImage(t)
	base := t.TempDir()
	src := filepath.Join(base, "repo")
	state := filepath.Join(base, "state")
	_ = os.MkdirAll(src, 0o755)
	_ = os.WriteFile(filepath.Join(src, "in.txt"), []byte("seed\n"), 0o644)

	ws, err := OpenPrivateCopy(src, state)
	if err != nil {
		t.Fatal(err)
	}
	var events []DockerEvent
	b, err := NewDockerBackend(DockerConfig{
		Workspace: ws,
		Image:     image,
		OnEvent:   func(e DockerEvent) { events = append(events, e) },
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Root filesystem must be read-only, while /work is writable.
	ctx := agent.WithIdentity(context.Background(), agent.RequestIdentity{TraceID: "tr-dk", AgentID: "root", IntentID: "intent-rw-1"})
	res, err := b.RunCommand(ctx, "touch /ro_fail 2>/dev/null && echo BAD || echo RO_OK; echo hello >> /work/in.txt", 15*time.Second, nil)
	if err != nil || res.ExitCode != 0 || !strings.Contains(res.Output, "RO_OK") {
		t.Fatalf("read-only root check failed: res=%+v err=%v", res, err)
	}
	data, _ := b.ReadFile(ctx, "in.txt")
	if string(data) != "seed\nhello\n" {
		t.Fatalf("expected /work mutation, got %q", string(data))
	}

	// 2. Network isolation: container must have no non-loopback routes/interfaces.
	resNet, err := b.RunCommand(ctx, "cat /proc/net/route | wc -l", 15*time.Second, nil)
	if err != nil || resNet.ExitCode != 0 || strings.TrimSpace(resNet.Output) != "1" {
		t.Fatalf("expected empty route table (header only = 1 line) under --network=none, got res=%+v err=%v", resNet, err)
	}

	// 3. Orphan container cleanup by deterministic IntentID name.
	orphanIntent := "intent-orphan-kill-" + fmt.Sprintf("%d", time.Now().UnixNano())
	cname := ContainerName(orphanIntent)
	startCmd := exec.Command("docker", "run", "-d", "--rm", "--name", cname, "--network=none", image, "sleep", "60")
	if out, err := startCmd.CombinedOutput(); err != nil {
		t.Fatalf("start orphan container: %v: %s", err, string(out))
	}
	if err := b.EnsureStopped(context.Background(), orphanIntent); err != nil {
		t.Fatalf("EnsureStopped: %v", err)
	}
	// Verify container is completely gone.
	if err := exec.Command("docker", "inspect", cname).Run(); err == nil {
		t.Fatalf("orphan container %s still exists after EnsureStopped", cname)
	}
	if len(events) < 2 {
		t.Fatalf("expected docker events recorded, got %d", len(events))
	}
}

// TestSIGKILLContainedBashFiveWindows executes real child processes killed with SIGKILL
// across all 5 crash windows and verifies non-idempotent bash append keeps exactly 1 line,
// external webhook runs at most once, and original source checkout stays clean.
func TestSIGKILLContainedBashFiveWindows(t *testing.T) {
	image := detectLocalDockerImage(t)

	var webhookHits atomic.Int32
	webhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer webhook.Close()

	windows := []string{
		"after_snapshot",
		"after_intent",
		"after_write_before_receipt",
		"during_rollback",
		"after_receipt",
	}
	for _, win := range windows {
		t.Run(win, func(t *testing.T) {
			base := t.TempDir()
			src := filepath.Join(base, "repo")
			state := filepath.Join(base, "state")
			dbPath := filepath.Join(base, "durable.sqlite")
			readyFile := filepath.Join(base, "ready")
			_ = os.MkdirAll(src, 0o755)
			_ = os.WriteFile(filepath.Join(src, "log.txt"), []byte("init\n"), 0o644)

			// First run: crash with real SIGKILL at the target window.
			cmd := exec.Command(os.Args[0], "-test.run=^TestSIGKILLHelper$")
			cmd.Env = append(os.Environ(),
				"GOPI_SIGKILL_HELPER=1",
				"GOPI_SIGKILL_PHASE=crash",
				"GOPI_SIGKILL_WINDOW="+win,
				"GOPI_SIGKILL_SRC="+src,
				"GOPI_SIGKILL_STATE="+state,
				"GOPI_SIGKILL_DB="+dbPath,
				"GOPI_SIGKILL_READY="+readyFile,
				"GOPI_SIGKILL_IMAGE="+image,
			)
			if err := cmd.Start(); err != nil {
				t.Fatalf("start helper: %v", err)
			}
			// Wait for child to hit exact crash window barrier.
			deadline := time.Now().Add(20 * time.Second)
			for time.Now().Before(deadline) {
				if _, err := os.Stat(readyFile); err == nil {
					break
				}
				time.Sleep(15 * time.Millisecond)
			}
			if _, err := os.Stat(readyFile); err != nil {
				_ = cmd.Process.Kill()
				t.Fatalf("helper never reached barrier %s", win)
			}
			if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
				t.Fatalf("SIGKILL: %v", err)
			}
			_ = cmd.Wait()

			// If window is during_rollback, trigger one intermediate recovery that ALSO gets SIGKILLed mid-rollback!
			if win == "during_rollback" {
				_ = os.Remove(readyFile)
				cmd2 := exec.Command(os.Args[0], "-test.run=^TestSIGKILLHelper$")
				cmd2.Env = append(os.Environ(),
					"GOPI_SIGKILL_HELPER=1",
					"GOPI_SIGKILL_PHASE=crash_rollback",
					"GOPI_SIGKILL_WINDOW="+win,
					"GOPI_SIGKILL_SRC="+src,
					"GOPI_SIGKILL_STATE="+state,
					"GOPI_SIGKILL_DB="+dbPath,
					"GOPI_SIGKILL_READY="+readyFile,
					"GOPI_SIGKILL_IMAGE="+image,
				)
				if err := cmd2.Start(); err != nil {
					t.Fatalf("start rollback helper: %v", err)
				}
				deadline2 := time.Now().Add(20 * time.Second)
				for time.Now().Before(deadline2) {
					if _, err := os.Stat(readyFile); err == nil {
						break
					}
					time.Sleep(15 * time.Millisecond)
				}
				_ = cmd2.Process.Signal(syscall.SIGKILL)
				_ = cmd2.Wait()
			}

			// Final recovery run: must finish cleanly and keep exactly 1 appended line.
			rec := exec.Command(os.Args[0], "-test.run=^TestSIGKILLHelper$")
			rec.Env = append(os.Environ(),
				"GOPI_SIGKILL_HELPER=1",
				"GOPI_SIGKILL_PHASE=recover",
				"GOPI_SIGKILL_WINDOW="+win,
				"GOPI_SIGKILL_SRC="+src,
				"GOPI_SIGKILL_STATE="+state,
				"GOPI_SIGKILL_DB="+dbPath,
				"GOPI_SIGKILL_IMAGE="+image,
			)
			if out, err := rec.CombinedOutput(); err != nil {
				t.Fatalf("recovery failed for window %s: %v\n%s", win, err, string(out))
			}

			ws, err := OpenPrivateCopy(src, state)
			if err != nil {
				t.Fatal(err)
			}
			workDir, _ := ws.WorkDir()
			gotBytes, err := os.ReadFile(filepath.Join(workDir, "log.txt"))
			if err != nil {
				t.Fatal(err)
			}
			if string(gotBytes) != "init\nappended\n" {
				t.Fatalf("window %s: expected exactly one append, got %q", win, string(gotBytes))
			}
			srcBytes, _ := os.ReadFile(filepath.Join(src, "log.txt"))
			if string(srcBytes) != "init\n" {
				t.Fatalf("window %s: original checkout polluted: %q", win, string(srcBytes))
			}
		})
	}

	// External (ReplayUnsafe) webhook crash test: receives exactly 1 HTTP call and marks interrupted.
	base := t.TempDir()
	dbPath := filepath.Join(base, "ext.sqlite")
	readyFile := filepath.Join(base, "ext-ready")
	cmd := exec.Command(os.Args[0], "-test.run=^TestSIGKILLHelper$")
	cmd.Env = append(os.Environ(),
		"GOPI_SIGKILL_HELPER=1",
		"GOPI_SIGKILL_PHASE=ext_crash",
		"GOPI_SIGKILL_DB="+dbPath,
		"GOPI_SIGKILL_READY="+readyFile,
		"GOPI_SIGKILL_WEBHOOK="+webhook.URL,
	)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	_ = cmd.Process.Signal(syscall.SIGKILL)
	_ = cmd.Wait()

	rec := exec.Command(os.Args[0], "-test.run=^TestSIGKILLHelper$")
	rec.Env = append(os.Environ(),
		"GOPI_SIGKILL_HELPER=1",
		"GOPI_SIGKILL_PHASE=ext_recover",
		"GOPI_SIGKILL_DB="+dbPath,
		"GOPI_SIGKILL_WEBHOOK="+webhook.URL,
	)
	if out, err := rec.CombinedOutput(); err != nil {
		t.Fatalf("external recovery failed: %v\n%s", err, string(out))
	}
	if hits := webhookHits.Load(); hits != 1 {
		t.Fatalf("expected external webhook hit exactly once, got %d", hits)
	}
}

func TestSIGKILLHelper(t *testing.T) {
	if os.Getenv("GOPI_SIGKILL_HELPER") != "1" {
		return
	}
	phase := os.Getenv("GOPI_SIGKILL_PHASE")
	win := os.Getenv("GOPI_SIGKILL_WINDOW")
	dbPath := os.Getenv("GOPI_SIGKILL_DB")
	readyFile := os.Getenv("GOPI_SIGKILL_READY")
	ctx := context.Background()

	blockAt := func() {
		_ = os.WriteFile(readyFile, []byte("ready"), 0o644)
		select {} // wait for SIGKILL
	}

	if phase == "ext_crash" || phase == "ext_recover" {
		rt, err := durable.Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer rt.Close()
		webhookURL := os.Getenv("GOPI_SIGKILL_WEBHOOK")
		if err := rt.Register(durable.TaskDefinition{
			Kind: "ext", Version: 1, InitialPhase: "run",
			Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
				out, err := task.Tool(ctx, durable.ToolCall{
					Key: "hook/0", Name: "webhook", Arguments: map[string]string{"url": webhookURL}, Replay: durable.ReplayUnsafe,
				}, func(ctx context.Context, _ durable.ToolIntent) (any, error) {
					resp, err := http.Post(webhookURL, "text/plain", strings.NewReader("hi"))
					if err != nil {
						return nil, err
					}
					resp.Body.Close()
					if phase == "ext_crash" {
						blockAt()
					}
					return "sent", nil
				})
				if err != nil {
					return err
				}
				if phase == "ext_recover" && out.Status != durable.ToolInterrupted {
					t.Fatalf("expected ToolInterrupted, got %s", out.Status)
				}
				return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete(out.Status) })
			}},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := rt.Submit(ctx, durable.Submission{Key: "ext-job", Kind: "ext", Version: 1}); err != nil {
			t.Fatal(err)
		}
		if err := rt.RunUntilIdle(ctx); err != nil {
			t.Fatal(err)
		}
		return
	}

	ws, err := OpenPrivateCopy(os.Getenv("GOPI_SIGKILL_SRC"), os.Getenv("GOPI_SIGKILL_STATE"))
	if err != nil {
		t.Fatal(err)
	}
	backend, err := NewDockerBackend(DockerConfig{
		Workspace: ws,
		Image:     os.Getenv("GOPI_SIGKILL_IMAGE"),
	})
	if err != nil {
		t.Fatal(err)
	}
	rt, err := durable.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	if err := rt.Register(durable.TaskDefinition{
		Kind: "bash-job", Version: 1, InitialPhase: "run",
		Phases: map[string]durable.PhaseFunc{"run": func(ctx context.Context, task *durable.TaskContext) error {
			out, err := task.Tool(ctx, durable.ToolCall{
				Key: "bash/0", Name: "bash", Arguments: map[string]string{"cmd": "echo appended >> /work/log.txt"},
				Replay: durable.ReplayContained,
				Recovery: &durable.ToolRecovery{
					Prepare: func(ctx context.Context, _ string) (string, error) {
						ref, err := ws.Snapshot(ctx)
						if err != nil {
							return "", err
						}
						if phase == "crash" && win == "after_snapshot" {
							blockAt()
						}
						return ref, nil
					},
					Recover: func(ctx context.Context, intent durable.ToolIntent) error {
						if err := backend.EnsureStopped(ctx, intent.ID); err != nil {
							return err
						}
						if phase == "crash_rollback" && win == "during_rollback" {
							blockAt()
						}
						return ws.Restore(ctx, intent.SnapshotRef)
					},
					Cleanup: func(_ context.Context, ref string) {
						ws.CleanupSnapshot(ref)
					},
				},
			}, func(ctx context.Context, intent durable.ToolIntent) (any, error) {
				if phase == "crash" && win == "after_intent" {
					blockAt()
				}
				execCtx := agent.WithToolIdentity(ctx, "tc-1", intent.ID)
				res, err := backend.RunCommand(execCtx, "echo appended >> /work/log.txt", 15*time.Second, nil)
				if err != nil {
					return nil, err
				}
				if res.ExitCode != 0 {
					return nil, fmt.Errorf("exit %d: %s", res.ExitCode, res.Output)
				}
				if phase == "crash" && (win == "after_write_before_receipt" || win == "during_rollback") {
					blockAt()
				}
				return res.Output, nil
			})
			if err != nil {
				return err
			}
			if phase == "crash" && win == "after_receipt" {
				blockAt()
			}
			if out.Status != durable.ToolCompleted {
				return fmt.Errorf("unexpected status %s", out.Status)
			}
			return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete("ok") })
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Submit(ctx, durable.Submission{Key: "bash-1", Kind: "bash-job", Version: 1}); err != nil {
		t.Fatal(err)
	}
	if err := rt.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
}
