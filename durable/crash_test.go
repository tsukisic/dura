package durable_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/durable"
)

const crashExit = 86

func TestSQLiteCrashRecovery(t *testing.T) {
	for _, test := range []struct {
		name     string
		policy   durable.ReplayPolicy
		window   string
		status   durable.ToolStatus
		attempts int
	}{
		{"safe_intent", durable.ReplaySafe, "effect", durable.ToolCompleted, 2},
		{"unsafe_intent", durable.ReplayUnsafe, "effect", durable.ToolInterrupted, 1},
		{"unsafe_receipt", durable.ReplayUnsafe, "receipt", durable.ToolCompleted, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			dir := t.TempDir()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSQLiteCrashProcess$")
			cmd.Env = append(os.Environ(),
				"GOPI_CRASH_DIR="+dir,
				"GOPI_CRASH_POLICY="+string(test.policy),
				"GOPI_CRASH_WINDOW="+test.window)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crashExit {
				t.Fatalf("crash subprocess: %v\n%s", err, output)
			}

			r, err := durable.Open(filepath.Join(dir, "state.sqlite"))
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			req := durable.Submission{Key: "request", Kind: "effect", Version: 1}
			id, err := r.Submit(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			before, err := r.GetTask(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if before.Status != durable.Pending || before.Phase != "apply" || string(before.Checkpoint) != "42" {
				t.Fatalf("recovered checkpoint: %+v", before)
			}
			if err := r.Register(effectTask(dir, test.policy, "")); err != nil {
				t.Fatal(err)
			}
			if err := r.RunUntilIdle(ctx); err != nil {
				t.Fatal(err)
			}
			task, err := r.Wait(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			var outcome durable.ToolOutcome
			if task.Status != durable.Completed || json.Unmarshal(task.Result, &outcome) != nil ||
				outcome.Status != test.status {
				t.Fatalf("settled task: %+v, result %s", task, task.Result)
			}
			effects, err := os.ReadFile(filepath.Join(dir, "effects.log"))
			if err != nil {
				t.Fatal(err)
			}
			ids := strings.Fields(string(effects))
			if len(ids) != test.attempts {
				t.Fatalf("observed %d external attempts, want %d", len(ids), test.attempts)
			}
			for _, id := range ids {
				if id != outcome.Intent.ID || id == "" {
					t.Fatalf("external operation ID %q, want %q", id, outcome.Intent.ID)
				}
			}
		})
	}
}

func TestSQLiteCrashProcess(t *testing.T) {
	dir := os.Getenv("GOPI_CRASH_DIR")
	if dir == "" {
		t.Skip("crash subprocess helper")
	}
	r, err := durable.Open(filepath.Join(dir, "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	policy := durable.ReplayPolicy(os.Getenv("GOPI_CRASH_POLICY"))
	if err := r.Register(effectTask(dir, policy, os.Getenv("GOPI_CRASH_WINDOW"))); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := r.Submit(ctx, durable.Submission{Key: "request", Kind: "effect", Version: 1}); err != nil {
		t.Fatal(err)
	}
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	t.Fatal("phase did not reach the crash window")
}

func effectTask(dir string, policy durable.ReplayPolicy, crashWindow string) durable.TaskDefinition {
	return durable.TaskDefinition{
		Kind:         "effect",
		Version:      1,
		InitialPhase: "prepare",
		Phases: map[string]durable.PhaseFunc{
			"prepare": func(ctx context.Context, task *durable.TaskContext) error {
				return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Checkpoint("apply", 42) })
			},
			"apply": func(ctx context.Context, task *durable.TaskContext) error {
				outcome, err := task.Tool(ctx, durable.ToolCall{
					Key: "once", Name: "external-write", Arguments: task.Task().Checkpoint, Replay: policy,
				}, func(_ context.Context, intent durable.ToolIntent) (any, error) {
					if err := writeEffect(dir, intent.ID); err != nil {
						return nil, err
					}
					if crashWindow == "effect" {
						os.Exit(crashExit)
					}
					return "logged", nil
				})
				if err != nil {
					return err
				}
				if crashWindow == "receipt" && outcome.Status == durable.ToolCompleted {
					os.Exit(crashExit)
				}
				return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete(outcome) })
			},
		},
	}
}

func writeEffect(dir, id string) error {
	file, err := os.OpenFile(filepath.Join(dir, "effects.log"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, writeErr := file.WriteString(id + "\n")
	syncErr := file.Sync()
	return errors.Join(writeErr, syncErr, file.Close())
}
