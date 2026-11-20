package codemode_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/codemode"
	"github.com/tsukisic/gopi/durable"
)

const crashStatus = 83

func TestEffectfulScriptRecoveryDoesNotRepeatNestedCalls(t *testing.T) {
	for _, test := range []struct {
		name   string
		window string
		want   durable.ToolStatus
	}{
		{"missing_receipt", "effect", durable.ToolInterrupted},
		{"stored_receipt", "receipt", durable.ToolCompleted},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			dir := t.TempDir()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestScriptCrashProcess$")
			cmd.Env = append(os.Environ(), "GOPI_CODEMODE_CRASH_DIR="+dir, "GOPI_CODEMODE_CRASH_WINDOW="+test.window)
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crashStatus {
				t.Fatalf("crash subprocess: %v\n%s", err, output)
			}

			runtime, id := openCrashRuntime(t, ctx, dir, "")
			defer runtime.Close()
			if err := runtime.RunUntilIdle(ctx); err != nil {
				t.Fatal(err)
			}
			task, err := runtime.Wait(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			var outcome durable.ToolOutcome
			if err := json.Unmarshal(task.Result, &outcome); err != nil || outcome.Status != test.want {
				t.Fatalf("outcome: %+v, error: %v", outcome, err)
			}
			data, err := os.ReadFile(filepath.Join(dir, "effects.log"))
			if err != nil || string(data) != "effect\n" {
				t.Fatalf("effects: %q, error: %v", data, err)
			}
		})
	}
}

func TestScriptCrashProcess(t *testing.T) {
	dir := os.Getenv("GOPI_CODEMODE_CRASH_DIR")
	if dir == "" {
		t.Skip("crash subprocess helper")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	runtime, _ := openCrashRuntime(t, ctx, dir, os.Getenv("GOPI_CODEMODE_CRASH_WINDOW"))
	defer runtime.Close()
	if err := runtime.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	t.Fatal("crash window was not reached")
}

func openCrashRuntime(t *testing.T, ctx context.Context, dir, crashWindow string) (*durable.Runtime, durable.TaskID) {
	t.Helper()
	tool, err := codemode.New([]agent.Tool{testTool{"effect", func(_ context.Context, _ json.RawMessage) ([]agent.Block, error) {
		file, err := os.OpenFile(filepath.Join(dir, "effects.log"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, err
		}
		_, writeErr := file.WriteString("effect\n")
		if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
			return nil, err
		}
		if crashWindow == "effect" {
			os.Exit(crashStatus)
		}
		return []agent.Block{{Type: "text", Text: "done"}}, nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	policy := tool.(interface{ ReplayPolicy() durable.ReplayPolicy }).ReplayPolicy()
	if policy != durable.ReplayUnsafe {
		t.Fatalf("effectful script policy = %q", policy)
	}
	runtime, err := durable.Open(filepath.Join(dir, "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	if err := runtime.Register(durable.TaskDefinition{
		Kind: "script", Version: 1, InitialPhase: "execute",
		Phases: map[string]durable.PhaseFunc{"execute": func(ctx context.Context, task *durable.TaskContext) error {
			const args = `{"code":"return await tools.effect({value: 'once'});"}`
			run := task.Tool
			if crashWindow == "" {
				run = task.ToolWithNestedEffects
			}
			outcome, err := run(ctx, durable.ToolCall{
				Key: "script", Name: tool.Spec().Name, Arguments: json.RawMessage(args), Replay: policy,
			}, func(ctx context.Context, intent durable.ToolIntent) (any, error) {
				return tool.Execute(ctx, intent.Arguments, nil)
			})
			if err != nil {
				return err
			}
			if crashWindow == "receipt" && outcome.Status == durable.ToolCompleted {
				os.Exit(crashStatus)
			}
			return task.Commit(ctx, func(tx *durable.Tx) error { return tx.Complete(outcome) })
		}},
	}); err != nil {
		t.Fatal(err)
	}
	id, err := runtime.Submit(ctx, durable.Submission{Key: "once", Kind: "script", Version: 1})
	if err != nil {
		t.Fatal(err)
	}
	return runtime, id
}
