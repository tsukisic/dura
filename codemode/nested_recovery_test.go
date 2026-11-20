package codemode_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/session"
)

func TestNestedEffectsRecoverThroughDurableSession(t *testing.T) {
	for _, policy := range []durable.ReplayPolicy{durable.ReplayUnsafe, durable.ReplaySafe} {
		t.Run(string(policy), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			dir := t.TempDir()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestNestedEffectsCrashProcess$")
			cmd.Env = append(os.Environ(), "GOPI_NESTED_CRASH_DIR="+dir, "GOPI_NESTED_CRASH_POLICY="+string(policy))
			data, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crashStatus {
				t.Fatalf("crash process: %v\n%s", err, data)
			}

			s := openNestedSession(t, ctx, dir, policy, false, "")
			if !s.HasPending() {
				t.Fatal("reopened session has no pending tool call")
			}
			if err := s.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			var result string
			for _, msg := range s.Messages() {
				if msg.Role == "tool" {
					if msg.IsError {
						t.Fatalf("unexpected outer tool error: %+v", msg.Content)
					}
					for _, block := range msg.Content {
						result += block.Text + "\n"
					}
				}
			}
			want := "completed|external outcome unknown after interrupted execution"
			attempts := 2
			if policy == durable.ReplaySafe {
				want, attempts = "completed|retried", 3
			}
			if !strings.Contains(result, want) {
				t.Fatalf("script result = %q, want %q", result, want)
			}
			log, err := os.ReadFile(filepath.Join(dir, "nested.log"))
			if err != nil {
				t.Fatal(err)
			}
			lines := strings.Fields(string(log))
			if len(lines) != attempts || !strings.HasPrefix(lines[0], "first:") ||
				!strings.HasPrefix(lines[1], "second:") {
				t.Fatalf("effect attempts: %q", log)
			}
			if attempts == 3 && lines[1] != lines[2] {
				t.Fatalf("safe retry changed its intent ID: %q", log)
			}
		})
	}
}

func TestNestedEffectsCrashProcess(t *testing.T) {
	dir := os.Getenv("GOPI_NESTED_CRASH_DIR")
	if dir == "" {
		t.Skip("crash subprocess helper")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := openNestedSession(t, ctx, dir, durable.ReplayPolicy(os.Getenv("GOPI_NESTED_CRASH_POLICY")), true, "")
	if err := s.Prompt(ctx, "run"); err != nil {
		t.Fatal(err)
	}
	t.Fatal("nested crash was not reached")
}

func openNestedSession(t *testing.T, ctx context.Context, dir string, policy durable.ReplayPolicy, crash bool, replayCode string) *durablesession.Session {
	t.Helper()
	record := func(name, result string, position int) testTool {
		return testTool{name, func(ctx context.Context, _ json.RawMessage) ([]agent.Block, error) {
			intent, ok := durablesession.ToolIntentFromContext(ctx)
			if !ok || intent.ID == "" || intent.Name != name || !strings.HasSuffix(intent.Key, fmt.Sprintf("/%d", position)) ||
				agent.ToolCallID(ctx) != fmt.Sprintf("outer/%d", position) {
				return nil, fmt.Errorf("unexpected nested identity: %+v, model call %q", intent, agent.ToolCallID(ctx))
			}
			if err := appendNestedAttempt(filepath.Join(dir, "nested.log"), name+":"+intent.ID); err != nil {
				return nil, err
			}
			if crash && name == "second" {
				os.Exit(crashStatus)
			}
			return []agent.Block{{Type: "text", Text: result}}, nil
		}}
	}
	var second agent.Tool = record("second", "retried", 2)
	if policy == durable.ReplaySafe {
		second = readOnly{second.(testTool)}
	}
	tool := replayScriptTool{Tool: newTool(t, record("first", "completed", 1), second), code: replayCode}
	provider := replayProvider(func(req agent.Request) agent.Reply {
		if req.Messages[len(req.Messages)-1].Role == "tool" {
			return agent.Reply{Content: []agent.Block{{Type: "text", Text: "done"}}, StopReason: "stop"}
		}
		const code = `
const first = await tools.first({value: "1"});
try {
  return first + "|" + await tools.second({value: "2"});
} catch (err) {
  return first + "|" + err.message;
}`
		args, _ := json.Marshal(map[string]string{"code": code})
		return agent.Reply{Content: []agent.Block{{Type: "tool_call", ID: "outer", Name: "codemode", Arguments: args}}, StopReason: "tool_use"}
	})
	s, err := durablesession.Open(ctx, filepath.Join(dir, "session.sqlite"), session.Config{
		Provider: provider, Model: "test", Tools: []agent.Tool{tool},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// The wrapper lets the test change replay control flow without replacing
// the stored outer arguments or changing the catalog fingerprint.
type replayScriptTool struct {
	agent.Tool
	code string
}

func (replayScriptTool) ReplayPolicy() durable.ReplayPolicy { return durable.ReplayUnsafe }
func (replayScriptTool) DurableNestedEffects() bool         { return true }

func (t replayScriptTool) Execute(ctx context.Context, args json.RawMessage, update func(string)) ([]agent.Block, error) {
	if t.code != "" {
		args, _ = json.Marshal(map[string]string{"code": t.code})
	}
	return t.Tool.Execute(ctx, args, update)
}

type replayProvider func(agent.Request) agent.Reply

func (p replayProvider) Stream(_ context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	return p(req), nil
}

func appendNestedAttempt(path, line string) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = file.WriteString(line + "\n")
	return errors.Join(err, file.Sync(), file.Close())
}

func TestNestedRecoveryRejectsDivergedScripts(t *testing.T) {
	for _, test := range []struct {
		name string
		code string
	}{
		{"arguments", `return await tools.first({value: "changed"})`},
		{"order", `return await tools.second({value: "2"})`},
		{"shortened", `return await tools.first({value: "1"})`},
		{"batch", `return await Promise.allSettled([tools.first({value: "1"}), tools.second({value: "changed"})])`},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			dir := t.TempDir()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestNestedEffectsCrashProcess$")
			cmd.Env = append(os.Environ(), "GOPI_NESTED_CRASH_DIR="+dir, "GOPI_NESTED_CRASH_POLICY=safe")
			data, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != crashStatus {
				t.Fatalf("crash process: %v\n%s", err, data)
			}
			s := openNestedSession(t, ctx, dir, durable.ReplaySafe, false, test.code)
			if err := s.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			conflict := false
			for _, message := range s.Messages() {
				if message.Role == "tool" && message.IsError {
					for _, block := range message.Content {
						conflict = conflict || strings.Contains(block.Text, durable.ErrConflict.Error())
					}
				}
			}
			if !conflict {
				t.Fatal("replay did not report the call sequence conflict")
			}
			log, err := os.ReadFile(filepath.Join(dir, "nested.log"))
			if err != nil || len(strings.Fields(string(log))) != 2 {
				t.Fatalf("conflicting replay ran a tool: %q, %v", log, err)
			}
		})
	}
}
