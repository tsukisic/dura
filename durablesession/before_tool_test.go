package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/codingtools"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/filejournal"
	"github.com/tsukisic/dura/sdk"
)

type observedContainedTool struct {
	agent.Tool
	resolve  func(json.RawMessage) (string, error)
	recovery *durable.ToolRecovery
}

func (tool observedContainedTool) ReplayPolicy() durable.ReplayPolicy  { return durable.ReplayContained }
func (tool observedContainedTool) ToolRecovery() *durable.ToolRecovery { return tool.recovery }
func (tool observedContainedTool) ResolveContainedPath(args json.RawMessage) (string, error) {
	return tool.resolve(args)
}

func TestContainedToolReleasesLockAfterIntentCommitFails(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	workDir, journalDir := t.TempDir(), t.TempDir()
	journal, err := filejournal.Open(workDir, journalDir)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := codingtools.New(workDir, []string{"write"})
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(workDir, "out")
	if err := os.WriteFile(target, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	key, err := codingtools.CanonicalMutationKey(target)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := filejournal.Wrap(tools, journal)[0]
	recovery := *wrapped.(interface{ ToolRecovery() *durable.ToolRecovery }).ToolRecovery()
	prepare := recovery.Prepare
	promptCtx, cancelPrompt := context.WithCancel(ctx)
	defer cancelPrompt()
	prepared, cleaned := false, false
	recovery.Prepare = func(ctx context.Context, intentKey string, args json.RawMessage) (string, error) {
		if bound, ok := codingtools.BoundMutationTarget(ctx); !ok || bound != key {
			return "", errors.New("snapshot taken without its mutation lock")
		}
		ref, err := prepare(ctx, intentKey, args)
		prepared = err == nil
		cancelPrompt()
		return ref, err
	}
	cleanup := recovery.Cleanup
	recovery.Cleanup = func(ctx context.Context, ref string) {
		if bound, ok := codingtools.BoundMutationTarget(ctx); ok && bound == key {
			cleaned = true
		}
		cleanup(ctx, ref)
	}
	tool := observedContainedTool{Tool: wrapped, recovery: &recovery, resolve: func(json.RawMessage) (string, error) {
		return target, nil
	}}
	provider := &scriptedProvider{handler: func(agent.Request) (agent.Reply, []agent.Block) {
		return toolReply("call", "write", `{"path":"out","content":"changed"}`)
	}}
	path := filepath.Join(t.TempDir(), "failed-intent.sqlite")
	session, err := durablesession.Open(ctx, path, sdk.Config{Provider: provider, Model: "test", Tools: []agent.Tool{tool}})
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Prompt(promptCtx, "write"); !errors.Is(err, context.Canceled) {
		t.Fatalf("prompt = %v", err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if !prepared || !cleaned {
		t.Fatalf("prepared=%v cleaned under lock=%v", prepared, cleaned)
	}
	owner, err := durable.AcquireOwnership(path)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := owner.InspectRaw(ctx)
	if err := errors.Join(err, owner.Close()); err != nil || len(raw.Tools) != 0 {
		t.Fatalf("intent survived rollback: %v, %v", raw.Tools, err)
	}
	entries, err := os.ReadDir(filepath.Join(journalDir, "file-journal"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("preimage survived rollback: %v, %v", entries, err)
	}
	if content, err := os.ReadFile(target); err != nil || string(content) != "original" {
		t.Fatalf("target = %q, %v", content, err)
	}
	if _, release, err := codingtools.LockMutationPath(ctx, key); err != nil {
		t.Fatal(err)
	} else {
		release()
	}
}

func TestBeforeToolGateReopenPreservesMemoAndDeadline(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	workDir, journalDir := t.TempDir(), t.TempDir()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	journal, err := filejournal.Open(workDir, journalDir)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := codingtools.New(workDir, []string{"write"})
	if err != nil {
		t.Fatal(err)
	}
	var calls int
	provider := &scriptedProvider{handler: func(agent.Request) (agent.Reply, []agent.Block) {
		calls++
		if calls == 1 {
			return toolReply("write-call", "write", `{"path":"out.txt","content":"approved"}`)
		}
		return textReply("done")
	}}
	var evaluations int
	hooks := durablesession.HookFuncs{OnPreToolUse: func(_ context.Context, event durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
		evaluations++
		if event.TaskID == 0 || event.ArgsDigest == "" || event.Now.IsZero() {
			return durablesession.PreToolUseResult{}, errors.New("missing gate identity")
		}
		if evaluations == 1 {
			(*event.Memo)["ticket"] = json.RawMessage("42")
		} else if string((*event.Memo)["ticket"]) != "42" {
			return durablesession.PreToolUseResult{Decision: durablesession.PreToolDeny, Reason: "lost memo"}, nil
		}
		if value, ok, err := event.ReadSignal("approve"); err != nil {
			return durablesession.PreToolUseResult{}, err
		} else if ok && string(value) == "true" && event.Wake != nil && event.Wake.Reason == durable.WakeSignal {
			return durablesession.PreToolUseResult{Decision: durablesession.PreToolAllow}, nil
		}
		return durablesession.PreToolUseResult{Sleep: &durablesession.PreToolSleep{
			Signals: []string{"approve"}, Duration: time.Duration(evaluations) * time.Hour,
		}}, nil
	}}
	open := func() *durablesession.Session {
		t.Helper()
		session, err := durablesession.OpenWithOptions(ctx, path,
			sdk.Config{Provider: provider, Model: "test", Tools: filejournal.Wrap(tools, journal)},
			durablesession.Options{Hooks: hooks})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := session.Close(); err != nil {
				t.Error(err)
			}
		})
		return session
	}
	inspect := func() durable.RawInspection {
		t.Helper()
		owner, err := durable.AcquireOwnership(path)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := owner.InspectRaw(ctx)
		if err := errors.Join(err, owner.Close()); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	session := open()
	if err := session.Prompt(ctx, "write"); !errors.Is(err, sdk.ErrSessionParked) {
		t.Fatalf("prompt = %v", err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	first := inspect()
	entries, err := os.ReadDir(filepath.Join(journalDir, "file-journal"))
	if err != nil || len(entries) != 0 || len(first.Tools) != 0 || !first.Parked || first.ParkUntil.IsZero() {
		t.Fatalf("initial gate: parked=%v until=%v intents=%v preimages=%v err=%v", first.Parked, first.ParkUntil, first.Tools, entries, err)
	}
	session = open()
	if err := session.Resume(ctx); !errors.Is(err, sdk.ErrSessionParked) {
		t.Fatalf("re-evaluate = %v", err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	second := inspect()
	if !second.ParkUntil.Equal(first.ParkUntil) || len(second.Tools) != 0 || evaluations != 2 {
		t.Fatalf("gate after reopen: until=%v intents=%v evaluations=%d", second.ParkUntil, second.Tools, evaluations)
	}
	session = open()
	list, err := session.Tasks(ctx)
	if err != nil || len(list.Tasks) != 1 {
		t.Fatalf("tasks = %+v, %v", list, err)
	}
	if result, err := session.SignalTask(ctx, list.Tasks[0].TaskID, "approve", json.RawMessage("true")); err != nil || result != sdk.TaskSignalDelivered {
		t.Fatalf("signal = %s, %v", result, err)
	}
	if err := session.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	if content, err := os.ReadFile(filepath.Join(workDir, "out.txt")); err != nil || string(content) != "approved" {
		t.Fatalf("write = %q, %v", content, err)
	}
}

func TestBeforeToolGateReevaluatesAfterConfigurationChanges(t *testing.T) {
	for _, change := range []string{"tools", "execution", "hooks"} {
		t.Run(change, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			ctx := t.Context()
			var executions int
			tool := batchTool{spec: agent.ToolSpec{Name: "effect"}, replay: durable.ReplaySafe, run: func(context.Context) ([]agent.Block, error) {
				executions++
				return []agent.Block{{Type: "text", Text: "allowed"}}, nil
			}}
			provider := batchModel([]string{"effect"}, make(chan []agent.Message, 1))
			hooks := durablesession.HookFuncs{OnPreToolUse: func(_ context.Context, event durablesession.PreToolUseEvent) (durablesession.PreToolUseResult, error) {
				if event.Wake != nil && event.Wake.Reason == durable.WakeGate {
					return durablesession.PreToolUseResult{}, nil
				}
				return durablesession.PreToolUseResult{Sleep: &durablesession.PreToolSleep{Signals: []string{"approval"}}}, nil
			}}
			session, err := durablesession.OpenMemoryWithOptions(ctx,
				sdk.Config{Provider: provider, Model: "test", Tools: []agent.Tool{tool}},
				durablesession.Options{Hooks: hooks})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := session.Close(); err != nil {
					t.Error(err)
				}
			}()
			if err := session.Prompt(ctx, "effect"); !errors.Is(err, sdk.ErrSessionParked) || executions != 0 {
				t.Fatalf("prompt = %v, executions = %d", err, executions)
			}
			tool.version = "switched"
			switch change {
			case "tools":
				_, err = session.SetTools([]agent.Tool{tool})
			case "execution":
				_, err = session.SetExecution(provider, "", []agent.Tool{tool})
			case "hooks":
				session.SetHooks(nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := session.Resume(ctx); err != nil || executions != 1 {
				t.Fatalf("resume = %v, executions = %d", err, executions)
			}
		})
	}
}
