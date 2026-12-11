package durablesession

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

type terminalRecoveryProvider func(context.Context, agent.Request) (agent.Reply, error)

func (provider terminalRecoveryProvider) Stream(
	ctx context.Context, request agent.Request, _ func(agent.Block) error,
) (agent.Reply, error) {
	return provider(ctx, request)
}

func TestTerminalGenerationRecovery(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, tc := range []struct {
		status durable.TaskStatus
		reason string
		prompt bool
	}{
		{status: durable.Faulted, reason: "generation crashed"},
		{status: durable.Orphaned, reason: "missing_task"},
		{status: durable.Canceled, reason: "stop requested", prompt: true},
	} {
		t.Run(string(tc.status), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "session.sqlite")
			seedTerminalGeneration(t, ctx, path, tc.status, tc.reason)

			var requests []agent.Request
			config := sdk.Config{Model: "test", Provider: terminalRecoveryProvider(
				func(_ context.Context, request agent.Request) (agent.Reply, error) {
					requests = append(requests, request)
					return agent.Reply{
						Content: []agent.Block{{Type: "text", Text: "continued"}}, StopReason: "stop",
					}, nil
				},
			)}
			s, err := Open(ctx, path, config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			})
			if !s.HasPending() {
				t.Fatal("terminal generation pointer was not restored")
			}
			var recoveryErr error
			if tc.prompt {
				recoveryErr = s.Prompt(ctx, "prompt submitted during recovery")
			} else {
				recoveryErr = s.Resume(ctx)
			}
			if recoveryErr == nil || !strings.Contains(recoveryErr.Error(), tc.reason) {
				t.Fatalf("recovery error = %v, want %q", recoveryErr, tc.reason)
			}
			if errors.Is(recoveryErr, context.Canceled) != (tc.status == durable.Canceled) {
				t.Fatalf("recovery cancellation = %v", recoveryErr)
			}
			if s.HasPending() || s.Busy() || len(requests) != 0 {
				t.Fatalf("after recovery: pending = %t, busy = %t, provider requests = %d",
					s.HasPending(), s.Busy(), len(requests))
			}
			state, err := s.readTaskState(ctx)
			if err != nil || state.Active != 0 || state.Aborted {
				t.Fatalf("retired generation state = %+v, %v", state, err)
			}
			if tc.status == durable.Canceled {
				if len(state.Steer) != 0 || len(state.FollowUp) != 0 {
					t.Fatalf("canceled generation should prune non-keep queues, got %+v", state)
				}
			} else {
				// Failure / orphaned recovery retains unconsumed queued inputs instead of dropping them.
				if len(state.Steer) != 1 || len(state.FollowUp) != 1 {
					t.Fatalf("failed/orphaned generation should retain queues, got steer=%d followUp=%d", len(state.Steer), len(state.FollowUp))
				}
				// Clear retained queues before testing fresh continuation prompt below.
				if _, err := s.Queue(ctx, true); err != nil {
					t.Fatal(err)
				}
			}
			checkRecoveredToolPair(t, s.Messages())

			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = Open(ctx, path, config)
			if err != nil {
				t.Fatal(err)
			}
			if s.HasPending() {
				t.Fatal("retired generation restored as pending")
			}
			checkRecoveredToolPair(t, s.Messages())
			if err := s.Prompt(ctx, "new prompt"); err != nil {
				t.Fatal(err)
			}
			if len(requests) != 1 || len(requests[0].Messages) != 5 {
				t.Fatalf("continuation requests = %+v", requests)
			}
			checkRecoveredToolPair(t, requests[0].Messages[:4])
			if last := requests[0].Messages[4]; last.Role != "user" || last.Content[0].Text != "new prompt" {
				t.Fatalf("continuation prompt = %+v", last)
			}
		})
	}
}

func checkRecoveredToolPair(t *testing.T, messages []agent.Message) {
	t.Helper()
	if len(messages) != 4 || messages[1].Role != "assistant" ||
		messages[2].Role != "tool" || messages[2].ToolCallID != "first" || messages[2].IsError ||
		messages[2].Content[0].Text != "recorded result" ||
		messages[3].Role != "tool" || messages[3].ToolCallID != "second" || !messages[3].IsError {
		t.Fatalf("recovered messages = %+v", messages)
	}
}

func seedTerminalGeneration(t *testing.T, ctx context.Context, path string, status durable.TaskStatus, reason string) {
	t.Helper()
	rt, err := durable.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rt.Close(); err != nil {
			t.Error(err)
		}
	}()
	err = rt.Register(durable.TaskDefinition{
		Kind: generationKind, Version: schemaVersion, InitialPhase: phaseToolTasks,
		Phases: map[string]durable.PhaseFunc{
			phaseToolTasks: func(context.Context, *durable.TaskContext) error { return errors.New(reason) },
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var id durable.TaskID
	err = rt.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		id, err = tx.Submit(durable.Submission{Kind: generationKind, Version: schemaVersion})
		if err != nil {
			return err
		}
		state := persistedState{
			Active: id, Aborted: status == durable.Canceled,
			Steer:    []QueuedMessage{{Message: textMessage("user", "stale steer")}},
			FollowUp: []QueuedMessage{{Message: textMessage("user", "stale follow-up")}},
		}
		for _, message := range []agent.Message{
			textMessage("user", "original prompt"),
			{Role: "assistant", Content: []agent.Block{
				{Type: "tool_call", ID: "first", Name: "effect", Arguments: json.RawMessage(`{}`)},
				{Type: "tool_call", ID: "second", Name: "effect", Arguments: json.RawMessage(`{}`)},
			}},
			{Role: "tool", ToolCallID: "first", Content: []agent.Block{{Type: "text", Text: "recorded result"}}},
		} {
			entry := transcript.MessageEntry(message)
			if err := appendEntry(tx, &state, &entry); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	if status == durable.Orphaned {
		if err := rt.Close(); err != nil {
			t.Fatal(err)
		}
		rt, err = durable.Open(path)
		if err != nil {
			t.Fatal(err)
		}
	}
	if status == durable.Canceled || status == durable.Orphaned {
		if err := rt.Cancel(ctx, id, "stop requested"); err != nil {
			t.Fatal(err)
		}
	}
	if err := rt.RunUntilIdle(ctx); err != nil {
		t.Fatal(err)
	}
	task, err := rt.GetTask(ctx, id)
	if err != nil || task.Status != status || task.Error != reason {
		t.Fatalf("seed terminal task = %+v, %v", task, err)
	}
}
