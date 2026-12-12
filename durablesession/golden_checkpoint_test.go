package durablesession

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

func TestGoldenCheckpointBytes(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fixedTime := time.Date(2026, 12, 4, 14, 0, 0, 0, time.UTC)
	retryTime := fixedTime.Add(5 * time.Second)
	var fp [sha256.Size]byte
	for i := range fp {
		fp[i] = byte(i + 1)
	}

	req := requestState{
		ToolExecution:     agent.ToolExecutionParallel,
		ID:                "req-1",
		Model:             "test-model",
		System:            "sys",
		PromptContext:     "ctx",
		ProviderVersion:   "pv1",
		ModelRouteVersion: "rv1",
		ProviderPinned:    true,
		PreflightDone:     true,
		OverflowRetried:   false,
		Tools: []declaredTool{
			{
				Spec: agent.ToolSpec{
					Name:        "read",
					Description: "read file",
					Parameters:  json.RawMessage(`{"type":"object"}`),
				},
				Replay:      durable.ReplaySafe,
				Fingerprint: fp,
			},
		},
	}

	cases := []struct {
		name  string
		value any
		want  string
	}{
		{
			name:  "phasePrepare_bool",
			value: true,
			want:  `true`,
		},
		{
			name:  "phaseModel_requestState",
			value: req,
			want:  `{"toolExecution":"parallel","id":"req-1","model":"test-model","system":"sys","promptContext":"ctx","tools":[{"spec":{"name":"read","description":"read file","parameters":{"type":"object"}},"replay":"safe","fingerprint":[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32]}],"providerVersion":"pv1","modelRouteVersion":"rv1","providerPinned":true,"preflightDone":true}`,
		},
		{
			name: "phaseRetry_requestState",
			value: requestState{
				ID: "req-retry", Model: "m-retry", Attempt: 1,
				RetryFrom: "stream", RetryAt: &retryTime, LastError: "transient",
			},
			want: `{"id":"req-retry","model":"m-retry","attempt":1,"retryFrom":"stream","retryAt":"2026-12-04T14:00:05Z","lastError":"transient"}`,
		},
		{
			name: "phaseCompaction_compactionWait",
			value: compactionWait{
				Request:       requestState{ID: "req-cmp", Model: "m-cmp", OverflowRetried: true},
				TaskID:        7,
				OverflowError: "context overflow",
			},
			want: `{"request":{"id":"req-cmp","model":"m-cmp","overflowRetried":true},"taskId":7,"overflowError":"context overflow"}`,
		},
		{
			name: "toolTask_toolCheckpoint",
			value: toolCheckpoint{
				IntentID:           "intent-1",
				Replay:             durable.ReplayContained,
				Park:               json.RawMessage(`{"cursor":2}`),
				Wake:               &durable.Wake{Reason: durable.WakeSignal, Signal: "sig-1"},
				EffectiveArguments: json.RawMessage(`{"path":"b.txt"}`),
			},
			want: `{"intentId":"intent-1","replay":"contained","park":{"cursor":2},"wake":{"reason":"signal","signal":"sig-1"},"effectiveArguments":{"path":"b.txt"}}`,
		},
		{
			name: "compaction_summaryRequest",
			value: summaryRequest{
				FirstKept: "entry-9",
				Attempt:   2,
				Until:     fixedTime,
				Failure:   "rate limited",
			},
			want: `{"firstKept":"entry-9","attempt":2,"until":"2026-12-04T14:00:00Z","failure":"rate limited"}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := json.Marshal(tc.value)
			if err != nil {
				t.Fatalf("marshal %s: %v", tc.name, err)
			}
			if string(got) != tc.want {
				t.Errorf("%s JSON bytes drifted:\n  got:  %s\n  want: %s", tc.name, string(got), tc.want)
			}
		})
	}

	// Supported pendingTaskModel decoding forms:
	// 1) root {"model": ...} (phaseModel)
	// 2) nested {"request":{"model": ...}} (phaseToolTasks / phaseCompaction)
	// 3) phasePrepare bool checkpoint falling back to generationStart input
	t.Run("pendingTaskModel", func(t *testing.T) {
		m1, err := pendingTaskModel(durable.Task{
			Kind:       generationKind,
			Phase:      phaseModel,
			Checkpoint: json.RawMessage(`{"id":"r1","model":"root-model"}`),
		})
		if err != nil || m1 != "root-model" {
			t.Fatalf("root model = %q, err = %v", m1, err)
		}
		m2, err := pendingTaskModel(durable.Task{
			Kind:       generationKind,
			Phase:      phaseToolTasks,
			Checkpoint: json.RawMessage(`{"request":{"id":"r2","model":"nested-model"}}`),
		})
		if err != nil || m2 != "nested-model" {
			t.Fatalf("nested model = %q, err = %v", m2, err)
		}
		m3, err := pendingTaskModel(durable.Task{
			Kind:       generationKind,
			Phase:      phasePrepare,
			Checkpoint: json.RawMessage(`true`),
			Input:      json.RawMessage(`{"request":{"id":"r3","model":"prepare-fallback-model"}}`),
		})
		if err != nil || m3 != "prepare-fallback-model" {
			t.Fatalf("prepare fallback model = %q, err = %v", m3, err)
		}
	})
}

func TestGoldenReopenRecovery(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Run("model_retry_reopen", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		path := filepath.Join(t.TempDir(), "retry.sqlite")
		s1, err := Open(ctx, path, sdk.Config{
			Model: "test-model", Controls: sdk.NewControls(true),
			Provider: terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
				return agent.Reply{}, io.ErrUnexpectedEOF
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		s1.Subscribe(func(ev agent.Event) {
			if ev.Type == agent.EventAutoRetryStart {
				cancel()
			}
		})
		promptErr := s1.Prompt(ctx, "retry me")
		if err := s1.Close(); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(promptErr, context.Canceled) {
			t.Fatalf("interrupted prompt: %v", promptErr)
		}
		ctx = t.Context()
		snap, err := InspectSnapshot(ctx, path)
		if err != nil || snap.ActivePhase != phaseRetry {
			t.Fatalf("interrupted snapshot: %+v, %v", snap, err)
		}
		now := time.Now().Add(time.Minute)
		s2, err := openSession(ctx, path, sdk.Config{
			Model: "test-model", Controls: sdk.NewControls(true),
			Provider: terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
				return historyReply("retry-final-answer"), nil
			}),
		}, Options{}, func() (*durable.Runtime, error) {
			return durable.OpenWithOptions(path, durable.Options{Now: func() time.Time { return now }})
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := s2.Close(); err != nil {
				t.Error(err)
			}
		}()
		if err := s2.Resume(ctx); err != nil {
			t.Fatal(err)
		}
		if got, want := historyTexts(s2.Messages()), []string{"user:retry me", "assistant:retry-final-answer"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("reopened history = %v, want %v", got, want)
		}
	})

	t.Run("native_entries_transcript_reopen", func(t *testing.T) {
		t.Setenv("HOME", t.TempDir())
		ctx := t.Context()
		path := filepath.Join(t.TempDir(), "native-entries.sqlite")
		seed := []transcript.Entry{
			{ID: "n1", Type: transcript.EntryMessage, Message: &agent.Message{Role: "user", Content: []agent.Block{{Type: "text", Text: "linear q1"}}}},
			{ID: "n2", ParentID: "n1", Type: transcript.EntryMessage, Message: &agent.Message{Role: "assistant", Content: []agent.Block{{Type: "text", Text: "linear a1"}}}},
		}
		if err := SeedTranscript(ctx, path, sdk.Config{
			Model: "test-model",
			Provider: historyProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				return historyReply("linear a2"), nil
			}),
		}, seed); err != nil {
			t.Fatal(err)
		}

		entries, err := ReadTranscript(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 2 || entries[0].ID != "n1" || entries[1].ID != "n2" || entries[1].ParentID != "n1" {
			t.Fatalf("native ReadTranscript = %+v", entries)
		}

		s, err := Open(ctx, path, sdk.Config{
			Model: "test-model",
			Provider: historyProvider(func(_ context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
				return historyReply("linear a2"), nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Errorf("close session: %v", err)
			}
		})
		if err := s.Prompt(ctx, "linear q2"); err != nil {
			t.Fatal(err)
		}
		if got, want := historyTexts(s.Messages()), []string{
			"user:linear q1", "assistant:linear a1", "user:linear q2", "assistant:linear a2",
		}; !reflect.DeepEqual(got, want) {
			t.Fatalf("final history = %v, want %v", got, want)
		}
	})
}
