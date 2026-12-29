package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/durablesession"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

const summarySystem = "You summarize conversation history for continuity."

type compactionProvider struct {
	stream func(context.Context, agent.Request) (agent.Reply, error)
}

func (p *compactionProvider) Stream(ctx context.Context, r agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	return p.stream(ctx, r)
}

func compactionReply(text string) agent.Reply {
	return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: text}}}
}

type compactionTool struct{ calls int }

func (*compactionTool) Spec() agent.ToolSpec { return agent.ToolSpec{Name: "check"} }

func (tool *compactionTool) Execute(context.Context, json.RawMessage, func(string)) ([]agent.Block, error) {
	tool.calls++
	return []agent.Block{{Type: "text", Text: "receipt"}}, nil
}

func openCompactionSession(t *testing.T, path string, config sdk.Config) *durablesession.Session {
	t.Helper()
	s, err := durablesession.Open(t.Context(), path, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func TestCompactionRestoresPinnedRequest(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{"manual", "threshold", "overflow"} {
		t.Run(reason, func(t *testing.T) {
			ctx := t.Context()
			runCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			path := filepath.Join(t.TempDir(), "session.sqlite")
			var summaryRequests, finalRequests []agent.Request
			var priorOverflow int
			tool := &compactionTool{}
			p := &compactionProvider{stream: func(_ context.Context, r agent.Request) (agent.Reply, error) {
				if r.System == summarySystem {
					summaryRequests = append(summaryRequests, r)
					if len(summaryRequests) == 1 {
						cancel()
					}
					return compactionReply("older context"), nil
				}
				if reason == "overflow" && len(r.Messages) == 3 {
					priorOverflow++
					return agent.Reply{}, agent.ErrContextOverflow
				}
				finalRequests = append(finalRequests, r)
				if reason == "threshold" && len(r.Messages) == 2 {
					return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
						Type: "tool_call", Name: tool.Spec().Name, ID: "check-latest",
					}}}, nil
				}
				return compactionReply("answer"), nil
			}}
			config := sdk.Config{Model: "pinned-model", Provider: p, Tools: []agent.Tool{tool}}
			if reason == "threshold" {
				config.AutoCompaction = sdk.AutoCompactionConfig{ThresholdTokens: 1, KeepLast: 1}
			}
			s := openCompactionSession(t, path, config)
			if err := s.Prompt(ctx, "first"); err != nil {
				t.Fatal(err)
			}
			var err error
			if reason == "manual" {
				// Leave an abandoned sibling between the selected ancestor and tip.
				if err := s.Prompt(ctx, "abandoned"); err != nil {
					t.Fatal(err)
				}
				if err := s.Fork(ctx, s.Entries()[1].ID); err != nil {
					t.Fatal(err)
				}
				if err := s.Prompt(ctx, "latest"); err != nil {
					t.Fatal(err)
				}
				err = s.CompactWithInstructions(runCtx, 2, "retain the outcome")
			} else {
				instructed := transcript.WithCompactionInstructions(runCtx, "retain the outcome")
				err = s.Prompt(instructed, "latest")
			}
			if !errors.Is(err, context.Canceled) || !s.HasPending() || len(summaryRequests) != 1 {
				t.Fatalf("interrupted compaction returned %v, pending=%t, attempts=%d", err, s.HasPending(), len(summaryRequests))
			}
			tail := s.Head()
			if slices.ContainsFunc(s.Entries(), func(e transcript.Entry) bool { return e.Type == transcript.EntryCompaction }) {
				t.Fatalf("compaction committed before reopen: %+v", s.Entries())
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}

			rt, err := durable.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			graph, err := rt.TaskGraph(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var taskID durable.TaskID
			for id, node := range graph.Tasks {
				if node.Kind == "dura.conversation.compaction" && node.Phase == "summarize" {
					taskID = id
					if reason == "manual" {
						if node.Owner != 0 {
							t.Fatalf("manual compaction owner=%d", node.Owner)
						}
					} else {
						parent := graph.Tasks[node.Owner]
						if parent.Status != durable.Waiting || !slices.Equal(parent.On, []durable.TaskID{id}) {
							t.Fatalf("generation wait=%+v", parent)
						}
					}
				}
			}
			if taskID == 0 {
				t.Fatalf("no persisted summarize phase in %+v", graph.Tasks)
			}
			saved, err := rt.GetTask(ctx, taskID)
			if err != nil {
				t.Fatal(err)
			}
			var checkpoint struct {
				FirstKept string `json:"firstKept"`
			}
			if err := json.Unmarshal(saved.Checkpoint, &checkpoint); err != nil || checkpoint.FirstKept == "" {
				t.Fatalf("invalid persisted compaction boundary: %s, %v", saved.Checkpoint, err)
			}
			boundary := checkpoint.FirstKept
			if err := rt.Close(); err != nil {
				t.Fatal(err)
			}

			config.Model = "current-model"
			config.AutoCompaction = sdk.AutoCompactionConfig{KeepLast: 99}
			config.Controls = sdk.NewControls(false)
			config.Controls.SetAutoCompaction(false)
			s = openCompactionSession(t, path, config)
			if !s.HasPending() {
				t.Fatal("reopened session lost pending compaction")
			}
			if err := s.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			if len(summaryRequests) != 2 || !reflect.DeepEqual(summaryRequests[0], summaryRequests[1]) ||
				summaryRequests[1].Model != "pinned-model" {
				t.Fatalf("recovered requests=%+v", summaryRequests)
			}
			for _, m := range summaryRequests[1].Messages {
				for _, b := range m.Content {
					if strings.Contains(b.Text, "abandoned") || b.Text == "latest" {
						t.Fatalf("summary crossed its selection: %+v", summaryRequests[1].Messages)
					}
				}
			}
			if reason == "overflow" && priorOverflow != 1 {
				t.Fatalf("overflowing request ran %d times", priorOverflow)
			}
			var summaries []transcript.Entry
			for _, entry := range s.Entries() {
				if entry.Type == transcript.EntryCompaction {
					summaries = append(summaries, entry)
				}
			}
			if len(summaries) != 1 || summaries[0].ParentID != tail || summaries[0].Compaction.FirstKeptID != boundary {
				t.Fatalf("committed summaries=%+v, tail=%q boundary=%q", summaries, tail, boundary)
			}
			if reason != "manual" {
				r := finalRequests[1]
				if len(r.Messages) != 2 || r.Messages[0].Content[0].Text != "Summary of earlier conversation:\nolder context" ||
					r.Messages[1].Content[0].Text != "latest" {
					t.Fatalf("generation input after compaction=%+v", r.Messages)
				}
			}
			if reason == "threshold" && tool.calls != 1 {
				t.Fatalf("recovered generation executed its tool %d times", tool.calls)
			}
			messages, entries := s.Messages(), s.Entries()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = openCompactionSession(t, path, config)
			if err := s.Resume(ctx); err != nil || s.HasPending() || len(summaryRequests) != 2 ||
				!reflect.DeepEqual(messages, s.Messages()) || !reflect.DeepEqual(entries, s.Entries()) {
				t.Fatalf("second reopen returned %v, pending=%t, attempts=%d", err, s.HasPending(), len(summaryRequests))
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			rt, err = durable.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer rt.Close()
			task, err := rt.GetTask(ctx, taskID)
			if err != nil || task.Status != durable.Completed || !strings.Contains(string(task.Result), summaries[0].ID) {
				t.Fatalf("compaction receipt=%+v err=%v", task, err)
			}
		})
	}
}

func TestCompactionSelectionSurvivesProcessCrash(t *testing.T) {
	t.Parallel()
	if path := os.Getenv("DURA_COMPACTION_CRASH_DB"); path != "" {
		cfg := sdk.Config{Model: "pinned", Provider: &compactionProvider{stream: func(_ context.Context, r agent.Request) (agent.Reply, error) {
			if r.System == summarySystem {
				// The first summary starts only after the cut is checkpointed.
				os.Exit(crashExitCode)
			}
			return compactionReply("answer"), nil
		}}}
		s := openCompactionSession(t, path, cfg)
		if err := s.Prompt(t.Context(), "question"); err != nil {
			t.Fatal(err)
		}
		t.Fatalf("crash child returned from Compact: %v", s.CompactWithInstructions(t.Context(), 1, "remember the question"))
	}

	path := filepath.Join(t.TempDir(), "session.sqlite")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCompactionSelectionSurvivesProcessCrash$")
	command.Env = append(os.Environ(), "DURA_COMPACTION_CRASH_DB="+path)
	output, err := command.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != crashExitCode {
		t.Fatalf("crash process = %v\n%s", err, output)
	}
	var requests int
	cfg := sdk.Config{Model: "after reopen", Provider: &compactionProvider{stream: func(_ context.Context, r agent.Request) (agent.Reply, error) {
		requests++
		if r.System != summarySystem || r.Model != "pinned" || len(r.Messages) != 2 ||
			r.Messages[0].Content[0].Text != "question" || !strings.Contains(r.Messages[1].Content[0].Text, "remember the question") {
			t.Errorf("recovered summary request = %+v", r)
		}
		return compactionReply("recap"), nil
	}}}
	s := openCompactionSession(t, path, cfg)
	tail := s.Head()
	if !s.HasPending() || len(s.Entries()) != 2 {
		t.Fatalf("reopened with pending=%t, entries=%+v", s.HasPending(), s.Entries())
	}
	if err := s.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	entries := s.Entries()
	last := entries[len(entries)-1]
	if requests != 1 || s.HasPending() || len(entries) != 3 || last.ParentID != tail ||
		last.Compaction == nil || last.Compaction.FirstKeptID != tail {
		t.Fatalf("resumed with %d requests, pending=%t, entries=%+v", requests, s.HasPending(), entries)
	}
}

func TestCompactionFailureAndEmptySelection(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{"manual", "threshold", "overflow"} {
		t.Run(reason, func(t *testing.T) {
			summarizations, overflows := 0, 0
			p := &compactionProvider{stream: func(_ context.Context, r agent.Request) (agent.Reply, error) {
				if r.System == summarySystem {
					summarizations++
					return agent.Reply{}, errors.New("summary provider failed")
				}
				if reason == "overflow" && len(r.Messages) >= 3 {
					overflows++
					return agent.Reply{}, agent.ErrContextOverflow
				}
				return compactionReply("answer"), nil
			}}
			config := sdk.Config{Model: "test", Provider: p}
			if reason == "threshold" {
				config.AutoCompaction = sdk.AutoCompactionConfig{ThresholdTokens: 1, KeepLast: 1}
			}
			path := filepath.Join(t.TempDir(), "session.sqlite")
			s := openCompactionSession(t, path, config)
			ctx := t.Context()
			if err := s.Compact(ctx, 1); !errors.Is(err, transcript.ErrNothingToCompact) || s.HasPending() || summarizations != 0 {
				t.Fatalf("empty compaction returned %v, pending=%t, attempts=%d", err, s.HasPending(), summarizations)
			}
			if err := s.Prompt(ctx, "first"); err != nil {
				t.Fatal(err)
			}
			before := s.Entries()
			var err error
			if reason == "manual" {
				err = s.Compact(ctx, 1)
			} else {
				err = s.Prompt(ctx, "latest")
			}
			if reason == "threshold" {
				if err != nil || len(s.Messages()) != 4 {
					t.Fatalf("threshold fallback error=%v history=%+v", err, s.Messages())
				}
			} else if err == nil || !strings.Contains(err.Error(), "summary provider failed") {
				t.Fatalf("compaction error=%v", err)
			}
			if reason == "overflow" && (overflows != 1 || !agent.IsContextOverflow(err)) {
				t.Fatalf("overflow attempts=%d error=%v", overflows, err)
			}
			entries := s.Entries()
			if s.HasPending() || summarizations != 1 || !reflect.DeepEqual(before, entries[:len(before)]) ||
				slices.ContainsFunc(entries, func(e transcript.Entry) bool { return e.Type == transcript.EntryCompaction }) {
				t.Fatalf("pending=%t attempts=%d entries=%+v", s.HasPending(), summarizations, entries)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = openCompactionSession(t, path, config)
			if err := s.Resume(ctx); err != nil || s.HasPending() || summarizations != 1 {
				t.Fatalf("failed task replayed: error=%v pending=%t attempts=%d", err, s.HasPending(), summarizations)
			}
		})
	}
}
