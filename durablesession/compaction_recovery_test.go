package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durable"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/session"
)

const summarySystem = "You summarize conversation history for continuity."

type compactionProvider struct {
	stream func(context.Context, agent.Request) (agent.Reply, error)
	before []agent.CompactionEvent
	after  []agent.CompactionEvent
}

func (p *compactionProvider) Stream(ctx context.Context, r agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	return p.stream(ctx, r)
}

func (p *compactionProvider) BeforeCompaction(_ context.Context, event agent.CompactionEvent) (*agent.CompactionPatch, error) {
	p.before = append(p.before, event)
	return nil, nil
}

func (p *compactionProvider) AfterCompaction(event agent.CompactionEvent) {
	p.after = append(p.after, event)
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

func openCompactionSession(t *testing.T, path string, config session.Config) *durablesession.Session {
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
					return agent.Reply{}, session.ErrContextOverflow
				}
				finalRequests = append(finalRequests, r)
				if reason == "threshold" && len(r.Messages) == 2 {
					return agent.Reply{StopReason: "tool_use", Content: []agent.Block{{
						Type: "tool_call", Name: tool.Spec().Name, ID: "check-latest",
					}}}, nil
				}
				return compactionReply("answer"), nil
			}}
			config := session.Config{Model: "pinned-model", Provider: p, Tools: []agent.Tool{tool}}
			if reason == "threshold" {
				config.AutoCompaction = session.AutoCompactionConfig{ThresholdTokens: 1, KeepLast: 1}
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
				instructed := session.WithCompactionInstructions(runCtx, "retain the outcome")
				err = s.Prompt(instructed, "latest")
			}
			if !errors.Is(err, context.Canceled) || !s.HasPending() || len(summaryRequests) != 1 {
				t.Fatalf("interrupted compaction returned %v, pending=%t, attempts=%d", err, s.HasPending(), len(summaryRequests))
			}
			tail := s.Head()
			if len(p.before) != 1 || p.before[0].Reason != reason || p.before[0].CustomInstructions != "retain the outcome" {
				t.Fatalf("selection hook saw %+v", p.before)
			}
			boundary := p.before[0].FirstKeptEntryID
			if boundary == "" || slices.ContainsFunc(s.Entries(), func(e session.Entry) bool { return e.Type == session.EntryCompaction }) {
				t.Fatalf("boundary=%q entries=%+v", boundary, s.Entries())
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
				if node.Kind == "gopi.conversation.compaction" && node.Phase == "summarize" {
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
			if err := rt.Close(); err != nil {
				t.Fatal(err)
			}
			if taskID == 0 {
				t.Fatalf("no persisted summarize phase in %+v", graph.Tasks)
			}

			config.Model = "current-model"
			config.AutoCompaction = session.AutoCompactionConfig{KeepLast: 99}
			config.Controls = session.NewControls(false)
			config.Controls.SetAutoCompaction(false)
			s = openCompactionSession(t, path, config)
			if !s.HasPending() {
				t.Fatal("reopened session lost pending compaction")
			}
			if err := s.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			if len(summaryRequests) != 2 || !reflect.DeepEqual(summaryRequests[0], summaryRequests[1]) ||
				summaryRequests[1].Model != "pinned-model" || len(p.before) != 1 {
				t.Fatalf("recovered requests=%+v, hooks=%+v", summaryRequests, p.before)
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
			var summaries []session.Entry
			for _, entry := range s.Entries() {
				if entry.Type == session.EntryCompaction {
					summaries = append(summaries, entry)
				}
			}
			if len(summaries) != 1 || summaries[0].ParentID != tail || summaries[0].Compaction.FirstKeptID != boundary {
				t.Fatalf("committed summaries=%+v, tail=%q boundary=%q", summaries, tail, boundary)
			}
			if len(p.after) != 2 || !p.after[0].Cancelled || p.after[1].EntryID != summaries[0].ID {
				t.Fatalf("compaction completion hooks=%+v", p.after)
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

func TestCompactionFailureAndEmptySelection(t *testing.T) {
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
					return agent.Reply{}, session.ErrContextOverflow
				}
				return compactionReply("answer"), nil
			}}
			config := session.Config{Model: "test", Provider: p}
			if reason == "threshold" {
				config.AutoCompaction = session.AutoCompactionConfig{ThresholdTokens: 1, KeepLast: 1}
			}
			path := filepath.Join(t.TempDir(), "session.sqlite")
			s := openCompactionSession(t, path, config)
			ctx := t.Context()
			if err := s.Compact(ctx, 1); !errors.Is(err, session.ErrNothingToCompact) || s.HasPending() || summarizations != 0 {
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
			if reason == "overflow" && (overflows != 1 || !session.IsContextOverflow(err)) {
				t.Fatalf("overflow attempts=%d error=%v", overflows, err)
			}
			entries := s.Entries()
			if s.HasPending() || summarizations != 1 || !reflect.DeepEqual(before, entries[:len(before)]) ||
				slices.ContainsFunc(entries, func(e session.Entry) bool { return e.Type == session.EntryCompaction }) {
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
