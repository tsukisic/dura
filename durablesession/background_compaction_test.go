package durablesession_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

type compactionStream func(context.Context, agent.Request) (agent.Reply, error)

func (p compactionStream) Stream(ctx context.Context, request agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	return p(ctx, request)
}

func receiveCompaction[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

func TestBackgroundCompactionDoesNotBlockAndReopens(t *testing.T) {
	t.Parallel()
	for _, branch := range []string{"advance", "fork"} {
		t.Run(branch, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			started := make(chan agent.Request, 4)
			release := make(chan struct{})
			completions := make(chan agent.Event, 4)
			var streams atomic.Int32
			p := compactionStream(func(ctx context.Context, r agent.Request) (agent.Reply, error) {
				if r.System != summarySystem {
					return compactionReply("answer"), nil
				}
				attempt := streams.Add(1)
				started <- r
				if attempt == 1 {
					<-ctx.Done()
					return agent.Reply{}, ctx.Err()
				}
				select {
				case <-release:
				case <-ctx.Done():
					return agent.Reply{}, ctx.Err()
				}
				reply := compactionReply("old context")
				reply.Usage = agent.Usage{Input: 12, Output: 4}
				return reply, nil
			})
			path := filepath.Join(t.TempDir(), "session.sqlite")
			cfg := sdk.Config{
				Model: "pinned", Provider: p,
				AutoCompaction: sdk.AutoCompactionConfig{BackgroundThresholdTokens: 1, KeepLast: 1},
			}
			s := openCompactionSession(t, path, cfg)
			if err := s.Prompt(ctx, "first"); err != nil {
				t.Fatal(err)
			}
			firstHead := s.Head()
			if err := s.Prompt(ctx, "second"); err != nil {
				t.Fatalf("foreground waited for the blocked summary: %v", err)
			}
			initial := receiveCompaction(t, ctx, started)
			second := s.Entries()[2].ID
			if s.HasPending() {
				t.Fatal("background task took foreground ownership")
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}

			cfg.Model = "current"
			cfg.AutoCompaction = sdk.AutoCompactionConfig{KeepLast: 99}
			s = openCompactionSession(t, path, cfg)
			detach := s.Subscribe(func(e agent.Event) {
				if e.Type == agent.EventCompactionEnd {
					completions <- e
				}
			})
			defer detach()
			recovered := receiveCompaction(t, ctx, started)
			if !reflect.DeepEqual(initial, recovered) || recovered.Model != "pinned" {
				t.Fatalf("reopened request=%+v, initial=%+v", recovered, initial)
			}

			if branch == "fork" {
				if err := s.Fork(ctx, firstHead); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Prompt(ctx, "third"); err != nil {
				t.Fatal(err)
			}
			tip := s.Head()
			close(release)
			end := receiveCompaction(t, ctx, completions)
			entries := s.Entries()
			if branch == "advance" {
				last := entries[len(entries)-1]
				if last.Type != transcript.EntryCompaction || last.ParentID != tip ||
					last.Compaction.FirstKeptID != second || end.EntryID != last.ID ||
					len(s.Messages()) != 5 || last.Usage == nil || last.Usage.Output != 4 {
					t.Fatalf("placement=%+v, history=%+v", end, s.Messages())
				}
			} else if end.Error == "" || end.EntryID != "" || s.Head() != tip {
				t.Fatalf("forked summary placement=%+v head=%q", end, s.Head())
			}
			usage, err := s.CompactionUsage(ctx)
			if err != nil || usage["pinned"] != (agent.Usage{Input: 12, Output: 4}) {
				t.Fatalf("usage=%+v err=%v", usage, err)
			}

			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = openCompactionSession(t, path, cfg)
			if err := s.Resume(ctx); err != nil || streams.Load() != 2 || !reflect.DeepEqual(entries, s.Entries()) {
				t.Fatalf("settled background task replayed: err=%v attempts=%d", err, streams.Load())
			}
		})
	}
}

func TestCompactionRetryDeadlineAndUsageSurviveReopen(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	var requests []agent.Request
	var retryAt time.Time
	cfg := sdk.Config{Model: "pinned", Controls: sdk.NewControls(true), Provider: compactionStream(
		func(_ context.Context, r agent.Request) (agent.Reply, error) {
			if r.System != summarySystem {
				return compactionReply("answer"), nil
			}
			requests = append(requests, r)
			if len(requests) == 1 {
				return agent.Reply{Usage: agent.Usage{Input: 8}}, &provider.APIError{StatusCode: 503, Message: "overloaded"}
			}
			retryAt = time.Now()
			reply := compactionReply("summary")
			reply.Usage = agent.Usage{Input: 10, Output: 3}
			return reply, nil
		},
	)}
	s := openCompactionSession(t, path, cfg)
	if err := s.Prompt(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	detach := s.Subscribe(func(e agent.Event) {
		if e.Type == agent.EventSummaryRetryScheduled {
			cancelRun()
		}
	})
	if err := s.CompactWithInstructions(runCtx, 1, "focus"); !errors.Is(err, context.Canceled) || !s.HasPending() {
		t.Fatalf("compact err=%v pending=%t", err, s.HasPending())
	}
	detach()
	usage, err := s.CompactionUsage(ctx)
	if err != nil || usage["pinned"].Input != 8 {
		t.Fatalf("usage before retry=%+v err=%v", usage, err)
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
		rt.Close()
		t.Fatal(err)
	}
	var deadline time.Time
	for _, node := range graph.Tasks {
		if node.Kind == "dura.conversation.compaction" && node.Status == durable.Sleeping && node.Phase == "retry" {
			deadline = node.Until
		}
	}
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	if deadline.IsZero() {
		t.Fatalf("missing retry checkpoint: %+v", graph.Tasks)
	}
	cfg.Model = "current"
	s = openCompactionSession(t, path, cfg)
	if err := s.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	if len(requests) != 2 || !reflect.DeepEqual(requests[0], requests[1]) || retryAt.Before(deadline) || s.HasPending() {
		t.Fatalf("requests=%+v retry=%v deadline=%v pending=%t", requests, retryAt, deadline, s.HasPending())
	}
	entries := s.Entries()
	count := len(slices.DeleteFunc(entries, func(e transcript.Entry) bool { return e.Type != transcript.EntryCompaction }))
	usage, err = s.CompactionUsage(ctx)
	if err != nil || usage["pinned"] != (agent.Usage{Input: 18, Output: 3}) || count != 1 {
		t.Fatalf("usage=%+v err=%v summaries=%d", usage, err, count)
	}
}

func TestQueuedBackgroundCompactionPlacesAtRecoveredBoundary(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	generationStarted := make(chan struct{}, 2)
	summarizerStarted := make(chan struct{}, 1)
	releaseSummary := make(chan struct{})
	var generations, summaries atomic.Int32
	p := compactionStream(func(ctx context.Context, r agent.Request) (agent.Reply, error) {
		if r.System == summarySystem {
			summaries.Add(1)
			summarizerStarted <- struct{}{}
			select {
			case <-releaseSummary:
				reply := compactionReply("summary")
				reply.Usage.Input = 1
				return reply, nil
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
		}
		if generations.Add(1) == 2 {
			generationStarted <- struct{}{}
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		}
		return compactionReply("answer"), nil
	})
	path := filepath.Join(t.TempDir(), "session.sqlite")
	cfg := sdk.Config{Model: "test", Provider: p,
		AutoCompaction: sdk.AutoCompactionConfig{BackgroundThresholdTokens: 1, KeepLast: 1},
	}
	s := openCompactionSession(t, path, cfg)
	if err := s.Prompt(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	backgroundEvents := make(chan agent.Event, 4)
	detach := s.Subscribe(func(event agent.Event) {
		if event.Type == agent.EventCompactionStart || event.Type == agent.EventCompactionEnd {
			backgroundEvents <- event
		}
	})
	defer detach()
	promptDone := make(chan error, 1)
	go func() { promptDone <- s.Prompt(ctx, "second") }()
	receiveCompaction(t, ctx, generationStarted)
	receiveCompaction(t, ctx, summarizerStarted)
	start := receiveCompaction(t, ctx, backgroundEvents)
	if start.Type != agent.EventCompactionStart || !start.Background {
		t.Fatalf("background compaction start: %+v", start)
	}
	close(releaseSummary)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		usage, err := s.CompactionUsage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if usage["test"].Input == 1 {
			break
		}
		receiveCompaction(t, ctx, ticker.C)
	}
	if entries := s.Entries(); len(entries) != 3 || entries[2].Type != transcript.EntryMessage {
		t.Fatalf("summary was placed while the generation was active: %+v", entries)
	}
	select {
	case end := <-backgroundEvents:
		t.Fatalf("background compaction published before placing: %+v", end)
	default:
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := receiveCompaction(t, ctx, promptDone); !errors.Is(err, context.Canceled) {
		t.Fatalf("closed prompt returned %v", err)
	}

	cfg.AutoCompaction = sdk.AutoCompactionConfig{}
	s = openCompactionSession(t, path, cfg)
	detachRecovered := s.Subscribe(func(event agent.Event) {
		if event.Type == agent.EventCompactionEnd {
			backgroundEvents <- event
		}
	})
	defer detachRecovered()
	if err := s.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	end := receiveCompaction(t, ctx, backgroundEvents)
	if !end.Background || end.EstimatedTokensAfter == 0 || end.Error != "" {
		t.Fatalf("background compaction placement: %+v", end)
	}
	entries := s.Entries()
	if len(entries) != 5 || entries[4].ParentID != entries[3].ID ||
		entries[4].Compaction == nil || entries[4].Compaction.FirstKeptID != entries[2].ID ||
		summaries.Load() != 1 {
		t.Fatalf("recovered final boundary entries=%+v summary attempts=%d", entries, summaries.Load())
	}
}

func TestCompactionRetryCanBeAbortedThroughControls(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	attempts := 0
	cfg := sdk.Config{Model: "test", Controls: sdk.NewControls(true), Provider: compactionStream(
		func(_ context.Context, r agent.Request) (agent.Reply, error) {
			if r.System != summarySystem {
				return compactionReply("answer"), nil
			}
			attempts++
			return agent.Reply{Usage: agent.Usage{Input: 3}}, &provider.APIError{
				StatusCode: 503, RetryAfter: time.Minute, Message: "overloaded",
			}
		},
	)}
	s := openCompactionSession(t, filepath.Join(t.TempDir(), "session.sqlite"), cfg)
	if err := s.Prompt(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	stop := s.Subscribe(func(e agent.Event) {
		if e.Type == agent.EventSummaryRetryScheduled {
			cfg.Controls.AbortRetry()
		}
	})
	defer stop()
	if err := s.Compact(ctx, 1); err == nil || ctx.Err() != nil || s.HasPending() || attempts != 1 || len(s.Entries()) != 2 {
		t.Fatalf("aborted retry: err=%v ctx=%v pending=%t attempts=%d entries=%d", err, ctx.Err(), s.HasPending(), attempts, len(s.Entries()))
	}
	usage, err := s.CompactionUsage(ctx)
	if err != nil || usage["test"].Input != 3 {
		t.Fatalf("aborted retry usage=%+v err=%v", usage, err)
	}
}

func TestBackgroundCompactionResultRecordsSubmissionID(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	completions := make(chan agent.Event, 4)
	cfg := sdk.Config{
		Model: "test",
		Provider: compactionStream(func(_ context.Context, r agent.Request) (agent.Reply, error) {
			if r.System == summarySystem {
				return compactionReply("summary"), nil
			}
			return compactionReply("answer"), nil
		}),
		AutoCompaction: sdk.AutoCompactionConfig{BackgroundThresholdTokens: 1, KeepLast: 1},
	}
	s := openCompactionSession(t, filepath.Join(t.TempDir(), "session.sqlite"), cfg)
	// Offset submissions.id ahead of tasks.id so task.ID cannot alias sub.ID.
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		for _, key := range []string{"offset:1", "offset:2", "offset:3"} {
			if _, err := tx.PutSubmission(durable.TurnSubmission{
				ConversationID: durable.RootConversationID, TurnKey: key,
				Kind: durable.SubmissionKindInput, Status: durable.SubmissionWithdrawn,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	detach := s.Subscribe(func(e agent.Event) {
		if e.Type == agent.EventCompactionEnd {
			completions <- e
		}
	})
	defer detach()
	if err := s.Prompt(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	if err := s.Prompt(ctx, "second"); err != nil {
		t.Fatal(err)
	}
	end := receiveCompaction(t, ctx, completions)
	if !end.Background || end.Error != "" || end.EntryID == "" {
		t.Fatalf("background compaction event = %+v", end)
	}
	if err := s.Transaction(ctx, func(tx *durable.Tx) error {
		subs, err := tx.Submissions(durable.RootConversationID)
		if err != nil {
			return err
		}
		var writeSub *durable.TurnSubmission
		for i := range subs {
			if subs[i].Kind == durable.SubmissionKindWrite {
				writeSub = &subs[i]
				break
			}
		}
		if writeSub == nil {
			t.Fatalf("missing write submission in %+v", subs)
		}
		rawTaskID, ok := strings.CutPrefix(writeSub.TurnKey, "dura:inbox:write:")
		if !ok {
			t.Fatalf("unexpected write submission key %q", writeSub.TurnKey)
		}
		taskNum, err := strconv.ParseInt(rawTaskID, 10, 64)
		if err != nil {
			return err
		}
		task, err := tx.GetTask(durable.TaskID(taskNum))
		if err != nil {
			return err
		}
		var res struct {
			SubmissionID int64 `json:"submissionId"`
		}
		if err := json.Unmarshal(task.Result, &res); err != nil {
			return err
		}
		if res.SubmissionID != writeSub.ID || res.SubmissionID == int64(task.ID) {
			t.Fatalf("compactionResult.SubmissionID = %d, want write submission id %d (distinct from task id %d)",
				res.SubmissionID, writeSub.ID, task.ID)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
