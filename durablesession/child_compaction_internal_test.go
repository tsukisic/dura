package durablesession

import (
	"context"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/provider"
	"github.com/tsukisic/dura/sdk"
	"github.com/tsukisic/dura/transcript"
)

func TestChildBackgroundCompactionRetryReopenAndScopedCancel(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "children.sqlite")
	var mu sync.Mutex
	requests := make(map[string][]agent.Request)
	prov := whiteboxProvider(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		text := "answer"
		var usage agent.Usage
		if req.System == "You summarize conversation history for continuity." {
			id := agent.IdentityFromContext(ctx).AgentID
			mu.Lock()
			requests[id] = append(requests[id], req)
			attempt := len(requests[id])
			mu.Unlock()
			if attempt == 1 {
				return agent.Reply{Usage: agent.Usage{Input: 3}}, &provider.APIError{
					StatusCode: 503, RetryAfter: 5 * time.Second, Message: "retry summary",
				}
			}
			text, usage = "summary", agent.Usage{Input: 7, Output: 2}
		}
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: text}}, StopReason: "stop", Usage: usage}, nil
	})
	cfg := sdk.Config{Provider: prov, Model: "m", AutoCompaction: sdk.AutoCompactionConfig{
		BackgroundThresholdTokens: 1, KeepLast: 1,
	}}
	shared := sdk.NewControls(true)
	disabled := sdk.NewControls(true)
	disabled.SetAutoCompaction(false)
	open := func() *Session {
		t.Helper()
		s, err := OpenWithOptions(ctx, path, cfg, Options{
			ChildResolver: func(_ context.Context, _ *Session, id string) (ChildSpec, error) {
				controls := shared
				if id == "disabled" {
					controls = disabled
				}
				return ChildSpec{Config: sdk.Config{Provider: prov, Model: "m", Controls: controls}}, nil
			},
		})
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
	s := open()
	for _, child := range []string{"cancel", "resume", "disabled"} {
		for _, key := range []string{"one", "two"} {
			if err := s.Transaction(ctx, func(tx *durable.Tx) error {
				_, err := s.SubmitChildTurnTx(tx, ChildTurnRequest{ConversationID: child, TurnKey: child + ":" + key, Prompt: key})
				return err
			}); err != nil {
				t.Fatal(err)
			}
			s.EnsureBackgroundScheduler()
			pollChildCompaction(t, ctx, func() bool {
				turn, active, found, err := ReadTurn(ctx, path, child, child+":"+key)
				if err != nil {
					t.Fatal(err)
				}
				return found && active == 0 && turn.Status == string(durable.SubmissionCompleted)
			})
		}
	}
	retries := make(map[string]durable.TaskID)
	deadlines := make(map[string]time.Time)
	pollChildCompaction(t, ctx, func() bool {
		graph, err := s.rt.TaskGraph(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for id, node := range graph.Tasks {
			if node.Kind != compactionKind || node.Phase != phaseSummaryRetry || node.Status != durable.Sleeping {
				continue
			}
			task, err := s.rt.GetTask(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if !task.Background || task.Owner != 0 || task.ConversationID == durable.RootConversationID || task.ConversationID == "disabled" {
				t.Fatalf("misrouted independent summary task: %+v", task)
			}
			retries[task.ConversationID], deadlines[task.ConversationID] = id, node.Until
		}
		return len(retries) == 2
	})

	left, right := s.loadedConversation("cancel"), s.loadedConversation("resume")
	if left.controls == right.controls || left.controls == shared || right.controls == shared {
		t.Fatal("sibling controls share cancellation handles")
	}
	left.controls.AbortRetry()
	pollChildCompaction(t, ctx, func() bool {
		task, err := s.rt.GetTask(ctx, retries["cancel"])
		if err != nil {
			t.Fatal(err)
		}
		return task.Status == durable.Canceled
	})
	task, err := s.rt.GetTask(ctx, retries["resume"])
	if err != nil || task.Status != durable.Sleeping || task.CancelRequested {
		t.Fatalf("sibling retry changed: %+v, %v", task, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = open()
	pollChildCompaction(t, ctx, func() bool {
		task, err := s.rt.GetTask(ctx, retries["resume"])
		if err != nil {
			t.Fatal(err)
		}
		if task.Status.Terminal() && task.Status != durable.Completed {
			t.Fatalf("reopened background summary = %+v", task)
		}
		return task.Status == durable.Completed
	})
	right = s.loadedConversation("resume")
	usage, err := right.CompactionUsage(ctx)
	if err != nil || usage["m"] != (agent.Usage{Input: 10, Output: 2}) {
		t.Fatalf("resumed usage=%+v, err=%v", usage, err)
	}
	entries := right.Entries()
	if len(entries) != 5 || entries[4].Type != transcript.EntryCompaction || entries[4].ParentID != entries[3].ID ||
		entries[4].Time.Before(deadlines["resume"]) {
		t.Fatalf("recovered child placement = %+v", entries)
	}
	mu.Lock()
	defer mu.Unlock()
	if got := requests["resume"]; len(got) != 2 || !reflect.DeepEqual(got[0], got[1]) {
		t.Fatalf("retry changed summary request: %+v", got)
	}
	if len(requests["cancel"]) != 1 || len(requests["disabled"]) != 0 || len(requests[durable.RootConversationID]) != 0 {
		t.Fatalf("unexpected summary requests: %+v", requests)
	}
}

func pollChildCompaction(t *testing.T, ctx context.Context, ready func() bool) {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-tick.C:
		}
	}
}

func TestBackgroundCompactionPublishesToReloadedChild(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "child.sqlite")
	summaryStarted := make(chan struct{})
	releaseSummary := make(chan struct{})
	prov := whiteboxProvider(func(ctx context.Context, req agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
		text := "answer"
		if req.System == "You summarize conversation history for continuity." {
			close(summaryStarted)
			select {
			case <-releaseSummary:
			case <-ctx.Done():
				return agent.Reply{}, ctx.Err()
			}
			text = "summary"
		}
		return agent.Reply{Content: []agent.Block{{Type: "text", Text: text}}, StopReason: "stop"}, nil
	})
	cfg := sdk.Config{Provider: prov, Model: "m", AutoCompaction: sdk.AutoCompactionConfig{
		BackgroundThresholdTokens: 1, KeepLast: 1,
	}}
	root, err := OpenWithOptions(ctx, path, cfg, Options{
		ChildResolver: func(context.Context, *Session, string) (ChildSpec, error) {
			return ChildSpec{Config: cfg}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	})
	const childID = "compact"
	for _, key := range []string{"one", "two"} {
		if err := root.Transaction(ctx, func(tx *durable.Tx) error {
			_, err := root.SubmitChildTurnTx(tx, ChildTurnRequest{ConversationID: childID, TurnKey: key, Prompt: key})
			return err
		}); err != nil {
			t.Fatal(err)
		}
		pollChildCompaction(t, ctx, func() bool {
			turn, active, found, err := ReadTurn(ctx, path, childID, key)
			if err != nil {
				t.Fatal(err)
			}
			return found && active == 0 && turn.Status == string(durable.SubmissionCompleted)
		})
	}
	select {
	case <-summaryStarted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	old := root.loadedConversation(childID)
	if old == nil {
		t.Fatal("compacting child was not loaded")
	}
	oldEntries := old.Entries()
	stopOld := old.Subscribe(func(ev agent.Event) {
		if ev.Type == agent.EventCompactionEnd {
			t.Error("background compaction published to evicted child")
		}
	})
	defer stopOld()

	if err := root.CloseChild(childID); err != nil {
		t.Fatal(err)
	}
	if got := old.loadedConversation(childID); got != nil {
		t.Fatalf("evicted child resolved itself: %p", got)
	}
	current, err := root.resolveSession(ctx, childID)
	if err != nil {
		t.Fatal(err)
	}
	if current == old || old.loadedConversation(childID) != current || old.loadedConversation("") != root {
		t.Fatal("stale projection did not resolve through the root")
	}
	if err := old.Close(); err != nil || root.loadedConversation(childID) != current {
		t.Fatalf("closing stale projection affected its replacement: %v", err)
	}

	published := make(chan agent.Event, 1)
	stopCurrent := current.Subscribe(func(ev agent.Event) {
		if ev.Type == agent.EventCompactionEnd {
			published <- ev
		}
	})
	defer stopCurrent()
	close(releaseSummary)

	select {
	case ev := <-published:
		entries := current.Entries()
		if ev.Error != "" || len(entries) != len(oldEntries)+1 || entries[len(entries)-1].ID != ev.EntryID {
			t.Fatalf("reloaded projection did not cache committed compaction: event=%+v entries=%+v", ev, entries)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !reflect.DeepEqual(oldEntries, old.Entries()) {
		t.Fatal("background compaction rewrote the evicted child's cache")
	}
}
