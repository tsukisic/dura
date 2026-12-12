package durablesession

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
	"github.com/tsukisic/dura/sdk"
)

func TestModelCloseClearsOnlyInFlight(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	entered := make(chan struct{})
	attempts := 0
	session, err := Open(ctx, path, sdk.Config{Model: "test", Controls: sdk.NewControls(true), Provider: terminalRecoveryProvider(
		func(ctx context.Context, _ agent.Request) (agent.Reply, error) {
			attempts++
			if attempts == 1 {
				return agent.Reply{}, io.ErrUnexpectedEOF
			}
			close(entered)
			<-ctx.Done()
			return agent.Reply{}, ctx.Err()
		},
	)})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- session.Prompt(ctx, "start") }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	state, err := session.readTaskState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	before, err := session.rt.GetTask(ctx, state.Active)
	if err != nil {
		t.Fatal(err)
	}
	request, err := decodeRequestCheckpoint(before)
	if err != nil || !request.InFlight || request.Attempt != 1 {
		t.Fatalf("before close = %+v, %v", request, err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	owner, err := durable.AcquireOwnership(path)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := owner.InspectRaw(ctx)
	if err := errors.Join(err, owner.Close()); err != nil {
		t.Fatal(err)
	}
	if len(raw.LiveTasks) != 1 {
		t.Fatalf("after close = %+v", raw.LiveTasks)
	}
	after := raw.LiveTasks[0]
	saved, err := decodeRequestCheckpoint(after)
	if err != nil || saved.InFlight || saved.Attempt != request.Attempt ||
		after.Restarts != before.Restarts || after.Phase != phaseModel {
		t.Fatalf("after close = %+v / %+v, %v", after, saved, err)
	}
}

func TestRestartLimitSettlesRunFailureAndSubmission(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "session.sqlite")
	provider := terminalRecoveryProvider(func(context.Context, agent.Request) (agent.Reply, error) {
		return agent.Reply{StopReason: "stop", Content: []agent.Block{{Type: "text", Text: "next"}}}, nil
	})
	session, err := Open(ctx, path, sdk.Config{Model: "test", Provider: provider})
	if err != nil {
		t.Fatal(err)
	}
	session.mu.Lock()
	request := session.newRequest()
	session.mu.Unlock()
	msg := textMessage("user", "previous turn")
	admitted, _, err := session.submitRoot(ctx, &msg, generationStart{Request: request})
	id := admitted.GenerationID
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, "UPDATE tasks SET status = 'running' WHERE id = ?", id)
	if err := errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
	session, err = openSession(ctx, path, sdk.Config{Model: "test", Provider: provider}, Options{}, func() (*durable.Runtime, error) {
		return durable.OpenWithOptions(path, durable.Options{RestartLimit: 1})
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := session.Close(); err != nil {
			t.Error(err)
		}
	}()
	var failure *RunFailure
	if err := session.Resume(ctx); !errors.As(err, &failure) || failure.Code != "restart_limit" {
		t.Fatalf("resume = %v", err)
	}
	status, err := session.SessionStatus(ctx)
	if err != nil || status.HasPending || status.Progress == nil || status.Progress.RunFailure == nil {
		t.Fatalf("idle status = %+v, %v", status, err)
	}
	snapshot, err := InspectSnapshot(ctx, path)
	if err != nil || snapshot.ActiveTaskID != 0 || len(snapshot.Turns) != 1 {
		t.Fatalf("snapshot = %+v, %v", snapshot, err)
	}
	for _, turn := range snapshot.Turns {
		if turn.Status != "failed" || turn.Error != "restart_limit" {
			t.Fatalf("submission = %+v", turn)
		}
	}
	if err := session.Prompt(ctx, "next turn"); err != nil {
		t.Fatal(err)
	}
	status, err = session.SessionStatus(ctx)
	if err != nil || status.Progress != nil {
		t.Fatalf("new turn status = %+v, %v", status, err)
	}
}
