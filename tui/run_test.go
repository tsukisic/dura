package tui_test

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/tsukisic/gopi/agent"
	"github.com/tsukisic/gopi/durablesession"
	"github.com/tsukisic/gopi/sdk"
	"github.com/tsukisic/gopi/tui"
)

func TestEmbeddingCancellation(t *testing.T) {
	for _, engine := range []string{"custom", "durable"} {
		t.Run(engine, func(t *testing.T) {
			limit, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ctx, stop := context.WithCancel(limit)
			defer stop()

			started := make(chan struct{})
			settled := make(chan struct{})
			prompt := func(ctx context.Context) error {
				close(started)
				<-ctx.Done()
				close(settled)
				return ctx.Err()
			}
			initial := []agent.Message{{Role: "user", Content: []agent.Block{{Type: "text", Text: "start"}}}}
			run := make(chan error, 1)
			ui := tui.NewUI()
			var detached chan struct{}
			if engine == "durable" {
				c, err := durablesession.Open(limit, filepath.Join(t.TempDir(), "session.sqlite"), sdk.Config{
					Provider: blockingProvider{prompt}, Model: "test",
				})
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				go func() { run <- tui.RunWithOptions(ctx, c, nil, io.Discard, initial, tui.Options{UI: ui}) }()
			} else {
				detached = make(chan struct{})
				c := customConversation{prompt: prompt, detached: detached}
				go func() { run <- tui.Run(ctx, c, nil, io.Discard, initial) }()
			}

			select {
			case <-started:
			case err := <-run:
				t.Fatalf("frontend exited before sending the startup prompt: %v", err)
			case <-limit.Done():
				t.Fatal("startup prompt did not reach the conversation")
			}
			var dialog *tui.UICall
			if engine == "durable" {
				var err error
				dialog, err = ui.Submit(limit, tui.UIRequest{Method: tui.UISelect, Options: []string{"Continue"}})
				if err != nil {
					t.Fatal(err)
				}
			}
			stop()
			select {
			case err := <-run:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("frontend returned %v after cancellation", err)
				}
			case <-limit.Done():
				t.Fatal("frontend did not exit after cancellation")
			}
			select {
			case <-settled:
			case <-limit.Done():
				t.Fatal("startup prompt's context was not canceled")
			}
			if detached != nil {
				select {
				case <-detached:
				default:
					t.Fatal("frontend left the conversation subscriber attached")
				}
			} else {
				select {
				case <-ui.Done():
				default:
					t.Fatal("frontend left its dialog host open")
				}
				if result := dialog.Wait(); !result.Cancelled {
					t.Fatalf("frontend exit did not cancel the dialog: %+v", result)
				}
			}
		})
	}
}

type customConversation struct {
	prompt   func(context.Context) error
	detached chan struct{}
}

func (c customConversation) PromptMessage(ctx context.Context, _ agent.Message) error {
	return c.prompt(ctx)
}
func (customConversation) Steer(string) error        { return nil }
func (customConversation) FollowUp(string) error     { return nil }
func (customConversation) Abort()                    {}
func (customConversation) Busy() bool                { return false }
func (customConversation) Messages() []agent.Message { return nil }
func (c customConversation) Subscribe(func(agent.Event)) func() {
	return func() { close(c.detached) }
}

type blockingProvider struct{ run func(context.Context) error }

func (p blockingProvider) Stream(ctx context.Context, _ agent.Request, _ func(agent.Block) error) (agent.Reply, error) {
	return agent.Reply{}, p.run(ctx)
}
